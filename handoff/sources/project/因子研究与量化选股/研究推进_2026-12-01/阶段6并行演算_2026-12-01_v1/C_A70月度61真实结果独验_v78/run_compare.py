"""Exact readset runner. The controller binds actual finished candidate parts separately."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import gzip
import math
import os
from pathlib import Path
import resource
import sys
import time
import traceback

from bind_a70 import A70,ROOT,MAN,IDENT
from compare import (Coordinates,Index,Node,check_expected,compare_row,digest,key,lines,
                     read_json,row_fingerprint,wire)

H=Path(__file__).resolve().parent
N=H.parent
C76=N/'C_A68月度61真实校准预期_v76'
C75=N/'C_A67_A68月度61校准独验准备_v75'
A69=N/'A_MONTH61共享计算与恢复_v69'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
C76_READY='1a9aff261469a4fadb21a90a16396fc043029d0a145c3e9b02d82965a19a5e2c'
C76_MANIFEST='a1e5c2ca5f9cb2a25bba12e69b0a5bf58c7a24868f7251d32c9ce6dbec3c1861'
C75_MANIFEST='8ad0676bb8c03afcf3a86c2de488ad3c3810bf1601e84191bc96c7574fef4d40'
A69_MANIFEST='74ddbbdea59d518a5811c78da61ea472ea1bda4d9a98cb32b7804fea864d73c9'
REPS=frozenset(('OSAP:2026.10:High52','OSAP:2026.10:Price','JKP153:prc','OSAP:2026.10:MaxRet',
     'OSAP:2026.10:ReturnSkew','OSAP:2026.10:VolumeTrend','JKP153:ret_3_1','JKP153:prc_highprc_252d',
     'JKP153:rmax1_21d','JKP153:rmax5_21d','JKP153:rmax5_rvol_21d','JKP153:ami_126d'))
LIMITS={'control':32<<20,'combined_body':256<<20,'rss':1<<30,'output':32<<20}


class Reads:
    def __init__(self,root,manifest_path,external=()):
        self.root=root
        self.manifest_path=manifest_path
        self.external=set(external)
        self.events=[]
        self.used=set()
        self.total=Counter()

    def read(self,p,spec,lane='control'):
        p=Path(p).resolve()
        if lane=='candidate':
            assert p.is_relative_to(self.root) and p.name=='features.jsonl.gz'
        elif lane=='expected':
            assert p.is_relative_to(C76) and p.name in (
                 'verified_observations.parquet','dependency_nodes.jsonl.gz','expected_rows.jsonl.gz')
        else:
            assert p==self.manifest_path or p in self.external or p.is_relative_to(self.root) or p.is_relative_to(CTL) or p.is_relative_to(C75) or p.is_relative_to(C76)
        old=p.stat()
        size=old.st_size
        h=spec if type(spec)is str else spec['sha256']
        assert type(spec)is str or spec['bytes']==size
        assert p not in self.used
        if lane=='control':assert self.total['control']+size<=LIMITS['control']
        else:assert self.total['candidate']+self.total['expected']+size<=LIMITS['combined_body']
        raw=p.read_bytes()
        actual=digest(raw)
        self.used.add(p)
        self.total[lane]+=len(raw)
        self.events.append(dict(path=str(p),bytes=len(raw),sha256=actual,role=lane,opens=1))
        new=p.stat()
        assert actual==h and len(raw)==size and (old.st_dev,old.st_ino,old.st_size,old.st_mtime_ns)==(
                          new.st_dev,new.st_ino,new.st_size,new.st_mtime_ns)
        return raw


def expected(read):
    m=read_json(read(C76/'delivery_manifest.json',C76_MANIFEST))['files']
    mf={r['relative_path']:r for r in m}
    ready=read_json(read(C76/'EXPECTED_READY.json',C76_READY))
    c75=read_json(read(C75/'delivery_manifest.json',C75_MANIFEST))
    axis=next(r for r in c75['members'] if r['relative_path']=='expected_keys.json')
    needed={tuple(k) for k in read_json(read(C75/'expected_keys.json',axis))}
    assert len(needed)==ready['expected_keys']==16287
    assert sum(p['bytes'] for p in ready['layers'].values())+ready['locator_index']['bytes']<=LIMITS['combined_body']
    source=read_json(read(C76/'source_namespaces.json',mf['source_namespaces.json']))['source_file']
    import pyarrow as pa
    import pyarrow.parquet as pq
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    p=ready['locator_index']
    assert p['sha256']==mf['verified_observations.parquet']['sha256']
    b=read(C76/'verified_observations.parquet',p,'expected')
    t=pq.ParquetFile(pa.BufferReader(b)).read(columns=[
        'native_security_id','date','source_namespace_id','carrier_row_group','carrier_row_offset',
        'carrier_physical_ordinal','original_row_group','original_row_offset','source_row_id','assumed_available_at'],
        use_threads=False)
    index={}
    orig=set()
    for batch in t.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            k=(r['source_namespace_id'],r['carrier_physical_ordinal'])
            assert k[0] in (1,2) and k not in index and r['source_row_id'] not in orig
            orig.add(r['source_row_id'])
            index[k]=Coordinates(r['carrier_row_group'],r['carrier_row_offset'],r['original_row_group'],
              r['original_row_offset'],r['source_row_id'],r['native_security_id'],r['date'].isoformat(),
              None if r['assumed_available_at'] is None else r['assumed_available_at'].isoformat())
    assert len(index)==260754 and {n for n,_ in index}=={1,2}
    del t,b,orig
    lookup=Index(index)
    nodes={}
    rows={}
    for section in ('dependency_nodes','expected_rows'):
        for rel,entry in ready['layers'].items():
            if not Path(rel).name.startswith(section):continue
            assert entry['sha256']==mf[rel]['sha256'] and entry['bytes']==mf[rel]['bytes']
            for r,_ in lines(read(C76/rel,entry,'expected')):
                if section=='dependency_nodes':
                    h,q=Node.parse(r,lookup)
                    assert h not in nodes
                    nodes[h]=q
                else:
                    k=tuple(r['key'])
                    assert k in needed and k not in rows
                    check_expected(r)
                    rows[k]=r
    assert rows.keys()==needed and len(nodes)==21911
    assert Counter(r['state'] for r in rows.values())==ready['states']
    assert sum(k[2] in REPS for k in needed)==3204
    uses={p['sha256'] for r in rows.values() for p in [r['direct_node'],*r['month_nodes'].values()]}
    assert uses==nodes.keys()
    by_year=defaultdict(set)
    for k in rows:by_year[k[0][:4]].add(k)
    return rows,nodes,lookup,source,by_year


def scan(data,commit,wanted,identity,on_row):
    plain=sha256()
    actual={}
    states=Counter()
    total=0
    for r,line in lines(data,canonical=True):
        plain.update(line)
        total+=len(line)
        k=key(r)
        if k in actual or k not in wanted or r['typed_supply_manifest_hash']!=identity:
            raise ValueError('UNEXPECTED_DUPLICATE_OR_WRONG_RUN_KEY')
        actual[k]=row_fingerprint(r,line)
        states[r['state']]+=1
        on_row(k,r)
    if (actual.keys()!=wanted or states!=commit['states'] or plain.hexdigest()!=commit['plain_sha256']
        or len(actual)!=commit['keys'] or digest(wire(sorted(actual)))!=commit['key_sha256']):
        raise ValueError('COMMITTED_SHARD_KEYS_STATES_OR_SHA')
    return actual,total


def pin_from(binding,stage,year,name):
    spec=binding['lanes'][stage][year][name]
    expected=Path('shards' if stage=='resumed' else 'baseline')/year/name
    assert Path(spec['relative_path'])==expected
    return spec


def control_check(bind):
    assert bind['status']=='CONTROLLER_BOUND_FINISHED_A70_COMPARISON'
    assert bind['a69_code_manifest_sha256']==A69_MANIFEST and bind['c76_ready_sha256']==C76_READY
    assert bind['expected_keys']==16287
    root=Path(bind['candidate_root']).resolve()
    manifest=Path(bind['candidate_final_manifest']['path']).resolve()
    assert root==ROOT and manifest==A70/'delivery_manifest.json'
    assert bind['candidate_final_manifest']['sha256']==MAN and bind['calculation_run_id']==IDENT
    assert set(bind['idempotent_native'])=={'idempotent_native.log','idempotent_native.exit','native_sessions.json'}
    extra=[]
    for name,spec in bind['idempotent_native'].items():
        path=Path(spec['path']).resolve()
        assert path==A70/name and spec['relative_path']==name
        extra.append(path)
    return root,manifest,extra


def check_idempotent(log,exit_file,native,ident,release):
    rows=[read_json(r) for r in log.splitlines() if r.strip()]
    assert len(rows)==1
    r=rows[0]
    assert r['stage']=='A69_PHASE_COMPLETE' and r['pid']==4659 and r['run_id']==ident
    assert r['phase']=='resume' and r['keys']==16287 and r['context_calls']==0 and exit_file.strip()==b'0'
    s=native['idempotent']
    assert s['session_id']==14479 and s['tty'] is True and s['exit_code']==0 and s['native_log']=='idempotent_native.log'
    assert Path(s['cwd'])==ROOT.parent and s['env']['A69_CONTROLLER_RELEASE_SHA256']==release['sha256']
    assert s['argv'][-9:]==['-u','runner.py','--real','--phase','resume','--run-dir',ROOT.name,'--release',release['path']]
    return dict(pid=r['pid'],session=s['session_id'],exit_code=s['exit_code'],context_calls=r['context_calls'],keys=r['keys'])


def run(binding_path, binding_sha, out):
    start=time.monotonic()
    bind_raw=binding_path.read_bytes()
    assert digest(bind_raw)==binding_sha and len(bind_raw)<=32<<20
    bind=read_json(bind_raw)
    rx=Reads(*control_check(bind))
    rx.total['control']+=len(bind_raw)
    rx.events.append(dict(path=str(binding_path),bytes=len(bind_raw),sha256=binding_sha,role='control_binding',opens=1))
    result={}
    samples=[]
    rc=2
    try:
        manifest_spec=bind['candidate_final_manifest']
        path=Path(manifest_spec['path'])
        manifest=read_json(rx.read(path,manifest_spec))
        assert manifest['file_count']==132 and manifest['run_id']==IDENT
        assert manifest['a69_frozen']['sha256']==A69_MANIFEST and manifest['release']==bind['adopted_release']
        # Exact part pins are selected by the adopted binding and must be in
        # the freeze manifest, even when the latter contains other artifacts.
        arr=manifest.get('files',manifest.get('members'))
        assert isinstance(arr,list)
        bound={Path(q.get('path') or (path.parent/q['relative_path'])).resolve():(q['bytes'],q['sha256']) for q in arr}
        for matrix in bind['lanes'].values():
            for parts in matrix.values():
                for item in parts.values():
                    p=(rx.root/item['relative_path']).resolve()
                    assert bound[p]==(item['bytes'],item['sha256'])
        for spec in bind['receipts'].values():
            assert bound[(rx.root/spec['relative_path']).resolve()]==(spec['bytes'],spec['sha256'])
        caps=sum(p['bytes'] for matrix in bind['lanes'].values() for parts in matrix.values() for name,p in parts.items()
                 if name=='features.jsonl.gz')
        assert caps==bind['candidate_body_bytes']==173277628
        caps+=27303919 # exact own C76 index plus four compressed expectation layers
        assert caps==bind['combined_compressed_bytes']==200581547
        assert caps<=LIMITS['combined_body'],'APPROVED_COMPRESSION_READ_CAP'
        receipts={k:read_json(rx.read(rx.root/p['relative_path'],p)) for k,p in bind['receipts'].items()}
        ident=bind['calculation_run_id']
        assert all(r['run_id']==ident for r in receipts.values())
        rows,nodes,index,source,by_year=expected(rx.read)
        assert set(bind['lanes'])=={'resumed','baseline'} and all(set(x)==set(by_year) for x in bind['lanes'].values())
        assert set(receipts)=={'prefix','resume','baseline'}
        for stage,n in (('prefix',5856),('resume',16287),('baseline',16287)):
            assert receipts[stage]['phase']==stage and receipts[stage]['combined_scope_keys']==n
        native={}
        for name,spec in bind['idempotent_native'].items():
            assert bound[Path(spec['path'])]==(spec['bytes'],spec['sha256'])
            native[name]=rx.read(spec['path'],spec)
        result['idempotent']=check_idempotent(native['idempotent_native.log'],native['idempotent_native.exit'],
                      read_json(native['native_sessions.json']),ident,bind['adopted_release'])
        prefixes={year for year in by_year if year<='2019'}
        assert set(receipts['prefix']['completed'])==prefixes
        buf=None
        observed=Counter()
        failures=Counter()
        max_error={}
        stage_wires={}
        sums={}
        mismatches=[]
        roundtrip_issues=[]
        for stage in ('resumed','baseline'):
            stage_wires[stage]={}
            sums[stage]=0
            for y in sorted(by_year):
                cp=pin_from(bind,stage,y,'commit.json')
                part=pin_from(bind,stage,y,'features.jsonl.gz')
                meta=read_json(rx.read(rx.root/cp['relative_path'],cp))
                receipt=receipts['resume' if stage=='resumed' else 'baseline']
                assert meta['run_id']==ident and meta['year']==y and meta['compressed']=={k:part[k]for k in ('bytes','sha256')}
                assert meta==receipt['completed'][y]
                if stage=='resumed' and y in prefixes:assert meta==receipts['prefix']['completed'][y]
                buf=rx.read(rx.root/part['relative_path'],part,'candidate')
                def compare(k,r):
                    if stage=='baseline':return
                    e=rows[k]
                    try:
                        problems,details=compare_row(r,e,index,nodes,source,ident)
                    except (KeyError,ValueError,TypeError,AssertionError,OverflowError) as error:
                        problems=['row_contract_exception']
                        details={'class':type(error).__name__,'error':str(error)[:400]}
                    observed['math_compared']+=1
                    observed['representative']+=k[2] in REPS
                    observed['math_all_fields_match']+=not problems
                    if problems:
                        failures.update(problems)
                        mismatches.append(dict(key=k,problems=problems,
                            expected_state=e['state'],actual_state=r.get('state'),
                            expected_raw=e['raw_value'],actual_raw=r.get('raw_value'),
                            expected_clock=e['latest_input_available_at'],actual_clock=r.get('latest_input_available_at'),
                            expected_reason=e['reason'],actual_reason=r.get('reason',r.get('reason_codes')),
                            evidence=details))
                        if observed['captured_examples']<120:
                            observed['captured_examples']+=1
                            samples.append(dict(key=k,problems=problems,evidence=details))
                    err=details.get('abs_error')
                    if err is not None and math.isfinite(err):max_error[k[2]]=max(max_error.get(k[2],0.),err)
                fps,expanded=scan(buf,meta,by_year[y],ident,compare)
                stage_wires[stage].update(fps)
                sums[stage]+=expanded
                buf=None
        assert stage_wires['resumed'].keys()==stage_wires['baseline'].keys()==rows.keys()
        roundtrip=Counter()
        for k,r in stage_wires['resumed'].items():
            b=stage_wires['baseline'][k]
            flags=[]
            for p,n in enumerate(('fully_canonical','ordered_dependency_wire','raw_bits')):
                roundtrip[n]+=r[p]==b[p]
                if r[p]!=b[p]:flags.append(n)
            if flags:roundtrip_issues.append(dict(key=k,problems=flags))
        detail=wire(dict(math=mismatches,resume_vs_baseline=roundtrip_issues))
        assert len(detail)<=16<<20
        with (out/'all_differences.json.gz').open('xb') as f:
            with gzip.GzipFile(fileobj=f,filename='',mode='wb',mtime=0) as z:z.write(detail)
        result['difference_rows']=dict(math=len(mismatches),resume_vs_baseline=len(roundtrip_issues))
        result.update(counts=observed,failures=failures,max_error=max_error,full_row_roundtrip=roundtrip,
                      expanded_candidate_bytes=sums,expected_keys=len(rows),proof='all rows decoded and independently canonicalized')
        rc=0 if not failures and set(roundtrip.values())=={len(rows)} else 2
    except Exception:
        result['failure']=traceback.format_exc()
        print(result['failure'],flush=True)
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        if rss>LIMITS['rss']:rc=2
        result.update(pid=os.getpid(),exit_code=rc,elapsed=time.monotonic()-start,rss_bytes=rss,read_bytes=rx.total,reads=rx.events,
                      A68_reads=0,original_sources=0,old_answer_reads=0,production_kernel_calls=0,effect_runs=0)
        for name,obj in [('result.json',result),('bounded_differences.json',samples)]:
            payload=wire(obj)+b'\n'
            assert len(payload)<LIMITS['output']//2
            (out/name).write_bytes(payload)
    return rc


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--binding',type=Path,required=True)
    p.add_argument('--binding-sha256',required=True)
    p.add_argument('--out',required=True)
    a=p.parse_args()
    assert Path(a.out).name==a.out and a.out.startswith('actual_compare_') and len(a.binding_sha256)==64
    target=H/a.out
    target.mkdir()
    sys.exit(run(a.binding,a.binding_sha256,target))
