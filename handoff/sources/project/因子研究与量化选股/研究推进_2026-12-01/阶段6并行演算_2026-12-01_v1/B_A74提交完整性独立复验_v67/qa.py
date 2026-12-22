"""Independent replay of B66's commit faults against the exact A74 build."""
from collections import Counter
from copy import deepcopy
from datetime import datetime, date, timezone
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import json
import os
import resource
import shutil
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
A=N/'A_首桶提交完整性修复_v74'
OLD=N/'B_A73薄运行器独立验收_v66'
C84=N/'C_A73原生Claude窄审_v84'
MANIFEST='4d6b0fbb8e2794ac1bc6b3e5ff347b7f35ff6645d7e781c3c18f2182be3c15d0'
GUARD='300f5cfd18bb2ba61899ffc6fed8d93cdaa69321d9602ff06190e464b43db515'
B66_FINDINGS='9d5956a4e1935735b83fd1e62f1a7ec603d5bbbc79d9765094d98c70d27d6b5f'
MIB=1<<20
READ=Counter()
PROCESSES=[]
CHECKS={}
OPEN_C84={}


def digest(x):return sha256(x).hexdigest()

def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()

def read(p):
    raw=p.read_bytes()
    READ['independent_named_reads']+=len(raw)
    assert sum(READ.values())<64*MIB
    return raw

def doc(p):return json.loads(read(p))

def save(p,x):
    data=wire(x)+b'\n'
    assert len(data)+sum(y.stat().st_size for y in H.rglob('*') if y.is_file())<64*MIB
    with p.open('xb') as out:out.write(data)

def mark(name,ok=True,detail=None):
    CHECKS[name]=dict(pass_=bool(ok),detail=detail)
    assert ok,(name,detail)

def exact_pin(p):
    b=read(p)
    return dict(path=str(p),bytes=len(b),sha256=digest(b))

def table_pin(p):
    b=read(p)
    return dict(path=str(p),bytes=len(b),sha256=digest(b))

def verify_deps():
    rb=read(A/'delivery_manifest.json')
    assert len(rb)==258669 and digest(rb)==MANIFEST
    m=json.loads(rb)
    assert m['member_count']==len(m['files'])==576
    refs={x['relative_path']:x for x in m['files']}
    for x in m['files']:
        p=A/x['relative_path']; assert p.resolve()==p and p.is_relative_to(A) and str(p)==x['path']
        raw=read(p)
        assert len(raw)==x['bytes'] and digest(raw)==x['sha256']
    mark('A74_576_frozen_members_exact',detail={'bytes':m['total_bytes']})
    for name in ('thinrunner.py','commit_guard.py','frozen_a73.py'):
        raw=read(A/name)
        assert digest(raw)==refs[name]['sha256']
        if name=='commit_guard.py':assert digest(raw)==GUARD
        with (H/name).open('xb') as dest:dest.write(raw)
    old=read(OLD/'FINDING_READY.json')
    assert digest(old)==B66_FINDINGS
    old=json.loads(old)
    for r in old['mutated_artificial_commit_pins']:
        assert exact_pin(Path(r['path']))==r
    mark('preserved_original_B66_four_counterexample_pins')
    return old

def run(root,phase,label,expected=0):
    argv=[sys.executable,'-B','-u',str(H/'thinrunner.py'),'--artificial','--run-dir',str(root),'--phase',phase]
    with subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,cwd=H,
         env=dict(os.environ,OMP_NUM_THREADS='2',OPENBLAS_NUM_THREADS='2',POLARS_MAX_THREADS='2')) as p:
        out,err=p.communicate(timeout=45)
        pid=p.pid
        rc=p.returncode
    with (H/f'{label}.log').open('xb') as f:f.write(out+err)
    PROCESSES.append(dict(pid=pid,exit=rc,label=label,argv=argv))
    assert rc==expected,(label,rc,err.decode())
    if rc:
        found=list(root.glob(f'failed_{phase}_*.json'))
        assert len(found)==1
        failure=doc(found[0])
        assert all(e['role']=='control' for e in failure['read_control_events'])
        return failure
    io=doc(root/f'io_{phase}_{pid}.json')
    READ['child_control']+=io['control_bytes_actual_audit']
    assert sum(READ.values())<64*MIB
    assert io['native_origin']=='ARTIFICIAL_NATIVE_SHAPE' and io['raw_source_opens']==0
    assert all(e['role']=='control' for e in io['paths'])
    return doc(root/f'invocation_{phase}_{pid}.json')

def tree(root):
    return {str(p.relative_to(root)):digest(read(p)) for p in sorted(root.rglob('*')) if p.is_file()}

def key(row):return (row['period_id'],row['native_security_id'],row['source_id'],row['component_id'])

def compare_wire(row):
    loc=row['dependency_locators']
    ordered=list(loc.items()) if isinstance(loc,dict) else loc
    derived=[(k,row['physical_month_dependencies'][k]) for k in sorted(row['physical_month_dependencies'])]
    return digest(wire(row)),digest(wire([ordered,derived,row.get('dependency_states')]))

def expected_identity(thin,fixture,raw,rx):
    mod=rx.import_member('_b67_bindings_for_identity',thin.A69,'supply.py')
    engine=mod.Engine(rx,'ARTIFICIAL_NATIVE_SHAPE')
    codes=dict(
        a74_launcher=digest(read(A/'thinrunner.py')),
        a74_commit_version='A74_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V1',
        a74_commit_verifier=GUARD,a73_prepare=thin.PREPARE_SHA,
        a73_input_manifest=thin.INPUT_SHA,a73_thin_manifest=thin.THIN_SHA,
        a73_original_thinrunner=thin.ORIGINAL_RUNNER_SHA)
    scope=fixture['plan']['exact_scope']
    def make(builds):
        return digest(wire(dict(profile=thin.PROFILE,calculation=engine.bindings,
          parent={'public_fixture':digest(raw)},codes=builds,axis=scope['canonical_keys_sha256'],target_key_count=scope['keys'])))
    return make(codes),make(dict(codes,a74_commit_verifier='0'*64)),codes

def positive(thin):
    root=H/'run_independent_positive'
    h1=run(root,'H1','new_h1')
    pre=tree(root/'committed')
    coords=tree(root/'native_coordinates')
    h2=run(root,'H2','new_h2')
    retry=run(root,'H2','new_h2_idempotent')
    base=run(root,'baseline','new_uninterrupted')
    after=tree(root/'committed')
    mark('all_H1_bytes_and_shared_sidecar_before_after',all(after[k]==v for k,v in pre.items())
         and coords==tree(root/'native_coordinates'),len(pre))
    mark('H2_idempotent_checks_committed_but_zero_input_or_formula_replay',
        retry['counts']=={'skipped_existing_keys':732} and retry['owned_native_events']==[]
         and retry['owned_cache_arrow_bytes']==0 and retry['checkpoint_owned_read_bytes']>0)
    raw=read(root/'synthetic_input'/'input.json')
    model=json.loads(raw)
    rx=thin.Inputs()
    c=rx.import_member('codec',thin.A71,'codec.py')
    expected,wrong,builds=expected_identity(thin,model,raw,rx)
    mark('repair_SHA_changes_exact_runtime_run_identity',
        wrong!=expected and {v['identity'] for v in (h1,h2,retry,base)}=={expected},builds)
    report=Counter()
    rows={}
    verified=thin.CommitVerifier(c,model['geometry'],GUARD,'ARTIFICIAL_NATIVE_SHAPE',expected,thin.rss)
    for d in sorted((root/'committed').iterdir()):
        label,seq=d.name.split('_')
        node=model['plan']['phase_keys'][label]['microbatches'][int(seq)-1]
        a=verified.verify(d,label,node)
        other=root/'baseline'/d.name
        b=verified.verify(other,label,node)
        assert set(a['files'])==set(c.SCHEMAS)-{'coordinates'}
        assert [int(Path(x['path']).stem) for x in a['coordinate_pins']]==node['native_ids']
        for x,y in zip(thin.decoded_microbatch(c,d,a,model['geometry']),
                     thin.decoded_microbatch(c,other,b,model['geometry']),strict=True):
            k=key(x)
            assert k not in rows and k==key(y) and compare_wire(x)==compare_wire(y)
            assert x['typed_supply_manifest_hash']==expected and x['origin']=='ARTIFICIAL_NATIVE_SHAPE'
            rows[k]=x['state']
            report[x['state']]+=1
    scope=model['plan']['exact_scope']
    keys={(p,n,s,'raw') for p,ns in scope['membership'].items() for n in ns for s in scope['source_ids']}
    mark('real_codec_H1H2_wire_types_1220_ARTIFICIAL',rows.keys()==keys and len(keys)==1220 and
         report=={'FINITE':883,'SOURCE_NULL':272,'HELD':65},dict(report))
    mark('all_native_part_targets_clipped',all(x['excluded_after_native_cap']>0
         for v in (h1,h2,base) for x in v['owned_native_events']))
    return root,model,c,expected


def clone(good,root,commit):
    d=root/'committed'/good.name
    d.mkdir(parents=True)
    side=root/'native_coordinates'
    side.mkdir()
    item=deepcopy(commit)
    for kind,entry in item['files'].items():
        path=d/(kind+'.parquet')
        src=Path(entry['path'])
        shutil.copyfile(src,path)
        entry['path']=str(path)
    for entry in item['coordinate_pins']:
        src=Path(entry['path'])
        path=side/src.name
        shutil.copyfile(src,path)
        entry['path']=str(path)
        save(path.with_suffix('.json'),entry)
    return d,item


def negatives(thin,root,model,codec,identity,old):
    good=root/'committed'/'H1_01'
    original=doc(good/'commit.json')
    node=model['plan']['phase_keys']['H1']['microbatches'][0]
    native=node['native_ids'][0]
    expect={
       'all_codec_file_refs_missing':'CHECKPOINT_REQUIRED_RESULT_TABLES',
       'all_coordinate_refs_missing':'CHECKPOINT_REQUIRED_NATIVE_COORDINATES',
       'claimed_complete_false':'CHECKPOINT_COMPLETION_OR_ORIGIN',
       'claimed_wrong_origin':'CHECKPOINT_COMPLETION_OR_ORIGIN',
       'one_codec_reference_missing':'CHECKPOINT_REQUIRED_RESULT_TABLES',
       'one_actual_file_missing':'CHECKPOINT_PATH_NOT_CANONICAL_OR_MISSING',
       'wrong_native_coordinate':'CHECKPOINT_COORDINATE_NATIVE_OR_NAMESPACE',
       'wrong_schema_fresh_sha':'CHECKPOINT_TABLE_SCHEMA:facts',
       'lying_plain_sha_complete_true':'CHECKPOINT_COMPLETE_WIRE',
       'wrong_repair_binary_sha':'CHECKPOINT_VERSION_MISMATCH_LEGACY_OR_STALE',
    }
    original_bad={Path(r['path']).parent.name:doc(Path(r['path'])) for r in old['mutated_artificial_commit_pins']}
    # The four exact original variants remain unchanged. For each behavior,
    # mutate a fresh otherwise valid A74 commit so a legacy-version rejection
    # cannot masquerade as fixing the intended boundary.
    for r in old['mutated_artificial_commit_pins']:
        assert Path(r['path']).is_relative_to(OLD/'negative_commits')
    src_by_case={Path(r['path']).parts[Path(r['path']).parts.index('negative_commits')+1]:doc(Path(r['path']))
                 for r in old['mutated_artificial_commit_pins']}
    bound={}
    for case,reason in expect.items():
        d,c=clone(good,H/'negative'/case,original)
        if case in src_by_case:
            field={
               'all_codec_file_refs_missing':'files','all_coordinate_refs_missing':'coordinate_pins',
               'claimed_complete_false':'complete_wire_match','claimed_wrong_origin':'result_origin'
            }[case]
            c[field]=src_by_case[case][field]
        elif case=='one_codec_reference_missing':
            del c['files']['atoms']
        elif case=='one_actual_file_missing':
            (d/'atoms.parquet').rename(d/'atoms.retained_fault_fixture')
        elif case=='wrong_native_coordinate':
            path=Path(c['coordinate_pins'][0]['path'])
            t=pq.read_table(path,use_threads=False)
            start=t.schema.get_field_index('native')
            t=t.set_column(start,'native',pa.array([native+64]*len(t),type=pa.int64()))
            path.rename(path.with_suffix('.original'))
            pq.write_table(t,path)
            c['coordinate_pins'][0]=table_pin(path)
            m=path.with_suffix('.json')
            m.rename(m.with_suffix('.original'))
            save(m,c['coordinate_pins'][0])
        elif case=='wrong_schema_fresh_sha':
            path=d/'facts.parquet'
            path.rename(d/'facts.original')
            pq.write_table(pa.table({'impostor':[1]}),path)
            c['files']['facts']=table_pin(path)
        elif case=='lying_plain_sha_complete_true':
            c['plain_sha256']='1'*64
        elif case=='wrong_repair_binary_sha':
            c['commit_verifier_sha256']='2'*64
        save(d/'commit.json',c)
        before=exact_pin(d/'commit.json')
        try:
            thin.CommitVerifier(codec,model['geometry'],GUARD,'ARTIFICIAL_NATIVE_SHAPE',identity,thin.rss).verify(d,'H1',node)
        except ValueError as e:
            mark(case+'_rejected',reason in str(e),{'reason':str(e),'receipt':before})
        else:
            raise AssertionError(case)
        assert exact_pin(d/'commit.json')==before
        bound[case]=d
    # End-to-end H2 with a new run folder, original fixture bytes and an
    # incomplete commit. It must fail before cache input and leave the commit unchanged.
    path=H/'run_invalid_h2'
    shutil.copytree(root/'synthetic_input',path/'synthetic_input')
    d,c=clone(good,path,original)
    c['files']={}
    save(d/'commit.json',c)
    before=exact_pin(d/'commit.json')
    r=run(path,'H2','negative_actual_h2',expected=1)
    mark('actual_H2_rejects_missing_tables_before_committing_or_replay',
         'CHECKPOINT_REQUIRED_RESULT_TABLES' in r['traceback'] and exact_pin(d/'commit.json')==before
         and not list((path/'committed').glob('H2*')) and not list(path.glob('*pending*')))


def c84_open_issues(thin,codec):
    for name in ('local_repro.py','local_addendum.py','local_result.json','local_addendum_result.json'):
        OPEN_C84[name]={'C84_public_artifact':exact_pin(C84/name)}
    target=H/'c84_replay'
    target.mkdir()
    coords=target/'native_coordinates'
    coords.mkdir()
    local=thin.LocalCodec.__new__(thin.LocalCodec)
    local.dir=coords
    local.codec=codec
    local.a72=SimpleNamespace(exact_table=lambda a,b:a.equals(b,check_metadata=True))
    local.opts={}
    t=pa.table({
        'source_namespace_id':pa.array([1],type=pa.uint8()),
        'carrier_physical_ordinal':pa.array([7],type=pa.int64()),
        'source_row_id':pa.array([19],type=pa.int64()),
        'native_security_id':pa.array([800008],type=pa.int64()),
        'date':pa.array([date(2010,1,29)],type=pa.date32()),
        'assumed_available_at':pa.array([datetime(2010,2,1,21,tzinfo=timezone.utc)],type=pa.timestamp('ns',tz='UTC'))
    })
    original=thin.save
    def at_marker(p,item):
        assert p==coords/'800008.json'
        assert p.with_suffix('.parquet').is_file() and not p.exists()
        raise InterruptedError('artificial stop after sidecar Parquet before marker')
    thin.save=at_marker
    try:
        local.sidecar(800008,t)
    except InterruptedError:
        pass
    else:
        raise AssertionError('could not stage orphan')
    finally:
        thin.save=original
    try:
        local.sidecar(800008,t)
    except ValueError as e:
        mark('C84_orphan_sidecar_still_reproduces_in_A74','UNCOMMITTED_NATIVE_COORDINATE_CANDIDATE' in str(e),
             {'reason':str(e),'retained_orphan':str(coords/'800008.parquet')})
    else:
        raise AssertionError('orphan unexpectedly repaired in frozen A74')

    budget=target/'budget'
    budget.mkdir()
    (budget/'prior-artificial.bin').write_bytes(b'x'*4096)
    # Bound the genuine A73 save imported by A74. Do not consume real
    # disk, fake a production result or modify shared global config.
    p=sys.modules['prepare_bucket']
    prior_h,prior_cap,prior_rss=p.H,p.CAP,p.rss
    p.H,p.CAP,p.rss=budget,{'output':2048,'disk':0,'rss':1},lambda:0
    names=['ordinary_artificial.json','failed_H1_artificial.json']
    messages={}
    try:
        for name in names:
            try:
                thin.save(budget/name,{'reason':'synthetic capped write'})
            except ValueError as e:
                messages[name]=str(e)
            else:
                messages[name]='accepted'
    finally:
        p.H,p.CAP,p.rss=prior_h,prior_cap,prior_rss
    mark('C84_exhausted_shared_output_still_blocks_failure_receipt_in_A74',
         set(messages.values())=={'OUTPUT_RSS_OR_DISK_CAP'} and not (budget/names[-1]).exists(),messages)


def main():
    print('B67 independent PID',os.getpid(),flush=True)
    old=verify_deps()
    import thinrunner as thin
    root,model,codec,identity=positive(thin)
    negatives(thin,root,model,codec,identity,old)
    c84_open_issues(thin,codec)
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    mark('bounded_main_RSS',peak<1<<30,peak)
    q=dict(status='A74_COMMIT_INTEGRITY_FIX_INDEPENDENTLY_ACCEPTABLE_C84_TWO_OPEN',pid=os.getpid(),
        a74_manifest=MANIFEST,a74_guard=GUARD,artificial_profile=True,runs=PROCESSES,checks=CHECKS,
        ordered_control_bytes=READ,peak_rss=peak,C84_public=C84.name,
        C84_input_provenance=OPEN_C84,actual_A73_cache_reads=0,actual_outputs_read=0,effect_runs=0,
        actual_36844_execution_released=False)
    save(H/'qa_result.json',q)
    print(q['status'],len(CHECKS),'checks,',len(PROCESSES),'native child commands',flush=True)

if __name__=='__main__':main()
