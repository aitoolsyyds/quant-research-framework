"""Released-residual metadata or resumable G5 ARY raw preparation. No factors."""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
import argparse
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import os
import re
import resource
import shutil
import struct
import sys
import time
import zipfile

from metadata_plan import H, BASE, CTL, MIB, require, sha, select_meta, stat_pin, st

ORD='parquet_physical_ordinal'
ARY_FIELDS=('revenue','revenueusd','rnd')
OTHER={'ARQ','ART','MRY','MRQ','MRT'}
OUTPUT_CAP=32*MIB
MAX_RSS=1024*MIB
D57=BASE/'D_财报四锚点事实质量物化_v57/materialize.py'
D60=BASE/'D_财报原生版本证据修复_v60/native_supply.py'


def bounded_control(path,ledger,pin=None):
    path=Path(path)
    prior=st(path)
    if pin:
        require(prior[2]==pin['bytes'] and ('mtime_ns' not in pin or prior[3]==pin['mtime_ns']),
            'control stat')
    require(sum(x['bytes'] for x in ledger)+prior[2]<=64*MIB,'control cap')
    with path.open('rb') as f:
        raw=f.read(prior[2]+1)
    h=sha(raw)
    require(len(raw)==prior[2] and st(path)==prior and (not pin or h==pin['sha256']),'control pin')
    ledger.append(dict(path=str(path),bytes=len(raw),sha256=h))
    return raw


def jsondump(path, value):
    raw=(json.dumps(value,separators=(',',':'),ensure_ascii=False)+'\n').encode()
    tmp=path.with_suffix('.pending')
    with tmp.open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)
    return dict(path=str(path),bytes=len(raw),sha256=sha(raw))


def scoped_token(path,digest,ledger):
    p=path.resolve()
    require(p.parent==CTL,'controller scope path')
    raw=bounded_control(p,ledger)
    require(sha(raw)==digest,'controller receipt pin')
    return json.loads(raw)


def residual_packed(path,req,ledger):
    src=req['source']
    before=stat_pin(path,src)
    require(before==src['identity'],'original committed stat identity')
    f=req['footer_range']
    cap=f['length']+f.get('body_cap',0)
    def once(source,offset,length):
        require(offset>=4 and length>0 and offset+length<=src['bytes'],'exact footer read address')
        source.seek(offset)
        raw=source.read(length)
        ledger.append(dict(path=str(path),offset=offset,bytes=len(raw),sha256=sha(raw)))
        require(len(raw)==length,'footer segment short read')
        return raw
    old=len(ledger)
    with path.open('rb',buffering=0) as source:
        if f['mode']=='PENDING_EXACT_RESIDUAL_FOOTER':
            raw=once(source,f['offset'],f['length'])
            n,tag=struct.unpack('<I4s',raw[-8:])
            require(tag==b'PAR1' and n==f['expected_footer_body_bytes'] and len(raw)==n+8,
                    'known footer exact size or magic changed')
            body,trailer=raw[:-8],raw[-8:]
        else:
            require(f['mode']=='PENDING_TRAILER_ONLY_THEN_EXACT_FOOTER','residual scope')
            trailer=once(source,f['offset'],8)
            n,tag=struct.unpack('<I4s',trailer)
            require(tag==b'PAR1' and 0<n<=f['body_cap'],'new footer size cap')
            body=once(source,f['offset']-n,n)
    require(st(path)==before and sum(v['bytes'] for v in ledger[old:])<=cap,'footer post-open stat and cap')
    return b'PAR1'+body+trailer,src['bytes']-8-n


def finish_metadata(args,token,control):
    import pyarrow as pa
    import pyarrow.parquet as pq
    plan_path=H/'projection_plan.json'
    raw=bounded_control(plan_path,control)
    plan=json.loads(raw)
    require(token.get('status')=='D68_EXACT_RESIDUAL_FOOTERS_ONLY_RELEASED'
        and token.get('plan_sha256')==sha(raw)
        and token.get('footer_cap')==plan['prospective_residual_footer_cap']
        and token.get('distinct_files')==len(plan['missing_footer_plan']),'NO_RESIDUAL_READ_RELEASE')
    out=args.out.resolve()
    require(out.parent==H and not out.exists(),'new owned output')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    out.mkdir()
    ledger=[]
    receipt=dict(status='FAILED_BEFORE_COMPLETION',source_body_reads=0,pid=os.getpid())
    start=time.monotonic()
    archive=out/'residual_footers.zip'
    try:
        parents={x['part_id']:x for x in plan['source_parts']}
        temporary=[]
        for request in plan['missing_footer_plan']:
            part=parents[request['part_id']]
            role=request['role']
            packed,stop=residual_packed(Path(request['source']['path']),request,ledger)
            metadata=pq.read_metadata(pa.BufferReader(packed))
            groups=select_meta([part['ordinal']],plan['columns'][role],metadata,stop)
            known=part['roles'][role]
            require(sum(x['rows'] for x in groups)==part['rows']
                and sum(s[1] for g in groups for s in g['spans'])==known['V21_projection_bound'],
                'residual well formed but physical total mismatch')
            name=f"{part['part_id']}_{role}.footer"
            temporary.append((name,packed,known,groups))
        require(sum(x['bytes'] for x in ledger)<=token['footer_cap'],'whole footer cap')
        with zipfile.ZipFile(archive,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as z:
            for name,blob,_,_ in temporary:
                z.writestr(name,blob)
        blob=archive.read_bytes()
        pin=dict(path=str(archive),bytes=len(blob),sha256=sha(blob))
        for name,data,known,groups in temporary:
            known['metadata']=dict(mode='CACHED_ZIP_FOOTER',local=pin,member=name,bytes=len(data),sha256=sha(data))
            known['groups']=groups
        require(all(s['groups'] for p in plan['source_parts'] for s in p['roles'].values()),'complete physical plan')
        plan['status']='EXACT_COMPLETE_METADATA_ONLY_WAIT_BODY_RELEASE'
        plan['source_body_reads']=0
        plan['residual_footer_archive']=pin
        receipt.update(status=plan['status'],complete_plan=jsondump(out/'projection_completed.json',plan))
    except BaseException as error:
        receipt['error']=repr(error)
        raise
    finally:
        receipt.update(source_footer_ledger=ledger,source_footer_bytes=sum(x['bytes'] for x in ledger),
                       control_ledger=control,elapsed=time.monotonic()-start,rss=rss())
        jsondump(out/'receipt.json',receipt)


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


class FooterInputs:
    def __init__(self,ledger):
        self.ledger=ledger
        self.packs={}
        self.zips={}

    def packed(self,ref):
        mode=ref['mode']
        p=ref['local']
        key=p['path']
        if mode=='A45_CACHED_FOOTER':
            blob=bounded_control(key,self.ledger,p)
        else:
            if key not in self.packs:
                self.packs[key]=bounded_control(key,self.ledger,p)
                if mode=='CACHED_ZIP_FOOTER':
                    self.zips[key]=zipfile.ZipFile(io.BytesIO(self.packs[key]))
            if mode=='KEY_PACK':
                blob=self.packs[key][ref['offset']:ref['offset']+ref['bytes']]
            else:
                require(mode=='CACHED_ZIP_FOOTER','unresolved footer cannot open a source')
                blob=self.zips[key].read(ref['member'])
        require(len(blob)==ref['bytes'] and sha(blob)==ref['sha256'],'reused footer sha')
        return blob


def import_public(path,pin,control,name):
    b=bounded_control(path,control,pin)
    spec=importlib.util.spec_from_file_location(name,str(path))
    module=importlib.util.module_from_spec(spec)
    sys.modules[name]=module
    exec(compile(b,str(path),'exec'),module.__dict__)
    return module


def scan_projection(pa,pq,d57,meta_inputs,role,entry,columns,meter,limits):
    source=entry['source']
    path=Path(source['path'])
    before=stat_pin(path,source)
    require(before==source['identity'],'committed source identity')
    packed=meta_inputs.packed(entry['metadata'])
    metadata=pq.read_metadata(pa.BufferReader(packed))
    groups=entry['groups']
    all_spans=sum(x[1] for g in groups for x in g['spans'])
    require(meter.body+all_spans<=limits['body_cap'],'source page cap before opening')
    shapes=[]
    with d57.SelectedPages(path,{'source_pin':source,'kind':role},meter) as raw:
        fd=os.fstat(raw.src.fileno())
        require([fd.st_dev,fd.st_ino,fd.st_size,fd.st_mtime_ns]==before,'opened new file')
        with pq.ParquetFile(pa.PythonFile(raw,mode='r'),metadata=metadata,pre_buffer=False) as reader:
            for g in groups:
                raw.rg=g['rg']
                raw.remaining={(s,n) for s,n,u in g['spans']}
                t=reader.read_row_group(raw.rg,columns=columns,use_threads=False).select(columns)
                lo,hi=g['ordinal']
                require(not raw.remaining and len(t)==g['rows'] and t[ORD].to_pylist()==list(range(lo,hi+1)),
                        'complete ordered physical ordinal')
                shapes.append(t)
                require(rss()<=MAX_RSS,'reader RSS cap')
    require(st(path)==before,'committed source stat changed')
    return pa.concat_tables(shapes)


def iso_lexeme(value):
    return value.isoformat() if isinstance(value,date) else value


def classify_row(f,q,k,filing_cap):
    require((f[ORD],q[ORD])==(k[ORD],k[ORD]),'three physical ordinals changed')
    typed=(f['ticker'],f['dimension'],iso_lexeme(f['date']),iso_lexeme(f['reportperiod']))
    lexical=tuple(k[f'k{i}'] for i in range(4))
    same_key=typed==lexical
    if same_key and typed[1] in OTHER:
        return 'UNRELATED_DIMENSION',same_key
    if typed[1] in OTHER and lexical[1] in OTHER:
        return 'UNRELATED_DIMENSION',same_key
    structural=all(q.get(c)==q.get('domain__'+c)==0
                   for c in ('ticker','dimension','date','reportperiod','fiscalperiod'))
    if (same_key and structural and type(f['date']) is date and f['date']>filing_cap
            and f['public_date']==f['date'] and f['revision_state']=='AR'):
        return 'KNOWN_FUTURE_FILING',same_key
    if f['dimension']=='ARY' or lexical[1]=='ARY' or not typed[1] or not lexical[1]:
        return ('PRESERVED_ARY_INPUT' if same_key else 'PRESERVED_KEY_CONFLICT'),same_key
    return 'PRESERVED_UNKNOWN_DIMENSION',same_key


def project_rows(pa, facts, quality, keys, filing_cap):
    for t in (facts,quality,keys):
        require(t.schema.field(ORD).type==pa.int64(),'int64 physical ordinals')
    fa,qu,ke=(t[ORD].to_pylist() for t in (facts,quality,keys))
    require(fa==qu==ke and len(fa)==len(set(fa)) and all(type(x) is int and x>=0 for x in fa),'ordinal alignment')
    positions=[]
    flags=[]
    eq=[]
    counts=Counter()
    for i,(f,q,k) in enumerate(zip(facts.to_pylist(),quality.to_pylist(),keys.to_pylist(),strict=True)):
        kind,matched=classify_row(f,q,k,filing_cap)
        counts[kind]+=1
        if kind.startswith('PRESERVED'):
            positions.append(i);flags.append(kind);eq.append(matched)
    take=pa.array(positions,pa.int64())
    selected=keys.take(take).append_column('d68_selection_state',pa.array(flags,pa.string()))
    selected=selected.append_column('source_key_context_equal',pa.array(eq,pa.bool_()))
    return (facts.take(take),quality.take(take),selected),dict(counts)


def commit_part(pq, folder, pid, projected, counts, reserve):
    target=folder/pid
    require(not target.exists(),'exclusive per-part pending identity')
    target.mkdir()
    hashes={}
    for role,t in zip(('facts','quality','keys'),projected,strict=True):
        path=target/(role+'.parquet.pending')
        pq.write_table(t,path,compression='zstd',row_group_size=8192)
        size=path.stat().st_size
        require(size<=reserve,'retained output cap before commit')
        reserve-=size
        raw=path.read_bytes()
        final=path.with_suffix('')
        os.replace(path,final)
        hashes[role]=dict(path=str(final),bytes=size,sha256=sha(raw),rows=len(t))
    jsondump(target/'part_commit.json',dict(status='COMPLETE_INPUT_TAPE',part_id=pid,files=hashes,counts=counts))
    return reserve,hashes


def opened_part_ids(run):
    opened={}
    for p in sorted(run.glob('part_*.json')):
        if p.name.endswith('_started.json'):
            d=json.loads(p.read_bytes())
            opened[d['part_id']]=d
    return opened


def execute_parts(args,token,ledger):
    import pyarrow as pa
    import pyarrow.parquet as pq
    plan_path=args.completed.resolve()
    require(plan_path.parent.parent==H,'owned completed metadata path')
    raw=bounded_control(plan_path,ledger)
    digest=sha(raw)
    plan=json.loads(raw)
    ids=token.get('part_ids')
    require(token.get('status')=='D68_ARY_NARROW_BODY_RELEASED'
            and token.get('completed_sha256')==digest
            and plan.get('status')=='EXACT_COMPLETE_METADATA_ONLY_WAIT_BODY_RELEASE'
            and isinstance(ids,list) and ids and len(set(ids))==len(ids)
            and token.get('output_cap')==OUTPUT_CAP and token.get('threads')==2,
            'NO_SCOPED_ARY_BODY_RELEASE')
    parts={p['part_id']:p for p in plan['source_parts']}
    require(set(ids)<=parts.keys(),'released part missing')
    decoded=sum(parts[p]['rows'] for p in ids)
    body=sum(s[1] for p in ids for v in parts[p]['roles'].values() for g in v['groups'] for s in g['spans'])
    require(decoded==token.get('rows_per_lane') and body==token.get('body_cap'),'exact body and row release')
    for k in ('exact_G5_state','exact_G5_spec'):
        pin=plan[k]
        bounded_control(pin['path'],ledger,pin)
    require(shutil.disk_usage(H).free>=8*1024*MIB,'disk reserve')
    run=args.out.resolve()
    require(run.parent==H,'owned output')
    if not run.exists():
        run.mkdir()
        jsondump(run/'run_binding.json',dict(completed_sha256=digest,part_ids=ids,token_sha256=args.release_sha256))
    else:
        binding=json.loads((run/'run_binding.json').read_bytes())
        require(binding==dict(completed_sha256=digest,part_ids=ids,token_sha256=args.release_sha256),'resume scope drift')
    opened=opened_part_ids(run)
    require(set(opened)<=set(ids),'opened journal outside released scope')
    completed={}
    for pid in opened:
        path=run/pid/'part_commit.json'
        require(path.is_file(),'read-started uncommitted part requires reconciliation; no auto reread')
        done=json.loads(path.read_bytes())
        require(done['part_id']==pid and done['status']=='COMPLETE_INPUT_TAPE','commit recovery drift')
        for p in done['files'].values():
            z=Path(p['path'])
            require(z.parent==run/pid and z.stat().st_size==p['bytes'] and sha(z.read_bytes())==p['sha256'],
                    'committed part no longer matches')
        completed[pid]=done
    pending=[p for p in ids if p not in completed]
    start=time.monotonic()
    stages=dict(status='RUNNING_INPUT_ONLY',done_prior=list(completed),scope=ids,pid=os.getpid(),source_footer_body_reads=0,formula_calls=0)
    helper=H/'runtime_pins.json'
    public=json.loads(bounded_control(helper,ledger))
    d57=import_public(D57,public['D57'],ledger,'d68_d57_exact_page_reader')
    meter=d57.Meter()
    footers=FooterInputs(ledger)
    cap=OUTPUT_CAP-131072-sum(x.stat().st_size for x in run.rglob('*') if x.is_file())
    require(cap>0,'no output reserve')
    tally={}
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    try:
        for pid in pending:
            if (run/f'part_{pid}_started.json').exists():
                raise ValueError('read-start journal exists')
            p=parts[pid]
            jsondump(run/f'part_{pid}_started.json',dict(part_id=pid,state='READ_STARTED_ONCE'))
            tables=[]
            lane_reads={}
            for role in ('facts','quality','keys'):
                prev,open_count=meter.body,len(meter.pages)
                tab=scan_projection(pa,pq,d57,footers,role,p['roles'][role],
                                    plan['columns'][role],meter,token)
                lane_reads[role]=dict(rows=len(tab),body_bytes=meter.body-prev,
                                      exact_pages=len(meter.pages)-open_count)
                tables.append(tab)
            projected, counts=project_rows(pa,*tables,date(2026,1,2))
            cap,bound=commit_part(pq,run,pid,projected,counts,cap)
            tally[pid]=dict(counts=counts,tapes=bound,lane_reads=lane_reads)
            del tables,projected
            print(json.dumps(dict(pid=os.getpid(),part=pid,state='COMMITTED',rss=rss(),
                new_source_body=meter.body),ensure_ascii=False),flush=True)
        stages['status']='COMPLETE_ARY_TAPES_PENDING_NATIVE_REFERENCE_ADOPTION'
    except BaseException as error:
        stages.update(status='FAILED_RETAINED_NO_AUTO_RESCAN',error=repr(error))
        raise
    finally:
        stages.update(new_parts=tally,new_exact_columns_bytes=meter.body,
            actual_source_page_reads=len(meter.pages),control_ledger=ledger,rss=rss(),
            elapsed=time.monotonic()-start)
        jsondump(run/f'run_receipt_{os.getpid()}.json',stages)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('footers','parts'))
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--release',type=Path,required=True)
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--completed',type=Path)
    args=parser.parse_args()
    for flag in ('OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS'):
        os.environ[flag]='2'
    ctrl=[]
    token=scoped_token(args.release,args.release_sha256,ctrl)
    if args.mode=='footers':
        finish_metadata(args,token,ctrl)
    else:
        require(args.completed is not None,'complete physical projection path')
        execute_parts(args,token,ctrl)


if __name__=='__main__':
    main()
