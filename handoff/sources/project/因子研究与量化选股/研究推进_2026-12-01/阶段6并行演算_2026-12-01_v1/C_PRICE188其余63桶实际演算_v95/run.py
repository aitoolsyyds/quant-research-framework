"""C95 exact-scope worker. Two lanes, each bucket has its own checkpoint and commit."""
import argparse,csv,gzip,io,json,math,os,resource,shutil,sys,time,traceback
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

HOME=Path(__file__).resolve().parent
N=HOME.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
C92=N/'C_PRICE188正式首批准备_v92'
C93=N/'C_PRICE188桶00实际演算_v93'
C94=N/'C_PRICE188桶00恢复演算_v94'
ROOT=HOME/'buckets'
RELEASE_SHA='38d5c10881103c4adba503ce29b48a32a00b6d0674a1d3921c28f1f757e2c6f1'

def require(ok,reason):
    if not ok: raise ValueError(reason)
def sha(data):return sha256(data).hexdigest()
def wire(o):return json.dumps(o,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
def read(pin,path=None):
    p=Path(pin['path'] if path is None else path)
    b=p.read_bytes()
    require((len(b),sha(b))==(pin['bytes'],pin['sha256']),'PIN:'+str(p))
    return b
def module(name,path,b):
    spec=spec_from_file_location(name,path)
    mod=module_from_spec(spec)
    sys.modules[name]=mod
    exec(compile(b,str(path),'exec'),vars(mod))
    return mod
def out(path,data):
    with path.open('xb') as f:
        f.write(data);f.flush();os.fsync(f.fileno())
    return dict(path=str(path),bytes=len(data),sha256=sha(data))
def atomic(path,data):
    tmp=path.with_suffix(path.suffix+'.pending')
    pin=out(tmp,data)
    tmp.rename(path)
    return dict(pin,path=str(path))
def tree_size(root):
    return sum(p.stat().st_size for p in root.rglob('*') if p.is_file()) if root.is_dir() else 0

def verify_bucket(b,a):
    ids=[t['native'] for t in b['targets']]
    parts=[r['pin'] for r in b['parts']]
    keys=b['expected_key_count']
    require(b['bucket']==a['bucket'] and type(b['bucket']) is int and 1<=b['bucket']<=63
            and ids==a['native_ids']==sorted(set(ids)) and ids and all(i%64==b['bucket'] for i in ids)
            and keys==a['expected_keys']==209*len(ids)
            and b['expected_key_sha256']==a['expected_key_sha256']
            and parts==a['input_parts'] and len(set(x['path'] for x in parts))==len(parts)
            and sum(x['bytes'] for x in parts)==a['cache_encoded_bytes'],'EXACT_BUCKET_RELEASE')
    return ids,parts

def initialize():
    p=CTL/'C95技术188其余63桶实际演算放行索引_v1.json'
    auth=p.read_bytes()
    require(sha(auth)==RELEASE_SHA,'C95_RELEASE_SHA')
    rel=json.loads(auth)
    require(rel['status']=='C95_REMAINING63_PRICE188_FIXED_ENDPOINT_REAL_PRODUCTION_RELEASED'
        and rel['bucket00_not_released_again'] is True and rel['effects_authorized'] is False
        and rel['original_source_reads']==0,'C95_RELEASE_SCOPE')
    plan=json.loads(read(rel['parent_scope']))
    basis={k:json.loads(read(v)) for k,v in rel['frozen_basis'].items()}
    m=basis['C92']['members']; c94=basis['C94']['files']
    b93=(C93/'delivery_manifest.json').read_bytes()
    require(sha(b93)=='405b92c41131f0e79a1c0542d48b50db82192c0eef1a791169c20ddfa450d66b','C93_ORACLE_CODE_PIN')
    o93=json.loads(b93)['files']['oracle.py']
    oracle=module('_c95_oracle',C93/'oracle.py',read(o93,C93/'oracle.py'))
    cb=module('_c95_calendar',C94/'calendar_boundary.py',read(c94['calendar_boundary.py'],C94/'calendar_boundary.py'))
    ck=module('_c95_checkpoint',C94/'checkpoint.py',read(c94['checkpoint.py'],C94/'checkpoint.py'))
    bridge=module('_c95_bridge',C92/'bridge.py',read(m['bridge.py'],C92/'bridge.py'))
    digest_contract=json.loads(read(m['execution_contract.json'],C92/'execution_contract.json'))
    dp=Path(digest_contract['frame_digest_source'])
    data=dp.read_bytes()
    require(sha(data)==digest_contract['frame_digest_code_sha256'],'FRAME_DIGEST_PIN')
    frame=module('_c95_frame',dp,data)
    code=N/'B_PRICE265真实拼接修复_v56'
    b56m=(code/'delivery_manifest.json').read_bytes()
    require(sha(b56m)=='731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d','B56_PIN')
    pin=next(x for x in json.loads(b56m)['files'] if x['relative_path']=='price_native.py')
    b56=module('_c95_b56',code/'price_native.py',read(pin,code/'price_native.py'))
    caps=rel['caps']
    require(caps['max_parallel_processes']==caps['threads_each']==2 and caps['rss_each']==1<<30
            and caps['output_each_bucket']==96<<20 and caps['output_aggregate']==3<<30
            and caps['disk_reserve']==8<<30,'C95_CAPS')
    pa.set_cpu_count(2); pa.set_io_thread_count(2)
    bmaps={b['bucket']:b for b in plan['cache_buckets']}
    releases={a['bucket']:a for a in rel['buckets']}
    require(len(rel['buckets'])==63 and set(releases)==set(range(1,64)),'EXACT63_BUCKETS')
    union,paths=set(),set()
    for k,a in releases.items():
        ids,parts=verify_bucket(bmaps[k],a)
        require(not union.intersection(ids) and not paths.intersection(p['path'] for p in parts),'SHARD_AXIS_OVERLAP')
        union.update(ids); paths.update(p['path'] for p in parts)
    routes=plan['sources']; sources=[r['source_id'] for r in routes]
    require(sources==rel['source_ids'] and len(sources)==188 and sum(len(r['components']) for r in routes)==209
            and rel['profile']==plan['profile']==bridge.PROFILE and len(union)==rel['native_targets']==2550
            and sum(a['expected_keys'] for a in releases.values())==rel['expected_keys']==532950
            and sum(a['cache_encoded_bytes'] for a in releases.values())==rel['cache_encoded_total']==3344681805,'EXACT_AGGREGATE')
    d=plan['date_axis']; cp=d['calendar_pin']
    rows=[(next(row[k] for k in ('session_date','date','session') if k in row),row['close'])
       for row in csv.DictReader(io.StringIO(gzip.decompress(read(cp)).decode('utf-8-sig')))]
    idx={k:i for i,(k,_) in enumerate(rows)}; start,end=idx[d['history_start']],idx[d['observation']]
    raw_clocks=[s for _,s in rows[start:end+2]]
    calendar=[dict(date=rows[i][0],close_at=cb.normalize(rows[i][1]),ready_at=cb.normalize(rows[i+1][1]))
        for i in range(start,end+1)]
    ready={c['date']:datetime.fromisoformat(c['ready_at']) for c in calendar}
    signal=datetime.fromisoformat(bridge.SCORE)
    require(len(calendar)==200 and calendar[-1]['ready_at']==bridge.READY,'C95_CALENDAR')
    return SimpleNamespace(rel=rel,bmaps=bmaps,releases=releases,oracle=oracle,cb=cb,ck=ck,
        bridge=bridge,frame=frame,b56=b56,calendar=calendar,raw_clocks=raw_clocks,ready=ready,signal=signal,
        routes=routes,sources=sources,plan=plan,caps=caps,c94=c94)

def run_native(c,api,native,rows,target,ids,batch):
    obs,op=c.bridge.cache_rows(rows,native,(target['start'],target['end']),api,origin=c.b56.REAL)
    prov=dict(origin=c.b56.REAL,snapshot='B54_REAL_C95_D74_FIXED_SNAPSHOT',calendar_id='B54_REAL_C95_XNAS',
              open_projection_sha=c.rel['parent_scope']['sha256'],base_supply_sha=batch['input_manifest']['sha256'])
    return c.bridge.calculate(api,native,c.calendar,obs,op,prov,ids,c.sources,origin=c.b56.REAL)

def public_check(c,api):
    proof=c.cb.preflight(c.b56.NativeAPI(c.b56.FIXTURE),c.calendar,c.raw_clocks)
    for bucket,native in ((1,641),(2,642)):
        b=dict(bucket=bucket,targets=[dict(native=native)],parts=[],expected_key_count=209,expected_key_sha256='test')
        a=dict(bucket=bucket,native_ids=[native],input_parts=[],expected_keys=209,expected_key_sha256='test',cache_encoded_bytes=0)
        require(verify_bucket(b,a)==([native],[]),'ART_BUCKET_POSITIVE')
        try: verify_bucket(b,dict(a,native_ids=[native+1]))
        except ValueError as e: require(str(e)=='EXACT_BUCKET_RELEASE','ART_REJECT_REASON')
        else: raise AssertionError('ART_WRONG_MEMBERSHIP_ACCEPTED')
    man=json.loads(read(c.c94['run1/window_manifest.json'],C94/'run1/window_manifest.json'))
    win=c.ck.verify(read(c.c94['run1/window.parquet'],C94/'run1/window.parquet'),man)
    b=c.bmaps[0]
    t=b['targets'][0]; native=t['native']
    rows=run_native(c,api,native,win[native],t,{native},b)
    baseline=json.loads(read(c.c94['run1/result.json'],C94/'run1/result.json'))
    pin=next(v for v in baseline['output_parts'] if v['native']==native)
    old=[json.loads(s) for s in gzip.decompress(read(pin)).splitlines()]
    # Changed wrapper origin pins affect input hash. All semantic fields agree.
    clean=lambda row:{k:v for k,v in row.items() if k!='input_hash'}
    require(list(map(clean,rows))==list(map(clean,old)) and len(rows)==209,'C94_OWN_CHECKPOINT_WITH_GENERIC_ADAPTER')
    proof.update(pid=os.getpid(),synthetic_positive_buckets=[1,2],wrong_axis_refused_buckets=[1,2],
                 c94_existing_checkpoint_keys=209,c94_existing_checkpoint_native=native,
                 c94_original_cache_reads=0,real_parent_cache_reads=0,release_sha256=RELEASE_SHA)
    out(HOME/'public_check.json',wire(proof))
    print('PUBLIC_PASS',proof,flush=True)

def compare_literals(c,native,rows,ref,counts,differences):
    refs={x['source_id']:x for x in ref['refs']}
    by={r['source_id']:r for r in rows if r['source_id'] in refs}
    maxdiff=0.
    for sid,x in refs.items():
        actual=by[sid]['raw']; e=x['expected']
        counts['numeric' if e is not None else 'nonfinite']+=1
        expected=None if e is None else float(Fraction(*e))
        if expected is not None and actual is not None:
            maxdiff=max(maxdiff,abs(actual-expected))
        ok=actual is None if e is None else actual is not None and (
            actual==expected if sid=='TALIB::CDLDOJI' else math.isclose(actual,expected,
                abs_tol=c.oracle.POLICY['absolute_tolerance'],rel_tol=c.oracle.POLICY['relative_tolerance']))
        if not ok:differences.append(dict(native=native,source=sid,expected=expected,actual=actual))
        if sid=='TALIB::SMA' and expected is not None:
            loc=['B54_REAL:P:'+':'.join(map(str,x['locator'][1:]))+':close' for x in ref['refs'][0]['cells']]
            require(loc==by[sid]['dependency_locators'],'SMA_EXACT_30_LEAVES')
    return maxdiff

def real_bucket(c,api,k,resume=False):
    started=time.monotonic()
    b,a=c.bmaps[k],c.releases[k]
    ids,parts=verify_bucket(b,a)
    caps=c.caps
    # Two workers can each fill at most one bucket cap after this admission.
    require(tree_size(ROOT)+2*caps['output_each_bucket']<=caps['output_aggregate']
            and shutil.disk_usage(HOME).free>=caps['disk_reserve']+2*caps['output_each_bucket'],'GLOBAL_OUTPUT_OR_RESERVE')
    root=ROOT/f'bucket_{k:02d}'
    run=root.with_name(root.name+'_checkpoint_recovery') if resume else root
    run.mkdir(exist_ok=False)
    written=0
    def save(name,data):
        nonlocal written
        require(written+len(data)<=caps['output_each_bucket'],'BUCKET_OUTPUT_CAP')
        pin=atomic(run/name,data); written+=len(data)
        return pin
    save('started.json',wire(dict(pid=os.getpid(),bucket=k,authority=RELEASE_SHA,resume=resume,code=sha((HOME/'run.py').read_bytes()))))
    print('BUCKET_STARTED',k,'pid',os.getpid(),flush=True)
    opened=set()
    encoded=0
    binding=dict(input_parts=parts,scope=c.rel['parent_scope'],bucket=k,day=c.bridge.DAY,
                 score=c.bridge.SCORE,calendar_sha256=c.plan['date_axis']['calendar_pin']['sha256'],
                 model_window_clock_sha256=sha(wire(c.calendar)),native_ids=ids,source_namespace='D74_BASE_NAMESPACE_1')
    with (run/'read_ledger.jsonl').open('xb') as ledger:
        def event(data):
            nonlocal written
            raw=wire(data)
            ledger.write(raw);ledger.flush();os.fsync(ledger.fileno());written+=len(raw)
        def read_once(pin):
            nonlocal encoded
            p=Path(pin['path'])
            require(not resume and pin in parts and p not in opened,'EXACT_CACHE_ONCE')
            pre=p.stat(); require(pre.st_size==pin['bytes'],'CACHE_SIZE')
            opened.add(p)
            event(dict(event='STARTED',path=str(p),bytes=pin['bytes'],sha256=pin['sha256']))
            data=p.read_bytes(); encoded+=len(data)
            post=p.stat()
            event(dict(event='RETURNED',path=str(p),bytes=len(data),sha256=sha(data)))
            require((pre.st_dev,pre.st_ino,pre.st_size,pre.st_mtime_ns)==
                    (post.st_dev,post.st_ino,post.st_size,post.st_mtime_ns),'CACHE_STAT_DRIFT')
            return data
        if resume:
            payload,win=c.ck.load(root,binding)
            raw=(root/'phase0_oracles.json').read_bytes()
            pin=json.loads((root/'phase0_pin.json').read_bytes())
            require((len(raw),sha(raw))==(pin['bytes'],pin['sha256']),'RESUME_PHASE0_PIN')
            pre=json.loads(raw)
        else:
            payload=c.bridge.load_bucket(b,read_once,c.frame.frame_digest)
            require(len(opened)==len(parts) and encoded==a['cache_encoded_bytes'] and rss()<=caps['rss_each'],'CACHE_TOTAL')
            for v in payload.values():
                require(len({r['date'] for r in v})==len(v) and all(
                    r['assumed_available_at']==c.ready[r['date'].isoformat()] and r['published_at'] is None
                    and r['available_at'] is None for r in v),'INPUT_MODELED_CLOCK_OR_AXIS')
            win=c.ck.save(run,payload,binding)
            written+=sum((run/x).stat().st_size for x in ('window.parquet','window_manifest.json'))
            pre=dict(policy=c.oracle.POLICY,window=win['parquet'],inputs=parts,
                refs=[dict(native=n,rows=len(payload[n]),refs=c.oracle.expectations(payload[n],c.calendar,c.signal,n in (ids[0],ids[-1])))
                    for n in ids])
            pin=save('phase0_oracles.json',wire(pre))
            save('phase0_pin.json',wire(pin))
    require([x['native'] for x in pre['refs']]==ids and pre['window']==win['parquet'],'ORACLE_SCOPE')
    print('WINDOW_ORACLES_COMMITTED',k,win['parquet']['bytes'],pin['sha256'],flush=True)
    keys=sha256();states=Counter(); counts=Counter();diff=[];maxgap=0.; products=[]
    expected=[(r['source_id'],part) for r in c.routes for part in r['components']]
    by_route={r['source_id']:r for r in c.routes}
    for t,ref in zip(b['targets'],pre['refs'],strict=True):
        native=t['native']; inputs=payload.pop(native)
        physical={tuple(r[x] for x in ('original_row_group','original_row_offset','source_row_id')) for r in inputs}
        rows=run_native(c,api,native,inputs,t,set(ids),b)
        require([(r['source_id'],r['component_id']) for r in rows]==expected,'NATIVE_EXACT_KEYS')
        for r in rows:
            where=[r['source_id'],r['period_id'],r['security_id'],r['component_id']]
            keys.update(wire(where)); states[r['status']]+=1
            contract=by_route[r['source_id']]
            require(r['origin']=='REAL' and r['security_id']==f'SHARADAR:{native}' and r['period_id']==c.bridge.DAY
                and r['score'] is None and r['signal_available_at']==c.bridge.SCORE and r['actual_available_at'] is None
                and r['actual_published_at'] is None and r['route_id']==contract['route_id']
                and r['project_version']==contract['project_version'] and r['source_version']==contract['source_version']
                and r['parameters']==contract['parameters'] and r['status'] in ('FINITE','SOURCE_NULL','HELD')
                and (r['raw'] is not None)==(r['status']=='FINITE'),'OUTPUT_CONTRACT')
            if r['latest_input_available_at'] is not None:
                require(datetime.fromisoformat(r['latest_input_available_at'])<=c.signal,'FUTURE_OUTPUT_CLOCK')
            for loc in r['dependency_locators']:
                y=loc.split(':')
                require(y[0]=='B54_REAL' and (y[1]=='ABSENT' or y[1]=='P' and tuple(map(int,y[2:5])) in physical),
                        'LEAF_OUTSIDE_ACCEPTED_WINDOW')
        maxgap=max(maxgap,compare_literals(c,native,rows,ref,counts,diff))
        data=gzip.compress(b''.join(map(wire,rows)),compresslevel=4,mtime=0)
        products.append(dict(native=native,keys=len(rows),**save(f'{native}.jsonl.gz',data)))
        require(rss()<=caps['rss_each'],'WORKER_RSS_CAP')
    require(keys.hexdigest()==a['expected_key_sha256'] and sum(states.values())==a['expected_keys'],'BUCKET_KEY_SHA')
    result=dict(status='COMPLETE_MATCH' if not diff else 'COMPLETE_LITERAL_DIFFERENCES',bucket=k,pid=os.getpid(),
        keys=sum(states.values()),key_sha256=keys.hexdigest(),states=states,literals=counts,differences=diff,max_abs_diff=maxgap,
        native_count=len(ids),cache_count=len(opened),cache_bytes=encoded,window=win['parquet'],phase0=pin,
        output_parts=products,rss=rss(),seconds=time.monotonic()-started,original_source_reads=0,effect_calls=0)
    save('result.json',wire(result))
    pins={p.name:dict(bytes=p.stat().st_size,sha256=sha(p.read_bytes())) for p in sorted(run.iterdir()) if p.is_file()}
    pin=save('delivery_manifest.json',wire(dict(status=result['status'],files=pins)))
    print('BUCKET_TERMINAL',k,result['status'],result['keys'],dict(states),len(diff),'manifest',pin['sha256'],flush=True)
    return result

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--public-check',action='store_true')
    p.add_argument('--lane',type=int,choices=(0,1))
    p.add_argument('--checkpoint-only',type=int,choices=range(1,64))
    a=p.parse_args()
    require(sum(x is not None and x is not False for x in (a.public_check,a.lane,a.checkpoint_only))==1,'MODE')
    c=initialize()
    api=c.b56.NativeAPI(c.b56.REAL)
    if a.public_check:
        public_check(c,api)
        return 0
    freeze=json.loads((HOME/'pre_run_freeze.json').read_bytes())
    require(all(read(pin,HOME/name) for name,pin in freeze['files'].items()),'EXECUTION_FREEZE')
    ROOT.mkdir(exist_ok=True)
    print('C95_WORKER_STARTED',os.getpid(),a.lane,flush=True)
    if a.checkpoint_only is not None:
        return int(bool(real_bucket(c,api,a.checkpoint_only,resume=True)['differences']))
    lane=a.lane
    summary=[]
    for k in range(1,64):
        if k%2!=lane:
            continue
        try:
            r=real_bucket(c,api,k)
            summary.append({x:r[x] for x in ('bucket','status','keys','cache_bytes','rss','seconds')})
        except Exception as e:
            traceback.print_exc()
            summary.append(dict(bucket=k,status='FAILED_RETAINED_NO_CACHE_REOPEN',error=repr(e)))
            print('BUCKET_FAILED',k,repr(e),flush=True)
            if str(e) in ('GLOBAL_OUTPUT_OR_RESERVE','WORKER_RSS_CAP'):
                break
    out(HOME/f'lane_{lane}_result.json',wire(dict(pid=os.getpid(),lane=lane,buckets=summary)))
    print('C95_WORKER_TERMINAL',os.getpid(),len(summary),Counter(r['status'] for r in summary),flush=True)
    return 0 if summary and all(x['status']=='COMPLETE_MATCH' for x in summary) else 2
if __name__=='__main__':
    raise SystemExit(main())
