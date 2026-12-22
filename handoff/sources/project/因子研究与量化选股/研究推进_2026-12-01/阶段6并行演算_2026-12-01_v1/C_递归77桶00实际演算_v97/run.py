"""C97 real pilot, one prepared read, immutable checkpoint, original seed kernels."""
import argparse,csv,gzip,io,json,math,os,resource,shutil,sys,time
from collections import Counter
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import pyarrow as pa
import oracle

H=Path(__file__).resolve().parent; N=H.parent; CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
AUTH_SHA='a550b1c97b4a044e0086d91942d8e7b8d0787922f76c3cf55ff386871091a239'
C94=N/'C_PRICE188桶00恢复演算_v94'
C92=N/'C_PRICE188正式首批准备_v92'
C96=N/'C_技术77递归完整池准备_v96'

def require(ok,reason):
    if not ok:raise ValueError(reason)
def sha(b):return sha256(b).hexdigest()
def wire(v):return json.dumps(v,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'
def read(f,p=None):
    f=Path(f);b=f.read_bytes()
    if p:require((len(b),sha(b))==(p['bytes'],p['sha256']),'PIN:'+str(f))
    return b
def module(name,path,pin):
    raw=read(path,pin); spec=spec_from_file_location(name,path); mod=module_from_spec(spec)
    sys.modules[name]=mod;exec(compile(raw,str(path),'exec'),vars(mod));return mod
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
def disk(root):return sum(p.stat().st_size for p in root.iterdir() if p.is_file())
def save(path,b):
    with path.open('xb') as f:f.write(b);f.flush();os.fsync(f.fileno())
    return dict(path=str(path),bytes=len(b),sha256=sha(b))

def setup():
    b=read(CTL/'C97递归77桶00实际计算放行_v1.json')
    require(sha(b)==AUTH_SHA,'RELEASE_SHA')
    a=json.loads(b)
    require(a['status']=='C97_REGISTERED_FIXED_SEED77_BUCKET00_REAL_CALC_RELEASED' and a['bucket']==0
        and a['allow_conditional_seed_fallback'] is False and a['all_other_buckets_released'] is False
        and a['labels_ic_effect_authorized'] is False and a['original_source_reads']==0,'RELEASE_SCOPE')
    s=json.loads(read(a['scope_plan']['path'],a['scope_plan']))
    m=json.loads(read(a['code_manifest']['path'],a['code_manifest']))['members']
    fixed=module('_c97_fixed',C96/'fixed_bridge.py',m['fixed_bridge.py'])
    m92=read(C92/'delivery_manifest.json')
    require(sha(m92)=='cb1e6771aeec974eb2a946002140c96d366c61e6e7301d1d817ab631dcb503a6','C92_PIN')
    m92=json.loads(m92)['members']
    bridge=module('_c97_base',C92/'bridge.py',m92['bridge.py'])
    prior=json.loads(read(C92/'execution_contract.json',m92['execution_contract.json']))
    fp=Path(prior['frame_digest_source'])
    f=read(fp)
    require(sha(f)==prior['frame_digest_code_sha256'],'FRAME_DIGEST_PIN')
    frame=module('_c97_frame',fp,dict(bytes=len(f),sha256=sha(f)))
    m94=read(C94/'delivery_manifest.json')
    require(sha(m94)=='3a1e5499021f39e337fe3e281b6b932af28235205174115f48c160f25f055c40','C94_PIN')
    m94=json.loads(m94)['files']
    cal=module('_c97_calendar',C94/'calendar_boundary.py',m94['calendar_boundary.py'])
    ck=module('_c97_checkpoint',C94/'checkpoint.py',m94['checkpoint.py'])
    bb=N/'B_PRICE265真实拼接修复_v56'
    mb=read(bb/'delivery_manifest.json')
    require(sha(mb)=='731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d','B56_PIN')
    bp=next(x for x in json.loads(mb)['files'] if x['relative_path']=='price_native.py')
    b56=module('_c97_b56',bb/'price_native.py',bp)
    bucket=s['buckets'][0]; ids=[x['native'] for x in bucket['targets']]; parts=[x['pin'] for x in bucket['parts']]
    source_ids=[x['source_id'] for x in s['sources']]; comps=sum(len(x['components']) for x in s['sources'])
    require(a['targets']==ids and len(ids)==40 and set(a['source_ids'])==set(source_ids) and len(a['source_ids'])==len(source_ids)==77
            and a['components']==comps==107 and bucket['expected_keys']==a['expected_keys']==4280
            and a['input_parts']==parts and len(parts)==12 and sum(x['bytes'] for x in parts)==54817381
            and fixed.PROFILE==a['profile'],'EXACT_C97_BUCKET_AXIS')
    cap=a['caps']
    require(cap==dict(rss=2<<30,threads=2,output=128<<20,disk_reserve=8<<30)
            and shutil.disk_usage(H).free>=cap['disk_reserve']+cap['output'],'C97_CAPS')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    cp=s['date_axis']['calendar_pin']
    dates=[(next(row[k] for k in ('session_date','date','session') if k in row),row['close'])
       for row in csv.DictReader(io.StringIO(gzip.decompress(read(cp['path'],cp)).decode('utf-8-sig')))]
    ix={d:i for i,(d,_) in enumerate(dates)}; endpoint=s['date_axis']['observation']
    end,start=ix[endpoint],ix['1997-12-31']; raw=[value for _,value in dates[start:end+2]]
    normalized=[cal.normalize(v) for v in raw]
    sessions=[dict(date=dates[i][0],close_at=normalized[i-start],ready_at=normalized[i-start+1])
              for i in range(start,end+1)]
    windows={'1997-12-31':sessions,'2018-01-02':sessions[ix['2018-01-02']-start:]}
    require(len(raw)==5790 and len(windows['2018-01-02'])==756 and sessions[-1]['ready_at']==s['date_axis']['quote_ready'],
            'C97_CALENDAR_SEED_ENDPOINT')
    return SimpleNamespace(a=a,s=s,fixed=fixed,bridge=bridge,frame=frame,cal=cal,ck=ck,b56=b56,bucket=bucket,
           ids=ids,parts=parts,idsources=source_ids,cap=cap,windows=windows,raw=raw,normalized=normalized)

def public(c):
    api=c.b56.NativeAPI(c.b56.FIXTURE)
    checks=[api.engine.finite.CLOCK(v)==datetime.fromisoformat(raw) for v,raw in zip(c.normalized,c.raw,strict=True)]
    require(len(checks)==5790 and all(checks),'PUBLIC_TIME_EQUIVALENCE')
    proof=c.cal.preflight(api,c.windows['2018-01-02'][-200:],c.raw[-201:])
    require(list(api.engine.seeds)==c.idsources and all(
        api.engine.seeds[r['source_id']]==r['prefix_seed_date'] for r in c.s['sources']),'ACTUAL_SEED_ENGINE_MAP')
    proof.update(public_calendar_exact_instants=len(checks),real_cache_reads=0,
                 pid=os.getpid(),source_count=77,run_sha=sha(read(__file__)))
    print('C97_PUBLIC',proof,flush=True)
    save(H/'public_check.json',wire(proof))

def real(c,resume=False):
    start=time.monotonic()
    proof=json.loads(read(H/'public_check.json'))
    freeze=json.loads(read(H/'pre_run_freeze.json'))
    require(proof['run_sha']==sha(read(__file__)) and proof['public_calendar_exact_instants']==5790,'PUBLIC_PRECHECK_PIN')
    for k,pin in freeze['files'].items():read(H/k,pin)
    root=H/('checkpoint_recovery' if resume else 'run1')
    root.mkdir(exist_ok=False)
    def put(name,b):
        require(disk(root)+len(b)<=c.cap['output'],'C97_OUTPUT_CAP')
        return save(root/name,b)
    put('started.json',wire(dict(pid=os.getpid(),resume=resume,release=AUTH_SHA,code=proof['run_sha'])))
    print('C97_STARTED',os.getpid(),flush=True)
    s=c.s['date_axis']; signal=datetime.fromisoformat(s['signal_at'])
    ready={x['date']:datetime.fromisoformat(x['ready_at']) for x in c.windows['1997-12-31']}
    binding=dict(authority=AUTH_SHA,cache_inputs=c.parts,native_ids=c.ids,calendar=s['calendar_pin'],
        day=s['observation'],score=s['signal_at'],session_clock_hash=sha(wire(c.windows['1997-12-31'])),
        profile=c.a['profile'])
    opened=set(); encoded=0
    if resume:
        payload,win=c.ck.load(H/'run1',binding)
        status=dict(mode='OWN_WINDOW_ONLY',body_opens=0,bytes=0)
    else:
        with (root/'read_ledger.jsonl').open('xb') as ledger:
            def event(x):
                ledger.write(wire(x));ledger.flush();os.fsync(ledger.fileno())
            def read_once(pin):
                nonlocal encoded
                path=Path(pin['path'])
                require(pin in c.parts and path not in opened,'CACHE_EXACT_ONCE')
                before=path.stat()
                require(before.st_size==pin['bytes'],'CACHE_STAT_SIZE')
                opened.add(path)
                event(dict(event='STARTED',**pin))
                b=read(path)
                encoded+=len(b);after=path.stat()
                event(dict(event='RETURNED',path=str(path),bytes=len(b),sha256=sha(b)))
                require((before.st_dev,before.st_ino,before.st_mtime_ns,before.st_size)==
                        (after.st_dev,after.st_ino,after.st_mtime_ns,after.st_size),'CACHE_STAT_DRIFT')
                return b
            payload=c.bridge.load_bucket(c.bucket,read_once,c.frame.frame_digest)
        require(len(opened)==12 and encoded==54817381 and rss()<=c.cap['rss'],'CACHE_COMPLETE_AND_RSS')
        for ids in payload.values():
            require(len({r['date'] for r in ids})==len(ids) and all(
              r['assumed_available_at']==ready[r['date'].isoformat()] and r['published_at'] is None
              and r['available_at'] is None for r in ids),'REAL_CLOCK_OR_KEY_SCOPE')
        win=c.ck.save(root,payload,binding)
        status=dict(mode='PREPARED_WINDOW_ONE_PASS',body_opens=12,bytes=encoded)
    put('cache_receipt.json',wire(status))
    print('C97_WINDOW_COMMITTED',win['parquet'],flush=True)
    if resume and (H/'run1/phase0_oracles.json').is_file():
        original=(H/'run1/phase0_oracles.json').read_bytes()
        oracle_set=json.loads(original)
        require(oracle_set['window']==win['parquet'],'C97_RESUME_ORACLE_CHECKPOINT')
    else:
        oracle_set=dict(policy=oracle.POLICY,window=win['parquet'],refs=[
          dict(native=n,**oracle.reference(payload[n],c.windows['2018-01-02'],signal)) for n in c.ids])
    require([x['native'] for x in oracle_set['refs']]==c.ids,'C97_ORACLE_ALL40')
    phase=put('phase0_oracles.json',wire(oracle_set))
    print('C97_ORACLE_FROZEN',phase['sha256'],flush=True)
    api=c.b56.NativeAPI(c.b56.REAL); diff=[]; comparisons=Counter(); states=Counter(); key=sha256()
    outputs=[]; reason=Counter(); leaf_count=0; maxdiff=0
    meta={r['source_id']:r for r in c.s['sources']}
    expect=[(r['source_id'],component) for r in c.s['sources'] for component in r['components']]
    for native,t,ref in zip(c.ids,c.bucket['targets'],oracle_set['refs'],strict=True):
        rows=payload.pop(native); obs,op=c.bridge.cache_rows(rows,native,(t['start'],t['end']),api,origin=c.b56.REAL)
        sid=f'SHARADAR:{native}'
        q=dict(period_id=s['observation'],observation_endpoint=s['observation'],signal_at=s['signal_at'],output_ids=[sid])
        prov=dict(origin=c.b56.REAL,snapshot='B54_REAL_C97_D74_FIXED_SNAPSHOT',calendar_id='B54_REAL_C97_XNAS',
                  open_projection_sha=c.a['scope_plan']['sha256'],base_supply_sha=c.bucket['input_manifest']['sha256'])
        out=c.fixed.calculate(api,native,c.windows,obs,op,prov,q,c.idsources)
        require([(r['source_id'],r['component_id']) for r in out]==expect,'C97_NATIVE_EXACT_KEYS')
        # The frozen engine emits field-major ordered full-prefix dependencies.
        # Verify against the actual physical rows and explicit absent slots.
        expected_loc={}
        for seed,calendar in c.windows.items():
            for f in {field for m in meta.values() if m['prefix_seed_date']==seed for field in m['actual_dependency_fields']}:
                ls=[]
                for bar in calendar:
                    from datetime import date
                    d=bar['date']; obsrow=obs.get(date.fromisoformat(d))
                    ls.append('B54_REAL:ABSENT:'+str(native)+':'+d+':'+f if obsrow is None else
                              'B54_REAL:P:'+':'.join(obsrow['locator'].split(':')[-3:])+':'+f)
                expected_loc[seed,f]=ls
        for r in out:
            m=meta[r['source_id']]; component=r['component_id']; seed=m['prefix_seed_date']
            require(r['seed_identity']['seed_date']==seed and r['prefix_bars']==m['prefix_sessions']
                    and r['minimum_prefix_bars']==m['min_bars'] and r['route_id']==m['route_id']
                    and r['source_version']==m['source_version'] and r['project_version']==m['project_version']
                    and r['parameters']==m['parameters'] and r['origin']=='REAL' and r['security_id']==sid
                    and r['history_profile']==c.a['profile'] and r['actual_published_at'] is None
                    and r['actual_available_at'] is None and r['signal_available_at']==s['signal_at']
                    and r['period_id']==s['observation'] and r['score'] is None and
                    r['status'] in ('FINITE','SOURCE_NULL','HELD') and
                    r['scalar_kind']==m['scalar_kinds'][component] and (r['raw'] is not None)==(r['status']=='FINITE'),
                    'C97_EXACT_OUTPUT_CONTRACT')
            if r['latest_input_available_at'] is not None:
                require(datetime.fromisoformat(r['latest_input_available_at'])<=signal,'C97_FUTURE_OUTPUT_CLOCK')
            ls=[x for field in m['actual_dependency_fields'] for x in expected_loc[seed,field]]
            require(r['dependency_locators']==ls,'C97_ORDERED_FULL_PREFIX_LOCATORS')
            leaf_count+=len(ls);states[r['status']]+=1
            reason.update(r['reason_codes'])
            key.update(wire([r['source_id'],r['period_id'],sid,component]))
            if r['source_id'] in ref['expected']:
                expected=oracle.as_float(ref['expected'][r['source_id']]);actual=r['raw']
                comparisons['numeric' if expected is not None else 'nonfinite']+=1
                ok=r['status']==ref['state']
                if expected is not None and actual is not None:
                    maxdiff=max(maxdiff,abs(actual-expected))
                    ok=ok and math.isclose(actual,expected,abs_tol=oracle.POLICY['atol'],rel_tol=oracle.POLICY['rtol'])
                else:ok=ok and actual is None and expected is None
                if not ok:diff.append(dict(native=native,source=r['source_id'],actual=actual,expected=expected,
                                           actual_state=r['status'],expected_state=ref['state']))
        canonical=b''.join(map(wire,out)); gz=gzip.compress(canonical,compresslevel=4,mtime=0)
        require(gzip.decompress(gz)==canonical,'C97_GZIP_CANONICAL')
        pin=put(f'{native}.jsonl.gz',gz)
        outputs.append(dict(native=native,keys=len(out),canonical_bytes=len(canonical),canonical_sha256=sha(canonical),**pin))
        print('C97_NATIVE_COMMITTED',native,dict(Counter(r['status'] for r in out)),
              'STC',next(r['status'] for r in out if r['source_id']=='TALIB::STC'),flush=True)
        require(rss()<=c.cap['rss'],'C97_RSS_CAP')
    require(sum(states.values())==4280 and key.hexdigest()==c.bucket['key_sha256'],'C97_FINAL_KEYS')
    result=dict(pid=os.getpid(),keys=4280,key_sha256=key.hexdigest(),native_count=40,components=107,source_count=77,
        states=states,reason_codes=reason,planned_scope=s['observation'],ordered_exact_leaf_count=leaf_count,
        comparisons=comparisons,differences=diff,max_abs_diff=maxdiff,peak_rss_bytes=rss(),time_seconds=time.monotonic()-start,
        parent_cache=status,original_source_reads=0,effect_calls=0,window=win['parquet'],phase0=phase,outputs=outputs)
    put('result.json',wire(result))
    print('C97_TERMINAL',dict(keys=4280,states=states,comparisons=comparisons,differences=diff,
          peak_rss_bytes=rss(),time_seconds=result['time_seconds']),flush=True)
    return 2 if diff else 0

if __name__=='__main__':
    p=argparse.ArgumentParser()
    mutex=p.add_mutually_exclusive_group()
    mutex.add_argument('--public-check',action='store_true')
    mutex.add_argument('--resume-window',action='store_true')
    a=p.parse_args();c=setup()
    if a.public_check:public(c)
    else:raise SystemExit(real(c,a.resume_window))
