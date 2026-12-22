from collections import Counter
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import csv,gzip,io,json,math,os,resource,shutil,sys,time
from fractions import Fraction
import pyarrow as pa
import calendar_boundary
import checkpoint

HOME=Path(__file__).resolve().parent
N=HOME.parent
C92=N/'C_PRICE188正式首批准备_v92'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
SHA_RELEASE='ad3fe88949496ba48351f15582eb6d35bc53ada7d5de3ee00712cf1351dc13fd'
B56='731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d'
MODE=sys.argv[1:]
require_mode=MODE in (['--public-check'],[],['--checkpoint-only'])
RUN=HOME/('checkpoint_resume1' if MODE==['--checkpoint-only'] else 'run1')
C93=N/'C_PRICE188桶00实际演算_v93'
def sha(b): return sha256(b).hexdigest()
def wire(o):
    return json.dumps(o,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'
def require(ok,reason):
    if not ok: raise ValueError(reason)
def read(path,pin):
    path=Path(path)
    raw=path.read_bytes()
    require((len(raw),sha(raw))==(pin['bytes'],pin['sha256']),'PIN:'+str(path))
    return raw
def module(name,path,raw):
    spec=spec_from_file_location(name,path)
    obj=module_from_spec(spec)
    sys.modules[name]=obj
    exec(compile(raw,str(path),'exec'),vars(obj))
    return obj
def rss(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

def main():
    require(require_mode,'EXPLICIT_RUN_MODE')
    st=time.monotonic()
    auth=(CTL/'C93技术188桶00实际演算放行_v1.json').read_bytes()
    require(sha(auth)==SHA_RELEASE,'RELEASE_DIGEST')
    release=json.loads(auth)
    require(release['status']=='C93_EXACT_FIRST_BUCKET_PRICE188_REAL_VALUES_RELEASED' and release['bucket']==0
            and release['original_source_reads']==0 and release['all_other_buckets_released'] is False
            and release['labels_ic_effect_authorized'] is False,'RELEASE_SCOPE')
    cap=release['caps']
    require(shutil.disk_usage(HOME).free>=cap['disk_reserve']+cap['output'],'DISK_RESERVE')
    plan=json.loads(read(release['scope_plan']['path'],release['scope_plan']))
    m=json.loads(read(release['code_manifest']['path'],release['code_manifest']))['members']
    bridge=module('_c93_c92',C92/'bridge.py',read(C92/'bridge.py',m['bridge.py']))
    contract=json.loads(read(C92/'execution_contract.json',m['execution_contract.json']))
    dp=Path(contract['frame_digest_source']); db=dp.read_bytes()
    require(sha(db)==contract['frame_digest_code_sha256'],'FRAME_DIGEST_PIN')
    frame=module('_c93_frame',dp,db)
    batch=next(x for x in plan['cache_buckets'] if x['bucket']==0)
    targets=batch['targets']; routes=plan['sources']
    ids=[t['native'] for t in targets]; sources=[r['source_id'] for r in routes]
    parts=[r['pin'] for r in batch['parts']]
    require(ids==release['native_ids'] and sources==release['source_ids'] and parts==release['input_parts']
            and len(ids)==40 and len(sources)==188 and len(parts)==12
            and all(t['coverage']=='FRAME_CANDIDATE' for t in targets)
            and sum(p['bytes'] for p in parts)==release['cache_encoded_bytes']==54817381
            and batch['expected_key_count']==release['expected_keys']==8360
            and plan['profile']==release['profile']==bridge.PROFILE,'EXACT_BUCKET_SCOPE')
    dp=plan['date_axis']['calendar_pin']
    raw=read(dp['path'],dp)
    sessions=[(next(row[k] for k in ('session_date','date','session') if k in row),row['close'])
       for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig')))]
    ix={v[0]:i for i,v in enumerate(sessions)}
    end=ix[bridge.DAY]
    start=ix[plan['date_axis']['history_start']]
    raw_clocks=[v for _,v in sessions[start:end+2]]
    sessions=[(d,calendar_boundary.normalize(clock)) if start<=i<=end+1 else (d,clock)
              for i,(d,clock) in enumerate(sessions)]
    calendar=[dict(date=d,close_at=c,ready_at=sessions[i+1][1])
              for i,(d,c) in enumerate(sessions) if ix[plan['date_axis']['history_start']]<=i<=end]
    require(len(calendar)==200 and datetime.fromisoformat(calendar[-1]['ready_at'])==datetime.fromisoformat(bridge.READY),'EXACT_CALENDAR')
    ready={date['date']:datetime.fromisoformat(date['ready_at']) for date in calendar}
    pa.set_cpu_count(cap['threads'])
    pa.set_io_thread_count(cap['threads'])
    d=N/'B_PRICE265真实拼接修复_v56'
    man=(d/'delivery_manifest.json').read_bytes()
    require(sha(man)==B56,'B56_MANIFEST')
    src=next(x for x in json.loads(man)['files'] if x['relative_path']=='price_native.py')
    b56=module('_c94_b56',d/'price_native.py',read(d/'price_native.py',src))
    if MODE==['--public-check']:
        proof=calendar_boundary.preflight(b56.NativeAPI(b56.FIXTURE),calendar,raw_clocks)
        proof.update(pid=os.getpid(),run_code_sha256=sha(Path(__file__).read_bytes()),release_sha256=SHA_RELEASE)
        with (HOME/'public_check.json').open('xb') as f: f.write(wire(proof))
        print('C94_PUBLIC_PREPARE_PASS',proof,flush=True)
        return 0
    proof=json.loads((HOME/'public_check.json').read_bytes())
    require(proof['run_code_sha256']==sha(Path(__file__).read_bytes()) and proof['equivalent_instants']==201,
            'PUBLIC_CLOCK_PRECHECK_BOUND_TO_RUN_CODE')
    RUN.mkdir(exist_ok=False)
    def persist(name,data):
        payload=wire(data)
        size=sum(x.stat().st_size for x in RUN.iterdir())
        require(size+len(payload)<=cap['output'],'OUTPUT_CAP')
        with (RUN/name).open('xb') as f:
            f.write(payload);f.flush();os.fsync(f.fileno())
        return dict(bytes=len(payload),sha256=sha(payload),path=str(RUN/name))
    persist('started.json',dict(pid=os.getpid(),authority=SHA_RELEASE,code=sha(Path(__file__).read_bytes()),caps=cap))
    print('STARTED C93 REAL',os.getpid(),flush=True)
    ledger={}
    def read_once(pin):
        path=Path(pin['path'])
        require(pin in release['input_parts'] and path not in ledger,'EXACT_ONCE_CACHE_PIN')
        before=path.stat()
        require(before.st_size==pin['bytes'],'CACHE_STAT_SIZE')
        ledger[path]=dict(status='STARTED',**pin)
        print('CACHE_OPEN',path.name,flush=True)
        raw=read(path,pin)
        after=path.stat()
        require((before.st_ino,before.st_dev,before.st_mtime_ns,before.st_size)
             ==(after.st_ino,after.st_dev,after.st_mtime_ns,after.st_size),'CACHE_STAT_DRIFT')
        ledger[path].update(status='RETURNED',actual_bytes=len(raw),body_opens=1)
        return raw
    signal=datetime.fromisoformat(bridge.SCORE)
    original_ref=(C93/'run1/phase0_oracles.json').read_bytes()
    require(sha(original_ref)=='9f0b06b6ad982a569351f84c238d7b1c299ccd249be5b05ad6e226d6acc03c21','C93_INDEPENDENT_ANSWERS_FROZEN')
    refdata=json.loads(original_ref)
    all_ref=refdata['refs']
    require(refdata['inputs']==parts and [ref['native'] for ref in all_ref]==ids,'FROZEN_ORACLE_SCOPE')
    oracle_pin=dict(path=str(C93/'run1/phase0_oracles.json'),bytes=len(original_ref),sha256=sha(original_ref))
    binding=dict(input_parts=parts,scope=release['scope_plan'],day=bridge.DAY,score=bridge.SCORE,
                 calendar_sha256=dp['sha256'],model_window_clock_sha256=sha(wire(calendar)),native_ids=ids,
                 original_phase0=oracle_pin,source_namespace='D74_BASE_NAMESPACE_1')
    if MODE==['--checkpoint-only']:
        payload,window_info=checkpoint.load(HOME/'run1',binding)
    else:
        try:
            payload=bridge.load_bucket(batch,read_once,frame.frame_digest)
        finally:
            persist('read_ledger.json',list(ledger.values()))
        require(sum(x['actual_bytes'] for x in ledger.values())==54817381 and rss()<cap['rss'],'CACHE_CAP')
        for native,rows in payload.items():
            require(len({r['date'] for r in rows})==len(rows) and all(
                    r['assumed_available_at'] is not None and r['assumed_available_at']==ready[r['date'].isoformat()]
                    and r['published_at'] is None and r['available_at'] is None for r in rows),
                    'ORIGINAL_MODELED_CLOCK_OR_DUPLICATE_ROWS')
        window_info=checkpoint.save(RUN,payload,binding)
    io_pin=persist('read_ledger_receipt.json',dict(cache_opens=len(ledger),cache_bytes=sum(x['actual_bytes'] for x in ledger.values()),
                  read_ledger=str(HOME/'run1/read_ledger.json'),window_sha256=window_info['parquet']['sha256']))
    print('WINDOW_COMMITTED',window_info['parquet'],'C93_ORACLE',oracle_pin['sha256'],flush=True)
    api=b56.NativeAPI(b56.REAL)
    states=Counter(); differences=[]; key_hash=sha256(); samples=Counter(); maxdiff=0.; outputs=[]
    for target,reference in zip(targets,all_ref,strict=True):
        native=target['native']; require(native==reference['native'],'ORACLE_AXIS')
        obs,op=bridge.cache_rows(payload.pop(native),native,(target['start'],target['end']),api,origin=b56.REAL)
        provenance=dict(origin=b56.REAL,snapshot='B54_REAL_C93_D74_FIXED_SNAPSHOT',calendar_id='B54_REAL_C93_XNAS',
                        open_projection_sha=release['scope_plan']['sha256'],base_supply_sha=batch['input_manifest']['sha256'])
        rows=bridge.calculate(api,native,calendar,obs,op,provenance,set(ids),sources,origin=b56.REAL)
        expect=[(r['source_id'],c) for r in routes for c in r['components']]
        require([(r['source_id'],r['component_id']) for r in rows]==expect,'NATIVE_ORDER_AND_EXACT_KEYS')
        for r in rows:
            key=[r['source_id'],r['period_id'],r['security_id'],r['component_id']]
            key_hash.update(wire(key)); states[r['status']]+=1
            require(r['period_id']==bridge.DAY and r['signal_available_at']==bridge.SCORE
                    and r['actual_published_at'] is None and r['actual_available_at'] is None
                    and r['score'] is None and r['status'] in ('FINITE','SOURCE_NULL','HELD')
                    and (r['raw'] is not None)==(r['status']=='FINITE'),'OUTPUT_METADATA')
            if r['latest_input_available_at'] is not None:
                require(datetime.fromisoformat(r['latest_input_available_at'])<=signal,'OUTPUT_DEPENDENCY_FUTURE')
        by={r['source_id']:r for r in rows if r['source_id'] in {x['source_id'] for x in reference['refs']}}
        for x in reference['refs']:
            candidate=by[x['source_id']]
            actual=candidate['raw']; e=x['expected']
            samples['nonfinite' if e is None else 'numeric']+=1
            expected=None if e is None else float(Fraction(*e))
            if e is not None and actual is not None:
                maxdiff=max(maxdiff,abs(actual-expected))
            ok=actual is None if e is None else actual is not None and (
                actual==expected if x['source_id']=='TALIB::CDLDOJI'
                else math.isclose(actual,expected,abs_tol=refdata['policy']['absolute_tolerance'],
                                  rel_tol=refdata['policy']['relative_tolerance']))
            if not ok: differences.append(dict(native=native,source=x['source_id'],expected=expected,actual=actual))
        data=gzip.compress(b''.join(map(wire,rows)),compresslevel=4,mtime=0)
        path=RUN/f'{native}.jsonl.gz'
        require(sum(x.stat().st_size for x in RUN.iterdir())+len(data)<=cap['output'] and rss()<cap['rss'],'OUTPUT_OR_RSS_CAP')
        temp=path.with_suffix('.pending')
        with temp.open('xb') as f:
            f.write(data);f.flush();os.fsync(f.fileno())
        temp.rename(path)
        outputs.append(dict(native=native,path=str(path),bytes=len(data),sha256=sha(data),keys=len(rows)))
        print('COMMITTED',native,len(rows),state_summary(rows),flush=True)
    require(sum(states.values())==8360 and key_hash.hexdigest()==batch['expected_key_sha256'],'BUCKET_KEY_DIGEST')
    result=dict(pid=os.getpid(),bucket=0,source_count=188,components=209,native_count=40,keys=8360,
        key_sha256=key_hash.hexdigest(),states=states,oracle_cases=samples,oracle_max_absolute_diff=maxdiff,
        differences=differences,phase0=oracle_pin,read_ledger=io_pin,actual_encoded_cache_bytes=sum(x['actual_bytes'] for x in ledger.values()),
        cache_open_count=len(ledger),window=window_info['parquet'],original_source_reads=0,output_parts=outputs,rss=rss(),
        elapsed_seconds=time.monotonic()-st,effect_or_label_calls=0)
    persist('result.json',result)
    print('C93_TERMINAL',json.dumps({k:result[k] for k in ['keys','states','oracle_cases','differences','rss','elapsed_seconds']}),flush=True)
    return 2 if differences else 0
def state_summary(rows):
    return dict(Counter(r['status'] for r in rows))
if __name__=='__main__':
    raise SystemExit(main())
