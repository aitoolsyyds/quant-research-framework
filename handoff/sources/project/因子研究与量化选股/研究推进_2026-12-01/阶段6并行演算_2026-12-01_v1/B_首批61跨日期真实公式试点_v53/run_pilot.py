"""Exactly one B53 computation from the accepted B52 input. No evaluation workflow."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import gzip
import json
import math
import os
import resource
import shutil
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
B52=N/'B_正式供给采用与参考准备_v52'
B51=N/'B_首批61真实行情输入物化_v51'
RELEASE=CTL/'B53首批61真实计算试点放行_v1.json'
RELEASE_SHA='97f06af11bb24fe62dbbc4a114415b0d9b936842afc64341e47a09629985330f'
B52_RECEIPT=CTL/'B52真实供给准备中控限定验收_v1.json'
B52_RECEIPT_SHA='8a9e5d60a2f7803ccd9d60949c888edd574351fd42840aeff81cc2ebe8a9c8a7'
B52_SHA='ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc'
B51_SHA='4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b'
CAPS=dict(control=64*2**20,reference=8*2**20,cache=32*2**20,output=64*2**20,rss=2*2**30,disk=8*2**30)
RUN_ID='6b9fcf3a7a1c49dd83be12172ccff099'
PID=os.getpid()
mode=sys.argv[1] if len(sys.argv)==2 else ''
if mode not in {'preflight','calculate'}:
    raise SystemExit('explicit preflight or calculate required')
allowed={}
read_events=[]
counts=Counter()
stage=None
calculation_calls=0

def check(ok,why):
    if not ok:
        raise ValueError(why)

def sha(b):return sha256(b).hexdigest()

def canonical(o):
    return json.dumps(o,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()

def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)

def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    path=Path(os.fsdecode(args[0])).absolute()
    if not path.is_relative_to(BOARD):
        return
    write=bool(args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR))
    if write:
        check(path.is_relative_to(H),'B53_WRITE_OUTSIDE_SCOPE')
        return
    if path.is_relative_to(H):
        return
    category,opened=allowed.get(path,('',0))
    runtime=N.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
    if not category and path.is_relative_to(runtime) and path.suffix in {'.py','.pyc','.so'}:
        category='control'
    check(category in {'control','reference','cache'},'B53_UNALLOWLISTED_READ:'+str(path))
    if category!='control':
        check(mode=='calculate' and not opened,'B53_WRONG_MODE_OR_REOPEN_'+category)
    size=path.stat().st_size
    check(counts[category]+size<=CAPS[category],'B53_PRE_READ_LIMIT_'+category)
    counts[category]+=size
    allowed[path]=(category,opened+1)
    read_events.append(dict(path=str(path),category=category,bytes=size,open_number=opened+1))

sys.addaudithook(audit)

def allow(path,kind='control'):
    path=Path(path)
    if path in allowed:
        check(allowed[path][0]==kind,'B53_MIXED_READ_ACCOUNT')
    else:
        allowed[path]=(kind,0)
    return path

def read(path,pin,kind='control'):
    path=allow(path,kind)
    b=path.read_bytes()
    digest=sha(b)
    if type(pin)is str:
        check(digest==pin,'B53_SHA_DRIFT:'+str(path))
    else:
        check((len(b),digest)==(pin['bytes'],pin['sha256']),'B53_SIZE_OR_SHA_DRIFT:'+str(path))
    return b

def manifest(path,digest):
    return {r['relative_path']:r for r in json.loads(read(path,digest))['files']}

def total_bytes():
    return sum(p.stat().st_size for p in H.rglob('*') if p.is_file())

def persist(path,o):
    b=(json.dumps(o,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode()
    check(total_bytes()+len(b)<=CAPS['output'],'B53_FULL_OUTPUT_CAP')
    with path.open('xb') as f:
        f.write(b);f.flush();os.fsync(f.fileno())

def module(name,path,raw):
    m=ModuleType(name);m.__file__=str(path);sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m

def preflight():
    base=shutil.disk_usage(H).free
    check(base>CAPS['disk']+CAPS['output'],'B53_DISK_RESERVE')
    release=json.loads(read(RELEASE,RELEASE_SHA))
    use=json.loads(read(B52_RECEIPT,B52_RECEIPT_SHA))
    check(release['status']=='B53_REAL_COMPUTATION_PILOT_RELEASED_NOT_YET_ACCEPTED' and
          release['code_manifest']==use['manifest']==B52_SHA and release['input_B51_manifest']==B51_SHA and
          release['scope']['expected_keys']==use['prepared_scope_keys']==987,'B53_RELEASE_TARGET')
    check(release['budgets']==dict(RSS=CAPS['rss'],threads=2,cache_encoded_plus_decoded=CAPS['cache'],
          public_reference_bytes_cap=CAPS['reference'],control_bytes=CAPS['control'],newoutput_bytes=CAPS['output'],diskreserve=CAPS['disk']),'B53_RELEASE_BUDGETS')
    m52=manifest(B52/'delivery_manifest.json',B52_SHA)
    m51=manifest(B51/'delivery_manifest.json',B51_SHA)
    g=lambda file:json.loads(read(B52/file,m52[file]))
    supply_spec=g('prepared_binding.json');scope=g('expected_real_scope.json');bindings=g('bindings.json')
    expected={tuple(r) for r in scope['keys']}
    check(supply_spec['expected_run_id']==RUN_ID and supply_spec['calculated_factor_rows']==0 and supply_spec['manifest']['origin']=='REAL'
          and len(scope['keys'])==len(expected)==987 and len(scope['schedules'])==4 and len({k[1] for k in expected})==15
          and len({k[0] for k in expected})==61 and sha(canonical(scope))==supply_spec['manifest']['scope_sha256'],'B53_EXACT_PREPARED_SCOPE')
    cache=supply_spec['input_value_store']
    expected_cache=m51['prepared_input_v1/observed_prices.parquet']
    check(cache['path']==str(B51/'prepared_input_v1/observed_prices.parquet') and
          (cache['bytes'],cache['sha256'])==(expected_cache['bytes'],expected_cache['sha256']) and
          Path(cache['path']).stat().st_size==cache['bytes'],'B53_CACHE_BINDING')
    ledger=json.loads(read(B51/'prepared_input_v1/source_ranges_ledger.json',m51['prepared_input_v1/source_ranges_ledger.json']))
    completion=json.loads(read(B51/'prepared_input_v1/completion.json',m51['prepared_input_v1/completion.json']))
    check(completion['run_id']==ledger['run_id']==RUN_ID and ledger['complete'] is True and
          sha(canonical(ledger))==completion['ledger_sha256']==supply_spec['manifest']['read_ledger_sha256'],'B53_CLOSED_PROJECTION_BINDING')
    ref={}
    for x in supply_spec['reference_bytes_source_pins']:
        name=Path(x['path']).name
        rel='public_reference_buffers/'+name
        check(name not in ref and all(m52[rel][field]==x[field] for field in ('bytes','sha256')) and
              (B52/rel).stat().st_size==x['bytes'],'B53_LOCAL_REFERENCE_COPY_BINDING')
        ref[name]=m52[rel]
    check(len(ref)==3 and sum(z['bytes'] for z in ref.values())<=CAPS['reference'],'B53_EXACT_THREE_REFS')
    for pin in bindings.values():
        allow(pin['path'])
    pp=bindings['b49_public_pins.json']
    for pin in json.loads(read(pp['path'],pp)).values():
        allow(pin['path'])
    mod=module('kernel_binding',B52/'kernel_binding.py',read(B52/'kernel_binding.py',m52['kernel_binding.py']))
    supplier=module('_b53_b52_supply',B52/'supply.py',read(B52/'supply.py',m52['supply.py']))
    meta=dict(status='B53_META_PREFLIGHT_PASS',pid=PID,selected_keys=987,release_sha256=RELEASE_SHA,
              B52_code_manifest=B52_SHA,B51_input_manifest=B51_SHA,cache_expected=cache,scopes=scope['schedules'],
              local_reference_paths=[str(B52/'public_reference_buffers'/name) for name in ref],
              body_bytes_read=dict(cache=counts['cache'],reference=counts['reference']),
              initial_disk_free=base,resource_caps=CAPS)
    return meta,supplier,cache,ref,ledger,completion,supply_spec,scope,expected


def key(row):
    return (row['source_id'],row['native_security_id'],row['period_id'],row['component_id'])


def validate_results(rows,expected,scope,supplier,supplied):
    check(len(rows)==len(expected)==987 and {key(r) for r in rows}==expected,'B53_EXACT_UNIQUE_RESULT_KEYS')
    manifest_hash=sha(canonical(supplied))
    summary=Counter()
    per_period={}
    for row in rows:
        native=row['native_security_id']
        raw=row['raw_value']
        state=row['state']
        q=scope['schedules'][row['period_id']]
        check(row['security_id']=='SHARADAR:'+str(native) and row['origin']==row['factor_input_origin']==supplier.REAL and
              row['typed_supply_manifest_hash']==manifest_hash and row['assumed_model_id']==supplier.MODE,'B53_TYPED_OUTPUT_ORIGIN_OR_LINEAGE')
        check(state in {'FINITE','SOURCE_NULL','HELD'} and row['raw_kind']=='float64' and
              ((type(raw)is float and math.isfinite(raw)) if state=='FINITE' else raw is None),'B53_NUMERIC_OR_STATE')
        check(row.get('actual_published_at') is None and row.get('actual_available_at') is None and row.get('score') is None,
              'B53_UNPROVED_ACTUAL_CLOCK_OR_SCORE')
        cue=datetime.fromisoformat(row['signal_available_at'])
        at=row['latest_input_available_at']
        check(cue==datetime.fromisoformat(q['score_at']) and row['observation_endpoint']==q['observation_endpoint'] and
              (state!='FINITE' or at is not None) and (at is None or datetime.fromisoformat(at)<=cue),'B53_OUTPUT_TIME')
        check(type(row['unit_basis'])is str and bool(row['unit_basis']) and 'dependency_locators' in row,'B53_OUTPUT_PROVENANCE')
        summary[state]+=1
        per_period.setdefault(row['period_id'],Counter())[state]+=1
    return summary,per_period


class CappedFile:
    def __init__(self,stream,limit):
        self.stream=stream
        self.limit=limit
    def write(self,data):
        check(self.stream.tell()+len(data)<=self.limit,'B53_COMPRESSED_PART_BUDGET')
        return self.stream.write(data)
    def flush(self):
        return self.stream.flush()


def checkpoint_partition(work,period,rows,resume):
    part_name=period+'.jsonl.gz'
    target=work/part_name
    partial=work/(part_name+'.partial')
    check(not target.exists() and not partial.exists(),'B53_OUTPUT_NAMES_OCCUPIED')
    room=CAPS['output']-total_bytes()-2**20
    check(room>0,'B53_RESERVE_METADATA_HEADROOM')
    payload=sha256()
    plain_bytes=0
    with partial.open('xb',buffering=0) as f:
        with gzip.GzipFile(filename='',fileobj=CappedFile(f,room),mode='wb',mtime=0,compresslevel=6) as z:
            for row in rows:
                line=canonical(row)+b'\n'
                plain_bytes+=len(line);payload.update(line);z.write(line)
        f.flush();os.fsync(f.fileno())
    check(rss()<=CAPS['rss'] and shutil.disk_usage(H).free>=CAPS['disk'],'B53_PART_RSS_OR_DISK')
    reread=sha256();actual=[]
    with gzip.open(partial,'rb') as g:
        for line in g:
            reread.update(line)
            actual.append(key(json.loads(line)))
    expected=[key(r) for r in rows]
    check(actual==expected and reread.hexdigest()==payload.hexdigest(),'B53_PART_READBACK')
    compressed=sha256()
    with partial.open('rb') as f:
        for b in iter(lambda:f.read(2**20),b''):
            compressed.update(b)
    part=dict(batch=period,path=part_name,compressed_bytes=partial.stat().st_size,compressed_sha256=compressed.hexdigest(),
              plain_bytes=plain_bytes,plain_sha256=payload.hexdigest(),row_count=len(rows),
              complete_keys_sha256=sha(canonical(expected)),resume_identity=resume,
              statuses=dict(Counter(r['state'] for r in rows)),readback='COMPLETE_MATCH')
    os.rename(partial,target)
    persist(work/(period+'.commit.json'),part)
    print(json.dumps(dict(stage='PERIOD_PART_COMMITTED',pid=PID,period=period,rows=len(rows),compressed_bytes=part['compressed_bytes'])),flush=True)
    return part

def calculate(contents,start):
    global stage,calculation_calls
    meta,supplier,cache,ref,ledger,completion,expected_supply,scope,expected=contents
    check(not any(x.name.startswith('attempt_') or x.name=='computed_pilot_v1' for x in H.iterdir()),'B53_NO_BLIND_RERUN')
    identity=dict(release_sha256=RELEASE_SHA,B52_manifest=B52_SHA,B51_manifest=B51_SHA,
        cache_run_id=RUN_ID,scope_sha256=expected_supply['manifest']['scope_sha256'],
        prepared_fingerprint=expected_supply['prepared_fingerprint'],
        executable_sha256=sha(Path(__file__).read_bytes()))
    resume=sha(canonical(identity))
    stage=H/('attempt_'+resume[:16]);stage.mkdir()
    persist(stage/'started.json',dict(pid=PID,operation='ONE_B53_CALCULATE',resume_identity=resume,identity=identity))
    print(json.dumps(dict(stage='B53_STARTED',pid=PID,resume_identity=resume)),flush=True)
    p=supplier.Pilot(supplier.REAL)
    check(p.scope_keys()==scope and p.requests==expected,'B53_LIVE_CALCULATOR_SCOPE')
    refs={name:read(B52/'public_reference_buffers'/name,pin,'reference') for name,pin in ref.items()}
    raw=read(cache['path'],cache,'cache')
    table=pq.read_table(pa.BufferReader(raw),use_threads=False)
    cache_sum=len(raw)+table.nbytes
    check(cache_sum<=CAPS['cache'] and len(table)==46114,'B53_CACHE_ENCODED_PLUS_DECODED')
    ready=p.prepare(table,ledger,refs,completion=completion,expected_run_id=RUN_ID)
    found=ready.describe()
    check(found==expected_supply['manifest'] and ready.fingerprint()==expected_supply['prepared_fingerprint'],'B53_REAL_PREPARE_MANIFEST_OR_FINGERPRINT_DRIFT')
    del table,raw,refs
    check(rss()<=CAPS['rss'],'B53_PRE_CALCULATE_RSS')
    persist(stage/'prepared_exact_match.json',dict(manifest=found,prepared_fingerprint=expected_supply['prepared_fingerprint'],
             cache_encoded_plus_arrow_nbytes=cache_sum,resume_identity=resume,scope=scope['schedules'],actual_factor_rows=0))
    print(json.dumps(dict(stage='B52_PREPARE_EXACT_MATCH',pid=PID,cache_encoded_plus_arrow_nbytes=cache_sum,read_bytes=counts)),flush=True)
    calculation_calls+=1
    rows=ready.calculate(found)
    check(rss()<=CAPS['rss'],'B53_CALCULATE_RSS')
    summary,period_counts=validate_results(rows,expected,scope,supplier,found)
    persist(stage/'formula_returned.json',dict(pid=PID,formula_calls=calculation_calls,keys=len(rows),counts=summary,
        status='ALL_KEYS_RETURNED_IN_MEMORY',resume_identity=resume))
    print(json.dumps(dict(stage='FORMULAS_RETURNED',pid=PID,keys=len(rows),states=summary,peak_rss_bytes=rss())),flush=True)
    parts=[checkpoint_partition(stage,period,[r for r in rows if r['period_id']==period],resume)
           for period in sorted(period_counts)]
    check(sum(p['row_count'] for p in parts)==987 and total_bytes()<=CAPS['output'],'B53_COMMIT_SCOPE')
    result=dict(status='B53_REAL_FORMULA_PILOT_COMPUTED_AWAIT_INDEPENDENT_NUMERIC_QA',
       origin='REAL',pid=PID,formula_calls=1,expected_keys=987,actual_keys=987,overall=summary,by_period=period_counts,
       parts=parts,resume_identity=resume,price_cache_input=cache,scope_sha256=found['scope_sha256'],
       supplied_manifest_sha256=sha(canonical(found)),calculation_scope='MONTH56_REFERENCE5_A60_FOUR_ANCHORS_ONLY',
       previous_stage_checks='B52 prepared manifest and fingerprint exactly matched',reads=read_events,
       read_bytes=dict(counts),cache_encoded_plus_arrow_nbytes=cache_sum,peak_rss_bytes=rss(),
       elapsed_s=time.monotonic()-start,compute_threads=pa.cpu_count(),io_threads=pa.io_thread_count(),
       raw_price_bucket_opens=0,prior_factor_body_opens=0,labels=0,IC=0,effects=0,backtests=0,
       resume_scope='Exact part receipts allow validated output-file verification without formula replay. Calculation failure or missing part needs separate scope decision; no automatic restart.',
       actual_exit_if_normal=0)
    persist(stage/'result_manifest.json',result)
    final=H/'computed_pilot_v1'
    check(not final.exists(),'B53_COMMITTED_ROOT_ALREADY_EXISTS')
    os.rename(stage,final)
    return result


if __name__=='__main__':
    t=time.monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    try:
        context=preflight()
        if mode=='preflight':
            persist(H/'preflight.json',context[0])
            print(json.dumps(dict(stage='B53_META_PREFLIGHT_PASS',pid=PID,body_opens=0,free=context[0]['initial_disk_free'])),flush=True)
        else:
            result=calculate(context,t)
            print(json.dumps(dict(stage='B53_COMPUTED',pid=PID,actual_keys=result['actual_keys'],states=result['overall'],
                              peak_rss=result['peak_rss_bytes'],elapsed=result['elapsed_s'])),flush=True)
    except BaseException:
        folder=stage if stage and stage.is_dir() else H
        where=folder/(mode+'_failure.json')
        if not where.exists():
            persist(where,dict(pid=PID,stage=mode,traceback=traceback.format_exc(),read_bytes=dict(counts),
                reads=read_events,actual_factor_calls=calculation_calls,peak_rss=rss(),automatic_replay=False))
        raise
