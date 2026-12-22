"""B52 prepares only the accepted typed payload and pinned references, without factors."""
from pathlib import Path
from hashlib import sha256
import json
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
B50=N/'B_首批61真实供给绑定候选_v50'
B51=N/'B_首批61真实行情输入物化_v51'
CONTROL_CAP=64*2**20
REFERENCE_CAP=8*2**20
CACHE_CAP=32*2**20
OUTPUT_CAP=16*2**20
RSS_CAP=2**30
DISK_RESERVE=8*2**30
PID=os.getpid()
RUN_ID='6b9fcf3a7a1c49dd83be12172ccff099'
B50_SHA='5ae5c6f5a69976c30840fc5428f5180b6c0ab080d3d39621f9f195a6cc80930f'
B51_SHA='4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b'
A63_SHA='be6c39466e6b30a6796139085baaadd3195e7ffcc1792b805134ab4375beca4f'
ADOPT_A63_SHA='e50f043288900cbeca1dbd71f51db9b08bae467567335a706486452b47f3837b'
ADOPT_B51_SHA='4e2619fbdff3530c1dd09c60fed6dbaf78b3e23abf3d9c73df6cc88e967c5df4'
read_events=[]
op_budget={}
data_bytes={'reference':0,'cache':0,'control':0}
entry_mode=sys.argv[1] if len(sys.argv)==2 else ''
if entry_mode not in {'preflight','prepare'}:
    raise SystemExit('explicit preflight or prepare required')

def verify(ok,message):
    if not ok:
        raise ValueError(message)

def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)

def sha(b):return sha256(b).hexdigest()

def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    path=Path(os.fsdecode(args[0])).absolute()
    if not path.is_relative_to(BOARD):
        return
    if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC):
        verify(path.is_relative_to(H),'B52_WRITE_OUTSIDE_OUTPUT')
        return
    if path.is_relative_to(H):
        return
    spec=op_budget.get(path)
    verify(spec is not None,'B52_UNBOUND_READ:'+str(path))
    category=spec['category']
    length=path.stat().st_size
    if category in {'reference','cache'}:
        verify(entry_mode=='prepare' and spec['opens']==0,'B52_BODY_REREAD_OR_WRONG_MODE')
    cap={'reference':REFERENCE_CAP,'cache':CACHE_CAP,'control':CONTROL_CAP}[category]
    verify(data_bytes[category]+length<=cap,'B52_'+category.upper()+'_PRE_READ_CAP')
    data_bytes[category]+=length
    spec['opens']+=1
    read_events.append(dict(path=str(path),bytes=length,category=category,open_number=spec['opens']))

sys.addaudithook(audit)

def output(path,body):
    current=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    verify(current+len(body)<=OUTPUT_CAP,'B52_FULL_OUTPUT_CAP')
    with path.open('xb') as f:
        f.write(body)
        f.flush();os.fsync(f.fileno())

def save(path,o):
    output(path,(json.dumps(o,ensure_ascii=False,indent=2)+'\n').encode())

def allow(p,category='control'):
    p=Path(p)
    if p not in op_budget:
        op_budget[p]=dict(category=category,opens=0)
    else:
        verify(op_budget[p]['category']==category,'MIXED_READ_CLASS')
    return p

def read(p,expected,category='control'):
    p=allow(p,category)
    b=p.read_bytes()
    check=sha(b)
    if type(expected)is str:
        verify(check==expected,'PIN_SHA:'+str(p))
    else:
        verify((len(b),check)==(expected['bytes'],expected['sha256']),'PIN_SIZE_SHA:'+str(p))
    return b

def manifest(p,digest):
    obj=json.loads(read(p,digest))
    return {r['relative_path']:r for r in obj['files']}

def base_control():
    free=shutil.disk_usage(H).free
    verify(free>DISK_RESERVE+OUTPUT_CAP,'B52_DISK_RESERVE')
    a63p=CTL/'A63共享投影与完成状态独立中控验收_v1.json'
    b51p=CTL/'B51真实输入投影缓存独立中控验收_v1.json'
    a63=json.loads(read(a63p,ADOPT_A63_SHA))
    b51=json.loads(read(b51p,ADOPT_B51_SHA))
    verify(a63['A63_manifest']==A63_SHA and a63['native_exit']==0 and a63['checks']==38,'A63_ACCEPTANCE_BINDING')
    verify(b51['status']=='ACCEPTED_A60_SELECTED_REAL_INPUT_CACHE_NOT_FACTOR_VALUES'
           and b51['delivery_sha']==B51_SHA and b51['selected_cache_rows']==46114 and b51['actual_factor_rows']==0,'B51_ACCEPTANCE_BINDING')
    m50=manifest(B50/'delivery_manifest.json',B50_SHA)
    m51=manifest(B51/'delivery_manifest.json',B51_SHA)
    keys=json.loads(read(B50/'pilot_scope.json',m50['pilot_scope.json']))
    verify(len(keys['keys'])==len({tuple(k) for k in keys['keys']})==987 and keys['actual_real_keys']==0,'B50_EXPECTED_SCOPE_KEYS')
    original=json.loads(read(B50/'bindings.json',m50['bindings.json']))
    plan_pin=original['a60_first61_exact_price_readset.json']
    plan=json.loads(read(plan_pin['path'],plan_pin))
    references=plan['public_reference_inputs']
    verify(len(references)==3 and len({p['path'] for p in references})==3,'EXACT_THREE_A60_REFERENCES')
    for item in references:
        s=Path(item['path']).stat()
        verify((s.st_size,s.st_mtime_ns)==(item['bytes'],item['current_mtime_ns']),'REFERENCE_STAT_DRIFT:'+item['path'])
    completed=json.loads(read(B51/'prepared_input_v1/completion.json',m51['prepared_input_v1/completion.json']))
    inp=json.loads(read(B51/'prepared_input_v1/input_manifest.json',m51['prepared_input_v1/input_manifest.json']))
    started=json.loads(read(B51/'prepared_input_v1/started.json',m51['prepared_input_v1/started.json']))
    verify(started['run_id']==completed['run_id']==inp['expected_run_id_at_creation']==RUN_ID
           and completed['state']=='EXHAUSTED_SUCCESS' and completed['producer_manifest_sha256']==A63_SHA
           and completed['readset_sha256']==plan_pin['sha256'],'B51_EXACT_CAPTURED_RUN_ID')
    cache_pin=m51['prepared_input_v1/observed_prices.parquet']
    cache_path=B51/'prepared_input_v1/observed_prices.parquet'
    verify(cache_path.stat().st_size==cache_pin['bytes']==inp['parquet']['bytes'] and cache_pin['sha256']==inp['parquet']['sha256'],'B51_CACHE_STAT_PIN')
    verify(sum(x['bytes'] for x in references)<=REFERENCE_CAP and cache_pin['bytes']+inp['selected_arrow_nbytes']<=CACHE_CAP,'REFERENCE_OR_CACHE_BUDGET')
    meta=dict(free_disk_bytes=free,scope_count=987,scoring_anchors=keys['anchors'],reference_exact_set=references,
              price_cache=dict(path=str(cache_path),bytes=cache_pin['bytes'],sha256=cache_pin['sha256']),
              accepted_B51_manifest_sha256=B51_SHA,accepted_A63_manifest_sha256=A63_SHA,
              real_computation_rows=0,input_runs_expected=RUN_ID,
              body_bytes_in_preflight=dict(reference=data_bytes['reference'],cache=data_bytes['cache']),
              cache_combined_encoded_and_arrow_nbytes=cache_pin['bytes']+inp['selected_arrow_nbytes'],
              declared_reading_caps=dict(control=CONTROL_CAP,public_reference=REFERENCE_CAP,cache_decode=CACHE_CAP))
    return meta,m50,m51,keys,original,references,completed,inp,cache_path,cache_pin


def exact_bootstrap(m50,original):
    for name in ['supply.py','kernel_binding.py']:
        dest=H/name
        spec=m50[name]
        if dest.exists():
            body=dest.read_bytes()
            verify((len(body),sha(body))==(spec['bytes'],spec['sha256']),'B50_CODE_COPY_DRIFT')
        else:
            output(dest,read(B50/name,spec))
    adoption=dict(status='EXPLICIT_EXISTING_A63_B51_ACCEPTED_INPUT_DEPENDENCY_ADOPTION',
                  producer_manifest_sha256=A63_SHA,
                  projection_code_sha256=original['a63_projection.py']['sha256'],
                  original_A61_manifest_sha256=original['a61_manifest']['sha256'],
                  A63_controller_acceptance_sha256=ADOPT_A63_SHA,
                  B51_controller_acceptance_sha256=ADOPT_B51_SHA,
                  B51_manifest_sha256=B51_SHA,expected_run_id=RUN_ID,
                  allowed_context='REAL_PREPARE_ONLY_UNDER_B52_CONTROLLER_SCOPE',
                  factor_calculation_adoption=False)
    ap=H/'real_projection_adoption.json'
    if not ap.exists():
        save(ap,adoption)
    else:
        verify(json.loads(ap.read_bytes())==adoption,'EXACT_EXISTING_ADOPTION')
    ab=ap.read_bytes()
    original=dict(original,active_real_projection_adoption=dict(path=str(ap),bytes=len(ab),sha256=sha(ab)))
    bp=H/'bindings.json'
    if not bp.exists():
        save(bp,original)
    else:
        verify(json.loads(bp.read_bytes())==original,'EXACT_B52_BINDING')
    for row in original.values():
        allow(row['path'])
    base_original=original['b49_public_pins.json']
    for row in json.loads(read(base_original['path'],base_original)).values():
        allow(row['path'])
    return adoption


def prepare(contents):
    meta,m50,m51,keys,original,refs,completed,inp,cache_path,cache_pin=contents
    verify(not (H/'attempt_started.json').exists(),'NO_REPEAT_BODY_READ_SAME_VERSION')
    exact_bootstrap(m50,original)
    from supply import Pilot,REAL
    pilot=Pilot(REAL)
    verify(len(pilot.requests)==987 and pilot.requests=={tuple(x) for x in keys['keys']},'B50_REAL_EXACT_SUPPLY_SCOPE')
    ledger=json.loads(read(B51/'prepared_input_v1/source_ranges_ledger.json',m51['prepared_input_v1/source_ranges_ledger.json']))
    verify(ledger.get('complete') is True and ledger.get('run_id')==RUN_ID,'B51_SOURCE_RECEIPT')
    save(H/'attempt_started.json',dict(pid=PID,run_id=RUN_ID,preflight='PASS',origin='REAL',operation='PREPARE_NO_CALCULATE'))
    print(json.dumps(dict(stage='REAL_PREPARE_STARTED',pid=PID,cache_run_id=RUN_ID)),flush=True)
    references={}
    refq=H/'public_reference_buffers'
    refq.mkdir(exist_ok=False)
    for pin in refs:
        p=Path(pin['path'])
        body=read(p,pin,'reference')
        references[p.name]=body
        output(refq/p.name,body)
    # One filesystem open and one Arrow decode over the exact accepted B51 bytes.
    narrow=read(cache_path,cache_pin,'cache')
    table=pq.read_table(pa.BufferReader(narrow),use_threads=False)
    verify(table.num_rows==46114 and table.nbytes==inp['selected_arrow_nbytes'] and len(narrow)+table.nbytes<=CACHE_CAP,'B51_EXACT_CACHE_DECODE')
    verify(rss()<=RSS_CAP,'B52_RSS_BEFORE_PREPARE')
    supplied=pilot.prepare(table,ledger,references,completion=completed,expected_run_id=RUN_ID)
    declared=supplied.describe()
    verify(declared['origin']=='REAL' and declared['typed_projection_sha256']==completed['projection_sha256']
           and declared['read_ledger_sha256']==completed['ledger_sha256'] and declared['projection_rows']==46114,'REAL_PREPARED_MANIFEST_MATCHES_B51')
    sessions,ref,groups=supplied._parts
    stats=dict(calendar_sessions=len(sessions),ff3_boolean_rows=len(ref['ff3']['rows']),
               monthly_RF_rows=len(ref['rf']['rows']),native_groups=len(groups))
    verify(len(groups)==15 and sum(len(x) for x in groups.values())==46114,'REAL_PREPARED_GROUPS')
    verify(rss()<=RSS_CAP and shutil.disk_usage(H).free>DISK_RESERVE,'B52_FINAL_RSS_DISK')
    save(H/'prepared_binding.json',dict(status='REAL_SUPPLY_PREPARED_INPUT_ONLY',manifest=declared,
         calculated_factor_rows=0,expected_run_id=RUN_ID,expected_keys=987,
         input_value_store=meta['price_cache'],reference_bytes_source_pins=refs,physical_shape=stats,
         prepared_fingerprint=supplied.fingerprint(),
         reuse='Reference archives are cached byte-identically here. Price projection remains B51; no copy. New process can recreate the same prepare manifest from these exact bytes.'))
    save(H/'expected_real_scope.json',pilot.scope_keys())
    print(json.dumps(dict(stage='REAL_PREPARE_COMPLETE',pid=PID,expected_keys=987,shape=stats,read_bytes=data_bytes,peak_rss_bytes=rss())),flush=True)


if __name__=='__main__':
    start=time.monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    try:
        contents=base_control()
        if entry_mode=='preflight':
            save(H/'preflight.json',contents[0])
            print(json.dumps(dict(stage='PREFLIGHT_ONLY_PASS',pid=PID,body_bytes=dict(reference=0,cache=0),
                               free_disk_bytes=contents[0]['free_disk_bytes'])),flush=True)
        else:
            prepare(contents)
            save(H/'run_receipt.json',dict(pid=PID,status='REAL_SUPPLY_PREPARED_NO_CALCULATE',exit_if_normal=0,
                operation='Pilot.prepare, Supply.describe and fingerprint only',read_bytes=data_bytes,reads=read_events,
                peak_rss_bytes=rss(),threads_compute=pa.cpu_count(),threads_io=pa.io_thread_count(),
                elapsed_s=time.monotonic()-start,actual_factor_rows=0,raw_source_reads=0,label_reads=0,effect_runs=0))
    except BaseException:
        fail=H/(entry_mode+'_failure.json')
        if not fail.exists():
            save(fail,dict(pid=PID,mode=entry_mode,error=traceback.format_exc(),read_bytes=data_bytes,reads=read_events,
                           rss=rss(),retry_automatically=False))
        raise
