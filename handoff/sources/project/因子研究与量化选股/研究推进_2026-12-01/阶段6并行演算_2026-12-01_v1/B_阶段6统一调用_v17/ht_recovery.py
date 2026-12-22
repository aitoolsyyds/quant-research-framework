"""Exact HT-only recovery lane. No body before new controller adoption; B15 immutable."""
from pathlib import Path
from datetime import datetime
import json,hashlib,sys,os,time,resource
for _key in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[_key]='2'
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';H=Path(__file__).resolve().parent;B=N/'B_阶段6统一调用_v15'
sys.path.insert(0,str(B))
from api import Registry,checked
from new8_guards import require
from new8_components import ht_components,load
from worker_binding import current_worker
from new8_real_input import Input
# Exact local import, cannot resolve to a shared same-name module.
grid=load('_B17_exact_typed_grid',H/'ht_grid_contract.py')
AUTHORITY=P/'因子研究与量化选股/中控/新中控接手_2026-12-01/HT日期类型修复真实恢复中控采用_v1.json'
GROUP='HT_MAMA_SHARED_FULL_STATE_V19'
SCOPE={'version':'REAL_HT_TYPED_GRID_RECOVERY_V17','origin':'REAL','period_id':'202012','signal_at':'2021-01-04T21:00:00+00:00'}

def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def exact_calls(r):
 calls=[]
 for sid,rec in r.data['records'].items():
  for rt in rec['routes']:
   if rt['kind']=='new8_shared'and rt['group']==GROUP:calls.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')))
 return calls

def preflight(calls,scope,execution):
 if scope!=SCOPE:raise ValueError('EXACT_HT_RECOVERY_SCOPE')
 if not execution or set(execution)!={'artifact_root','authorization','resume'}or execution['resume']is not False:raise ValueError('NO_AUTOMATIC_HT_RECOVERY_REPLAY')
 a_pin=execution['authorization']
 if set(a_pin)!={'path','bytes','sha256'}or Path(a_pin['path']).resolve()!=AUTHORITY:raise ValueError('EXACT_NEW_HT_CONTROLLER_AUTHORITY')
 a=json.loads(checked(a_pin).read_text())
 if a['status']!='CONTROLLER_ADOPT_HT_TYPED_GRID_RECOVERY_V17'or a['source_original_reads']!=0 or a['effects_allowed']is not False:raise ValueError('EXACT_HT_ADOPTION_NO_EFFECTS')
 if a['scope']!=SCOPE or a['CODE_READY']!=pin(H/'CODE_READY.json'):raise ValueError('EXACT_HT_CODE_AND_SCOPE_PIN')
 ready=json.loads((H/'CODE_READY.json').read_text());m=json.loads(checked(ready['code_manifest']).read_text())
 for x in m['files']:checked(x)
 contract=json.loads((H/'corrected_grid_contract.json').read_text())
 if a['input']!=contract['source_pin']:raise ValueError('EXACT_SINGLE_HT_INPUT')
 for k,limit in [('total_payload_read_bytes',286372),('RSS_bytes',1073741824),('output_bytes',16777216),('threads',2)]:
  if type(a['budgets'][k])is not int or not 0<a['budgets'][k]<=limit:raise ValueError('EXACT_HT_RESOURCE_CAP')
 if a['budgets']['threads']!=2:raise ValueError('TWO_THREADS_DECLARED_PROFILE')
 roots=[Path(x)for x in a['allowed_output_roots']];out=Path(execution['artifact_root']).resolve()
 if any(not x.is_absolute()or x.resolve()!=x or not x.is_relative_to(P)for x in roots)or not any(out.is_relative_to(x)for x in roots):raise ValueError('EXACT_HT_APPROVED_OUTPUT_ROOT')
 if out.exists()and any(out.iterdir()):raise ValueError('PRESERVE_EXISTING_HT_RUN')
 r=Registry();identity=json.loads((B/'registry_identity.json').read_text());checked(identity)
 expected=exact_calls(r)
 if len(calls)!=8 or sorted(calls,key=lambda x:x['route_id'])!=sorted(expected,key=lambda x:x['route_id']):raise ValueError('EXACT_EIGHT_HT_REGISTERED_ROUTES')
 gates=require(GROUP,[c['source_id']for c in calls]);return a,r,out,contract,gates

def compute_prepared(source,calls,r,contract,score):
 """No reader: preserve all bars; shared accepted mathematical kernel only after typed gates."""
 worker=current_worker('_B17_exact_real_row_worker');gate=load('_B17_original_prefix_gate',N/'A_复合时序与Hilbert组件_v5/input_checks.py');c=json.loads((B/'new8_contracts'/f'{GROUP}.json').read_text());routes=[]
 for call in calls:
  rt=r.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']});routes.append(dict(rt,_sid=call['source_id'],_source_version=call['source_version'],_input_manifest_sha256=hashlib.sha256((H/'corrected_grid_contract.json').read_bytes()).hexdigest()))
 expected={(rt['_sid'],rt['route_id'],'SHARADAR:'+str(pid),'202012',label)for rt in routes for pid in contract['native_ids']for label in next(x for x in c['records']if x['source_id']==rt['_sid'])['scope_profile']['outputs']};rows=[];proofs=[];cache={}
 if len(source)!=contract['total_grid_rows']or set(x['native_security_id']for x in source)!=set(contract['native_ids']):raise ValueError('EXACT_ALL_NATIVE_GRID')
 for pid in contract['native_ids']:
  seq=sorted([x for x in source if x['native_security_id']==pid],key=lambda x:grid.observation_date(x['session_date']));grid.validate_grid(seq,contract)
  for rt in routes:
   entry=next(x for x in c['records']if x['source_id']==rt['_sid']);seed=rt['registered_seed_start'];window=grid.select_registered_prefix(seq,seed,contract);state=gate.status(dict(container_bars=entry['scope_profile']['source_lookback']+1,kind='STRICT_PREFIX_STATE'),window,score);parts=[]
   if state=='VALID':
    if any(x['published_at']is not None or x['available_at']is not None for x in window):raise ValueError('ACTUAL_PUBLICATION_CLOCK_NOT_ASSERTED')
    key=(pid,seed)
    if key not in cache:cache[key]=ht_components([x['close']for x in window],[x['_sid']for x in routes if x['registered_seed_start']==seed])
    parts=cache[key][rt['_sid']]['components']
   at=max((x['assumed_available_at']for x in window if x['assumed_available_at']is not None),default=None);labels=entry['scope_profile']['outputs']
   for j,label in enumerate(labels):
    part=parts[j]if parts else dict(raw=None,status=state);value=part['raw'];status=part['status'];unit='USD_PER_FIXED_SNAPSHOT_SPLIT_SHARE'if rt['_sid']=='TALIB::MAMA'else'degrees'if rt['_sid']=='TALIB::HT_DCPHASE'else'dimensionless';cfg=dict(version=rt['engineering_version'],period='202012',score_at=score.isoformat(),availability_basis='APPROVED_ASSUMED_NATIVE_AND_SOURCE_MODEL_NOT_ACTUAL_PUBLICATION',availability_model_id='EXACT_A25_ACCEPTED_FIXED_CONTEXT');row=worker.row(rt,cfg,'SHARADAR:'+str(pid),value,status,()if value is not None else(status,),at,component=label,unit=unit);rows.append(row);proofs.append(dict(source_id=rt['_sid'],route_id=rt['route_id'],security_id='SHARADAR:'+str(pid),component=label,seed=seed,profile=rt['registered_prefix_profile'],certificate=part,raw_input_ordinals=[x['parquet_physical_ordinal']for x in window]))
 keys=[(x['source_id'],x['evidence_ref'].removeprefix('unified:'),x['security_id'],x['period_id'],x['component_id'])for x in rows]
 if len(keys)!=len(set(keys))or set(keys)!=expected:raise ValueError('EXACT_THIRTYSIX_COMPONENT_KEYS')
 return rows,proofs,keys

def calculate_ht(calls,scope,execution):
 a,r,out,contract,gates=preflight(calls,scope,execution);out.mkdir(parents=True,exist_ok=False);start=time.monotonic()
 for k in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[k]='2'
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2);reader=Input(a,out)
 try:
  source=reader.ht();rows,proofs,keys=compute_prepared(source,calls,r,contract,datetime.fromisoformat(scope['signal_at']));rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
  if rss>a['budgets']['RSS_bytes']:raise MemoryError('HT_RSS_CAP')
  if len(reader.reads)!=1 or reader.bytes!=286372:raise ValueError('EXACT_ONE_HT_BUFFER_DECODE')
  write(out/'proofs.json',proofs);tmp=out/'feature_rows.json.tmp';write(tmp,rows);tmp.replace(out/'feature_rows.json');write(out/'input_reads.json',dict(status='COMPLETE_HT_INPUT',files=reader.reads,bytes=reader.bytes))
  receipt=dict(status='REAL_HT_CALCULATED_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),elapsed_seconds=time.monotonic()-start,RSS_bytes=rss,rows=len(rows),keys=keys,guards=gates,input_reads=reader.reads,payload_bytes=reader.bytes,configured_Arrow_cpu=pa.cpu_count(),configured_Arrow_IO=pa.io_thread_count(),threadpools=__import__('threadpoolctl').threadpool_info(),actual_worker=pin(Path(__file__)),source_original_reads=0,effects=0)
  write(out/'receipt.json',receipt)
  if sum(p.stat().st_size for p in out.rglob('*')if p.is_file())>a['budgets']['output_bytes']:raise ValueError('HT_OUTPUT_CAP')
  write(out/'complete.json',dict(status='COMPLETE_EXACT_HT_PROFILE_NOT_GENERAL_ENGINE',feature_rows=pin(out/'feature_rows.json'),receipt=pin(out/'receipt.json')));return rows,receipt
 except BaseException as e:write(out/'failure.json',dict(status='FAILED_PRESERVE_NO_RETRY',PID=os.getpid(),error=repr(e),elapsed_seconds=time.monotonic()-start));raise

if __name__=='__main__':
 q=json.load(sys.stdin);rows,receipt=calculate_ht(q['calls'],q['scope'],q['execution']);print(json.dumps(dict(status=receipt['status'],rows=len(rows),PID=os.getpid())))
