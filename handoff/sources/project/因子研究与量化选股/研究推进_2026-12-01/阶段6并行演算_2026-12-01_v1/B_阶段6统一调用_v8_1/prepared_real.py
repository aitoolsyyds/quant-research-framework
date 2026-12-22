"""Exact controller-accepted REAL supplied-input SMA30 lane; not ArtificialInput."""
from pathlib import Path
from datetime import datetime,date
from dataclasses import dataclass
import hashlib,importlib.util,json,math,os,resource,sys,time
from api import H,canonical,checked
from prepared_adapter import CALL_KEYS,aware,put_atomic,sha
C=json.loads((H/'real_contract.json').read_text())
AUTH_STATUS='CONTROLLER_ACCEPT_EXACT_REAL_INPUT747_AND_AUTHORIZE_SCOPED_SMA30_ENGINE_INTEGRATION_AFTER_FROZEN_PREFLIGHT'
@dataclass(frozen=True)
class RealPreparedInput:
 manifest:dict
 table:object
 origin:str='REAL'

def require_root(path,roots):
 p=Path(path).resolve()
 if not any(p.is_relative_to(root)for root in roots):raise ValueError('REAL_SCOPE_PATH_NOT_EXPLICITLY_APPROVED')
 return p

def metadata_preflight(calls,scope,input_manifest,execution,registry):
 if execution.get('real_authorization')!=C['authority']:raise ValueError('EXACT_PINNED_REAL_SCOPE_AUTHORITY_REQUIRED')
 a=json.loads(checked(C['authority']).read_text())
 if a['status']!=AUTH_STATUS or a['next_execution_authorized']['max_target_rows']!=6 or a['coverage_increment']!=0:raise ValueError('EXACT_REAL_SMA_AUTHORITY_STATUS')
 if scope.get('origin')!='REAL'or canonical(scope)!=canonical(a['scope']):raise ValueError('EXACT_REAL_NATIVE_DATE_CLOCK_FREQUENCY_SCOPE_REQUIRED')
 if any(type(x)is not int or x<=0 for x in scope['native_ids']):raise ValueError('EXACT_POSITIVE_NATIVE_INTEGER_IDS')
 if scope['period_convention']!='YYYYMMDD'or scope['input_frequency']!='daily'or scope['score_frequency']!='daily'or scope['parameters']!={'optInTimePeriod':30}:raise ValueError('REAL_DAILY_SMA30_PARAMETERS')
 if input_manifest!=a['input_manifest']or input_manifest!=C['input_manifest']:raise ValueError('EXACT_ACCEPTED_REAL_INPUT_MANIFEST_REQUIRED')
 manifest=json.loads(checked(input_manifest).read_text())
 if manifest['origin']!='REAL'or manifest['schema']!='REAL_SUPPLIED_FINITE_INPUT_V1'or manifest['native_ids']!=scope['native_ids']or canonical(manifest['signals'])!=canonical(scope['signals'])or manifest['price_basis']!=scope['input_price_basis']or manifest['rows']!=747:raise ValueError('REAL_MANIFEST_SCOPE_BASIS_MISMATCH')
 if manifest['packet']!=a['packet']or a['packet']!=C['packet']:raise ValueError('EXACT_REAL_PACKET_BINDING')
 if len(calls)!=1:raise ValueError('EXACT_ONE_SMA_PROFILE_CALL')
 call=calls[0]
 if set(call)!=CALL_KEYS:raise ValueError('EXACT_CALL_FIELDS_REQUIRED')
 clean=registry.call(**{k:call[k]for k in CALL_KEYS-{'route_id'}})
 if clean!=call:raise ValueError('EXACT_CALL_ROUTE')
 route=registry.resolve(**{k:call[k]for k in CALL_KEYS-{'route_id','purpose'}})
 if call['source_id']!='TALIB::SMA'or route['route_id']!=C['route_id']or route['project_version']!=scope['project_version']or canonical(route['parameters'])!=canonical(scope['parameters']):raise ValueError('REAL_SOURCE_PROJECT_ROLE_PARAMS_NOT_APPROVED')
 if route['role_bindings']!=[dict(input='inReal',actual_fields=['stocks.close'])] and not(len(route['role_bindings'])==1 and route['role_bindings'][0]['input']=='inReal'and route['role_bindings'][0]['actual_fields']==['stocks.close']):raise ValueError('EXACT_REAL_SOURCE_ROLE_FIELD')
 allowed={'artifact_root','resume','run_id','real_authorization','packet_override','artificial_interrupt_after_commits'}
 if set(execution)-allowed:raise ValueError('REAL_EXECUTION_OPTIONS')
 if execution.get('artificial_interrupt_after_commits')is not None:raise ValueError('REAL_INTERRUPTION_TEST_REQUIRES_SEPARATE_EXACT_AUTHORITY')
 producer=Path(C['producer_root']).resolve();qa=Path(a['independent_QA_root']).resolve()
 if qa!=Path(C['independent_QA_root']).resolve()or qa.parent!=Path(C['authority']['path']).resolve().parent:raise ValueError('ROOT_OWNED_EXACT_QA_CHILD_BINDING')
 out=require_root(execution['artifact_root'],[producer,qa])
 packet=execution.get('packet_override')or C['packet']
 if set(packet)!={'path','bytes','sha256'}or packet['bytes']!=C['packet']['bytes']or packet['sha256']!=C['packet']['sha256']:raise ValueError('RELOCATED_REAL_PACKET_MUST_KEEP_ACCEPTED_BYTES')
 require_root(packet['path'],[Path(C['accepted_input_root']).resolve(),qa])
 for s in scope['signals']:
  dt=aware(s['signal_at']);assert dt.utcoffset().total_seconds()==0 and s['period_id']==s['observation_cutoff'].replace('-','')and s['period_convention']=='YYYYMMDD'
 # Actual original Stage5 source/role/field and adopted input preparation gate.
 checked(C['buffer_reader_dependencies'])
 spec=importlib.util.spec_from_file_location('_accepted_REAL747_single_buffer',checked(C['single_buffer_reader']));buffer=importlib.util.module_from_spec(spec);sys.modules[spec.name]=buffer;spec.loader.exec_module(buffer)
 before_path=list(sys.path)
 try:_,_,_,_,_,_,guard=buffer.prep.preflight()
 finally:sys.path[:]=before_path
 if guard['source_project_version']!=route['project_version']or guard['params']!=route['parameters']or guard['fields']!=['stocks.close']:raise ValueError('REAL_ACTUAL_STAGE5_ROLE_DISAGREEMENT')
 rt=dict(route,_sid='TALIB::SMA',_source_version=call['source_version'],_input_manifest_sha256=input_manifest['sha256'])
 return a,manifest,out,packet,rt,guard,buffer

def active_worker():
 worker_path=H/'worker.py';worker_name='_active_REAL_worker_'+sha(worker_path)[:16]
 spec=importlib.util.spec_from_file_location(worker_name,worker_path);worker=importlib.util.module_from_spec(spec);sys.modules[worker_name]=worker;spec.loader.exec_module(worker)
 if Path(worker.__file__).resolve()!=worker_path.resolve():raise ValueError('ACTIVE_WORKER_FILE_ORIGIN_MISMATCH')
 return worker

def calculate_real_scope(calls,scope,input_manifest,execution,*,registry):
 start=time.monotonic();a,manifest,out,packet,route,guard,buffer=metadata_preflight(calls,scope,input_manifest,execution,registry)
 frozen=json.loads((H/'runtime_bindings.json').read_text())
 for binding in frozen['code_and_metadata_pins']:checked(binding)
 worker=active_worker();worker_path=H/'worker.py'
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(1)
 kernel=worker.module('_accepted_SMA_stable_math_kernel',checked(C['kernel']))
 events=[dict(phase='ALL_REAL_AUTHORITY_SOURCE_ROLE_FIELD_VERSION_UNIT_NATIVE_ID_DAILY_CLOCK_GUARDS_PASSED',guard=guard)]
 code={str(H/name):sha(H/name)for name in ['api.py','worker.py','prepared_adapter.py','prepared_real.py','scoped_parts.py']}
 graph=dict(origin='REAL',authority=C['authority'],calls=calls,scope=scope,input_manifest=input_manifest,packet=packet,kernel=C['kernel'],math_lineage_binding=C['math_lineage_binding'],single_buffer_reader=C['single_buffer_reader'],actual_worker_file=str(worker_path.resolve()),code=code,stage5_identity=guard['stage5_identity'])
 normalized=dict(scope,security_ids=['SHARADAR:'+str(x)for x in scope['native_ids']],signal_schedule=scope['signals'])
 data=None;index=None;proofs=[];io_info=dict(packet_source_open_calls=0,packet_file_returned_bytes=0)
 def evaluate(signal):
  nonlocal data,index,io_info
  if data is None:
   events.append(dict(phase='ACCEPTED_REAL_PACKET_SINGLE_BUFFER_HASH_DECODE_BEGIN'))
   table,io_info=buffer.decode_verified_packet(packet);data=RealPreparedInput(manifest,table)
   assert data.origin=='REAL'and table.num_rows==747 and table.schema.names==manifest['columns']
   rows=table.to_pylist();index={}
   for row in rows:
    key=row['native_class_id'],row['date'].isoformat()
    if key in index:raise ValueError('DUPLICATE_REAL_INPUT_KEY')
    if row['security_id']!='SHARADAR:'+str(row['native_class_id'])or row['actual_published_at']is not None:raise ValueError('REAL_ID_OR_ACTUAL_TIMESTAMP')
    index[key]=row
   expected={(pid,d)for pid in scope['native_ids']for d in sorted({r['date'].isoformat()for r in rows})}
   assert len(index)==747 and set(index)==expected
   events.append(dict(phase='REAL_PACKET_VERIFIED_AND_DECODED',rows=747,io=io_info))
  dates=sorted({d for _,d in index if d<=signal['observation_cutoff']})[-30:];assert len(dates)==30
  output=[]
  for pid in scope['native_ids']:
   window=[index[pid,d]for d in dates];available=max(row['assumed_available_at']for row in window);valid=[];bad=[]
   for row in window:
    if row['date'].isoformat()>signal['observation_cutoff']or row['assumed_available_at']>aware(signal['signal_at']):raise ValueError('REAL_REQUIRED_INPUT_AFTER_SIGNAL')
    if row['source_parquet_physical_ordinal']is None:bad.append((row['date'].isoformat(),'ABSENT_PREPARED_MATRIX_SLOT_RAW_REASON_UNRESOLVED'))
    elif not row['unit_ready']:bad.append((row['date'].isoformat(),'COMMON_INPUT_UNIT_RULE_REJECT'))
    elif row['field_issue_mask']&manifest['field_quality_mask']:bad.append((row['date'].isoformat(),'PREPARED_SOURCE_CLOSE_QUALITY_MASK_REJECT_RAW_REASON_UNRESOLVED'))
    elif not math.isfinite(row['close'])or row['close']<=0:bad.append((row['date'].isoformat(),'PREPARED_CLOSE_NONFINITE_OR_DOMAIN_FILTERED_RAW_REASON_UNRESOLVED'))
    else:valid.append(row)
   value=None;status='HELD_REQUIRED_CALENDAR_GAP'if any(reason.startswith('ABSENT_')for _,reason in bad)else'HELD_REQUIRED_INPUT_QUALITY'if bad else'VALID';reason=()if not bad else('VALID_REQUIRED_BARS_'+str(len(valid))+'_OF_30',)+tuple(sorted({why for _,why in bad}))
   if not bad:value=kernel.compute('sma',{'close':[row['close']for row in window]},scope['parameters'])[0]
   output.append(worker.row(route,dict(version=manifest['schema'],period=signal['period_id'],period_convention='YYYYMMDD',score_at=signal['signal_at'],availability_basis='APPROVED_ASSUMED_NEXT_SESSION_CLOSE_NOT_ACTUAL_DELIVERY',availability_model_id=manifest['assumed_availability_model_id']),'SHARADAR:'+str(pid),value,status,reason,available,component='outReal',unit=manifest['price_basis']))
   proofs.append(dict(origin='REAL',source_id='TALIB::SMA',native_id=pid,security_id='SHARADAR:'+str(pid),period=signal['period_id'],period_convention='YYYYMMDD',observation_cutoff=signal['observation_cutoff'],signal_at=signal['signal_at'],required_daily_bars=30,valid_daily_bars=len(valid),invalid_dates_and_reasons=bad,kernel_called=not bad,exact_window_dates=dates,source_physical_ordinals=[row['source_parquet_physical_ordinal']for row in window],field_issue_masks=[row['field_issue_mask']for row in window],snapshot_id=manifest['snapshot_id'],source_file_reference=manifest['source_file_reference'],latest_assumed_input_available_at=available.isoformat(),actual_published_at=None,input_manifest_sha256=input_manifest['sha256']))
  return output
 from scoped_parts import execute_parts
 rows,receipt=execute_parts(graph,normalized,out,execution,evaluate,[route],components={route['route_id']:['outReal']},evidence=lambda period:[p for p in proofs if p['period']==period])
 # Same atomic committer, explicit REAL label replaces its old artificial-specific receipt label.
 receipt.update(status='COMPLETE_EXACT_REAL_SMA30_SIX_OUTPUTS_PENDING_CONTROLLER_NUMERIC_ACCEPTANCE',origin='REAL',events=events,input_manifest=input_manifest,authority=C['authority'],packet_io=io_info,window_proofs=[p for commit in receipt['commits']for p in commit['evidence']],actual_published_at=None,source_original_or_matrix_reads=0,old64_cache_part_reads=0,source_ids=['TALIB::SMA'],period_convention='YYYYMMDD',finite_rows=sum(row.raw_value is not None for row in rows),held_rows=sum(row.raw_value is None for row in rows),seconds=time.monotonic()-start,PID=os.getpid(),peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),actual_worker_file=str(worker_path.resolve()),actual_worker_sha256=sha(worker_path),configured_compute_thread_cap=2,kernel_parallelism='serial math.fsum; Arrow CPU cap2, IO cap1',effects_labels_scores_weights=0,coverage_increment=0,full518_generic_acceptance=False)
 payload_and_parts_bytes=io_info['packet_file_returned_bytes']+sum(p.stat().st_size for p in out.glob('part_*.json'))+sum(p.stat().st_size for p in out.glob('commit_*.json'))
 assert len(rows)==6 and receipt['finite_rows']==4 and receipt['held_rows']==2 and all(row.period_convention=='YYYYMMDD'for row in rows)
 assert receipt['peak_RSS_bytes']<=C['RSS_cap_bytes']and payload_and_parts_bytes<=C['payload_plus_checkpoint_IO_cap_bytes'];receipt['packet_plus_parts_and_commit_bytes']=payload_and_parts_bytes
 put_atomic(out/'receipt.json',receipt);return rows,[receipt]
