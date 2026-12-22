"""REAL origin RSI route, closed until root input+entry+run receipts all bind.
Prepare is JSON-only. Dataset/calendar content is opened only in calculate_real after allgates.
"""
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
import csv,hashlib,importlib.util,json,math,re
from input_adapter import adapt_manifest, adapt_row, GRID_FIELDS
from numeric_reference import PinnedRSIOracle
D=Path(__file__).resolve().parent
class RealInputError(ValueError):pass

def canonical(v):return json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False)
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def fail(ok,code):
 if not ok:raise RealInputError(code)
def metadata(ref,root=None):
 fail(isinstance(ref,dict) and set(ref)=={'path','bytes','sha256'},'EXPLICIT_FILE_BINDING_REQUIRED')
 p=Path(ref['path']).resolve(strict=True)
 if root is not None:fail(p.is_relative_to(Path(root).resolve()) and p.suffix=='.json','TRUSTED_METADATA_ROOT_REQUIRED')
 fail(type(ref['bytes'])is int and 0<=ref['bytes']<=32*1024**2,'METADATA_BYTE_BOUND')
 fail(p.stat().st_size==ref['bytes'] and digest(p)==ref['sha256'],'METADATA_HASH_MISMATCH')
 obj=json.loads(p.read_text());fail(isinstance(obj,dict),'METADATA_OBJECT_REQUIRED');return obj

def _scope(policy):return {k:policy[k]for k in ['source_id','source_version','project_version','parameters','security_ids','selection_rule','seed_start','endpoint','score_period','signal_available_at','max_rows_per_security','max_outputs','input_frequency','role','field','unit','price_basis','availability_basis','missing_policy']}

def _validate_scope(policy,manifest):
 """Pure metadata validator,also used by artificial contract tests; no data IO."""
 fail(manifest.get('schema_version')=='rsi-real-input.1' and manifest.get('origin')=='REAL','REAL_INPUT_SCHEMA_OR_ORIGIN_REQUIRED')
 fail(canonical(manifest.get('scope'))==canonical(_scope(policy)),'EXACT_FIXED_SCOPE_REQUIRED')
 fail(manifest.get('qualification_month')=='202012','QUALIFICATION_MONTH_MISMATCH')
 fail(manifest.get('selection_proof',{}).get('security_ids')==policy['security_ids'] and manifest['selection_proof'].get('rule')==policy['selection_rule'],'SELECTION_PROOF_NO_SUBSTITUTION')
 fail(type(manifest.get('expected_sessions_per_security'))is int and manifest.get('expected_sessions_per_security',0)>0 and manifest['expected_sessions_per_security']<=800,'CALENDAR_COUNT_BOUND')
 fail(type(manifest.get('snapshot_id'))is str and bool(manifest['snapshot_id']),'SOURCE_SNAPSHOT_REQUIRED')
 counts=manifest.get('rows_by_security',{})
 fail(set(counts)==set(policy['security_ids']) and all(type(n)is int and 0<=n<=800 for n in counts.values()),'ROW_COUNTS_KEEP_ALL3_NATIVEIDS')
 datasets=manifest.get('datasets');fail(isinstance(datasets,list) and 1<=len(datasets)<=3,'BOUNDED_DATASET_LIST_REQUIRED')
 allowed={'security_id','permaticker','date','close','field_issue_mask','source_row_id','bar_close_at','assumed_available_at','snapshot_id','ticker','origin'}
 required={'security_id','permaticker','date','close','field_issue_mask','source_row_id','bar_close_at','assumed_available_at','snapshot_id'}
 if manifest.get('input_layout')=='A_EXPECTED_GRID_REAL_V1':allowed=required=GRID_FIELDS
 paths=set();rows=0;bytes_=0
 for f in datasets:
  fail(set(f)=={'path','bytes','sha256','rows','columns'},'DATASET_REF_SCHEMA')
  fail(type(f['bytes'])is int and 0<=f['bytes']<=policy['max_dataset_bytes'] and type(f['rows'])is int and 0<=f['rows']<=2400,'DATASET_RESOURCE_BOUND')
  fail(re.fullmatch(r'[0-9a-f]{64}',f['sha256']or'')is not None,'DATASET_SHA_REQUIRED')
  fail(isinstance(f['columns'],list) and len(f['columns'])==len(set(f['columns'])) and required<=set(f['columns'])<=allowed,'DATASET_POSITIVE_FIELD_WHITELIST')
  path=Path(f['path']).resolve();fail(path.is_relative_to(Path(policy['input_root']).resolve()) and path.suffix=='.parquet','BOUNDED_B_INPUT_ROOT_ONLY');fail(str(path)not in paths,'DUPLICATE_DATASET');paths.add(str(path));rows+=f['rows'];bytes_+=f['bytes']
 fail(rows==sum(counts.values()) and rows<=2400 and bytes_<=policy['max_dataset_bytes'],'TOTAL_DATASET_BOUND')
 cal=manifest.get('calendar',{});fail(set(cal)=={'path','bytes','sha256','rows'},'CALENDAR_REF_SCHEMA')
 fail(type(cal['bytes'])is int and 0<cal['bytes']<=policy['max_calendar_bytes'] and cal['rows']==manifest['expected_sessions_per_security'],'CALENDAR_RESOURCE_OR_COUNT')
 bound_reference=policy.get('calendar_reference')
 calendar_location=Path(cal['path']).resolve().is_relative_to(Path(policy['input_root']).resolve()) or (bound_reference is not None and {k:cal[k]for k in ['path','bytes','sha256']}==bound_reference)
 fail(calendar_location and Path(cal['path']).suffix=='.csv' and re.fullmatch(r'[0-9a-f]{64}',cal['sha256']or'')is not None,'CALENDAR_INPUT_ROOT_HASH_REQUIRED')
 return manifest

def _validate_approvals(policy,ir,er,ra,refs,codehash,policyhash):
 """Pure receipt-contract check. Public realentry separately pins trusted paths/hashes."""
 fail(ir.get('schema_version')=='rsi-real-input-acceptance.1' and ir.get('status')=='CONTROLLER_ACCEPTED_RSI_REAL_INPUT' and ir.get('stage')==6,'ROOT_INPUT_RECEIPT_STATUS_SCOPE')
 fail(ir.get('input_manifest')==refs['input_manifest'] and canonical(ir.get('scope'))==canonical(_scope(policy)),'ROOT_INPUT_RECEIPT_MANIFEST_SCOPE_BINDING')
 fail(er.get('status')=='CONTROLLER_ACCEPTED_RSI_REAL_ENTRY' and er.get('stage')==6,'ROOT_ENTRY_RECEIPT_STATUS')
 fail(er.get('component_code_sha256')==codehash and er.get('policy_sha256')==policyhash,'ENTRY_CODE_POLICY_BINDING')
 fail(ra.get('status')=='CONTROLLER_AUTHORIZED_RSI_REAL_NUMERIC_RUN' and ra.get('stage')==6 and ra.get('origin')=='REAL','ROOT_RUN_STATUS')
 fail(all(ra.get(k)==refs[k] for k in ['input_receipt','input_manifest','entry_receipt']),'ROOT_RUN_ALL_RECEIPT_BINDINGS')
 fail(ra.get('component_code_sha256')==codehash and ra.get('policy_sha256')==policyhash and canonical(ra.get('scope'))==canonical(_scope(policy)),'ROOT_RUN_CODE_SCOPE_BINDING')
 return True

def prepare_real(*,input_receipt=None,input_manifest=None,entry_receipt=None,run_authorization=None):
 """Requires allthree rootgates. JSONonly;no dataset/calendar content or factor calculation."""
 p=json.loads((D/'policy.json').read_text());ctl=p['controller_dir']
 if p.get('workflow_authorization'):
  workflow=metadata(p['workflow_authorization'],ctl)
  fail(workflow.get('workflow_id')=='FACTOR_RESEARCH_PARALLEL_ARCHIVE_NUMERIC_V4_20261201' and workflow.get('goal_status')=='active','NEW_SCOPED_WORKFLOW_REQUIRED')
 fail(input_receipt is not None,'ROOT_INPUT_ACCEPTANCE_REQUIRED')
 ir=metadata(input_receipt,ctl)
 fail(ir.get('schema_version')=='rsi-real-input-acceptance.1' and ir.get('status')=='CONTROLLER_ACCEPTED_RSI_REAL_INPUT' and ir.get('stage')==6,'ROOT_INPUT_RECEIPT_STATUS_SCOPE')
 fail(input_manifest is not None and ir.get('input_manifest')==input_manifest,'ROOT_INPUT_RECEIPT_MANIFEST_BINDING')
 raw=metadata(input_manifest,p['input_root']);m=adapt_manifest(raw,p,_scope(p),fail);_validate_scope(p,m)
 fail(entry_receipt is not None,'ROOT_ENTRY_ACCEPTANCE_REQUIRED');er=metadata(entry_receipt,ctl)
 fail(run_authorization is not None,'SPECIFIC_ROOT_REAL_RUN_AUTHORIZATION_REQUIRED');ra=metadata(run_authorization,ctl)
 refs={'input_receipt':input_receipt,'input_manifest':input_manifest,'entry_receipt':entry_receipt,'run_authorization':run_authorization}
 _validate_approvals(p,ir,er,ra,refs,digest(Path(__file__)),digest(D/'policy.json'))
 for name,ref in p.get('component_bindings',{}).items():
  fail(Path(ref['path']).resolve()==(D/name).resolve(),'LOCAL_COMPONENT_BINDING_PATH')
  _checked_small(ref,2*1024**2)
 return {'origin':'REAL','policy':p,'manifest':m,'refs':refs,'metadata_only':True}

def _v1(policy):
 ref=policy['v1_dispatcher'];path=Path(ref['path']);fail(path.stat().st_size==ref['bytes'] and digest(path)==ref['sha256'],'FROZEN_V1_HASH')
 loader=importlib.util.spec_from_file_location('frozen_C_RSI_v1_real_v2_reuse',path);m=importlib.util.module_from_spec(loader);loader.loader.exec_module(m);return m

def _checked_small(ref,maxbytes):
 path=Path(ref['path']);fail(path.stat().st_size==ref['bytes'] and ref['bytes']<=maxbytes,'SMALL_INPUT_STAT_CHANGED');fail(digest(path)==ref['sha256'],'SMALL_INPUT_SHA_CHANGED');return path

def _validate_row(row,p,m,expected_dates):
 sid=row['security_id'];fail(sid in p['security_ids'] and type(row['permaticker'])is int and sid=='SHARADAR:'+str(row['permaticker']),'WRONG_NATIVE_OR_UNAPPROVED_REPLACEMENT')
 from datetime import date
 value=row['date'];value=value.isoformat() if type(value)is date else value
 fail(type(value)is str and re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',value)is not None,'CANONICAL_SOURCE_DATE_REQUIRED')
 try:d=date.fromisoformat(value)
 except ValueError as exc:raise RealInputError('INVALID_SOURCE_DATE') from exc
 fail(d in expected_dates,'ROW_OUTSIDE_FIXED_CALENDAR')
 fail(row['snapshot_id']==m['snapshot_id'] and row.get('origin','REAL')=='REAL','REAL_ORIGIN_SNAPSHOT_MISMATCH')
 if row.get('source_present',True):
  fail(type(row['field_issue_mask'])is int and 0<=row['field_issue_mask']<2**16 and type(row['source_row_id'])is int and row['source_row_id']>=0,'SOURCE_LOCATOR_MASK_TYPE')
 else:fail(row['source_row_id']is None and row['field_issue_mask']is None,'ABSENT_SLOT_SOURCE_LOCATOR')
 return sid,d


def _validate_calendar(cal,p,m,v1):
 fail(len(cal)==m['expected_sessions_per_security'],'CALENDAR_ROWS')
 dates=[v1.day(r['session_date'])for r in cal];fail(dates==sorted(set(dates)) and dates[0].isoformat()==p['seed_start'] and dates[-1].isoformat()==p['endpoint'],'FIXED_SEED_CALENDAR')
 signal=v1.aware(p['signal_available_at']);close={};avail={}
 for r,d in zip(cal,dates):
  close[d]=v1.aware(r['close_at']);avail[d]=v1.aware(r['assumed_available_at']);fail(close[d].date()==d and close[d]<avail[d]<=signal,'REAL_CALENDAR_CLOCK')
 fail(avail[dates[-1]]==signal,'ENDPOINT_FIRST_NEXT_SESSION_CLOCK')
 for a,b in zip(dates,dates[1:]):fail(avail[a]==close[b],'STRICT_NEXT_SESSION_CLOCK_CHAIN')
 if p.get('calendar_reference'):
  reference=_checked_small(p['calendar_reference'],p['max_calendar_bytes'])
  with reference.open(newline='')as f:official=list(csv.DictReader(f))
  fail(len(official)==len(cal),'COMPLETE_REFERENCE_CALENDAR_REQUIRED')
  for actual,expected in zip(cal,official):
   fail(actual['session_date']==expected['session_date'] and v1.aware(actual['close_at'])==v1.aware(expected['close_at']) and v1.aware(actual['assumed_available_at'])==v1.aware(expected['assumed_available_at']),'REFERENCE_CALENDAR_SLOT_OR_CLOCK_MISMATCH')
 return dates,close,avail,signal


def calculate_real(*,on_verification=None,on_progress=None,**authorization_refs):
 """Callable realentry;never invoked on real samples in thisdelivery.

 No ArtificialInput conversion. Fixed seed is an independent projectdefinition.
 """
 prepared=prepare_real(**authorization_refs);p=prepared['policy'];m=prepared['manifest'];v1=_v1(p)
 progress=on_progress or (lambda event:None)
 reference=PinnedRSIOracle(p)
 old=v1.Calculator();decision=old.reader.read_for_use('TALIB::RSI','inReal',purpose='stage6_numeric_validation',registry_sha256=old.contract['registry']['sha256'],registry_version=old.contract['registry_version'],binding={'fields':['stocks.close']},stage5_approval={'path':old.contract['approval']['path'],'sha256':old.contract['approval']['sha256']})
 # Allgate metadata revalidated before opening paid input. No source-fullhistory fallback exists.
 prepare_real(**authorization_refs)
 calendar_path=_checked_small(m['calendar'],p['max_calendar_bytes'])
 with calendar_path.open(newline='')as f:
  reader=csv.DictReader(f);fail(reader.fieldnames==['session_date','close_at','assumed_available_at'],'CALENDAR_COLUMN_WHITELIST');cal=list(reader)
 dates,close,avail,signal=_validate_calendar(cal,p,m,v1)
 import pyarrow.parquet as pq
 by_id={sid:{}for sid in p['security_ids']};seen=set();source_ordinals=set();counts={sid:0 for sid in by_id};source_counts={sid:0 for sid in by_id};total=0
 for ref in m['datasets']:
  path=_checked_small(ref,p['max_dataset_bytes'])
  progress({'stage':'REAL_PACKET_READ_START','path':str(path),'declared_rows':ref['rows']})
  with pq.ParquetFile(path,pre_buffer=False)as f:
   fail(set(f.schema_arrow.names)==set(ref['columns']) and len(f.schema_arrow.names)==len(ref['columns']) and f.metadata.num_rows==ref['rows'],'DATASET_SCHEMA_FOOTER_CHANGED')
   for batch in f.iter_batches(batch_size=256,use_threads=False):
    for row in batch.to_pylist():
     if m.get('input_layout')=='A_EXPECTED_GRID_REAL_V1':row=adapt_row(row,p,fail)
     sid,d=_validate_row(row,p,m,close);key=(sid,d);fail(key not in seen,'DUPLICATE_NATIVE_DATE');seen.add(key)
     if row.get('source_present',True):
      fail(row['source_row_id'] not in source_ordinals,'DUPLICATE_SOURCE_ORDINAL');source_ordinals.add(row['source_row_id']);source_counts[sid]+=1
     # These clock checks produceinvalid dependency status,never anolderbar replacement.
     by_id[sid][d]=row;counts[sid]+=1;total+=1;fail(counts[sid]<=800 and total<=2400,'REAL_ROW_BUDGET')
    progress({'stage':'REAL_PACKET_BATCH','rows_read_total':total})
 fail(counts==m['rows_by_security'],'REAL_COUNTS_CHANGED')
 if m.get('source_rows_by_security'):fail(source_counts==m['source_rows_by_security'],'SOURCE_OBSERVATION_COUNTS_CHANGED')
 output=[]
 for sid in p['security_ids']:
  reason=None;values=[];latest=[]
  for d in dates:
   row=by_id[sid].get(d)
   if row is None or not row.get('source_present',True):reason=reason or'MISSING_FIXED_SEED_PREFIX_NO_RESET';continue
   try:x=float(row['close']);valid=type(row['close'])in (int,float,Decimal) and math.isfinite(x) and x>0
   except (ValueError,TypeError,OverflowError):valid=False
   if not valid or row['field_issue_mask']&((1<<3)|(1<<8)|(1<<9)):reason=reason or'INVALID_REQUIRED_BAR_NO_RESET'
   if not row.get('purpose_ready',True):reason=reason or'PURPOSE_CLOSE_QUALITY_REJECT'
   if valid:values.append(x)
   if row['bar_close_at']is None or row['assumed_available_at']is None:reason=reason or'MISSING_CLOCK';continue
   observed=v1.aware(str(row['bar_close_at']));known=v1.aware(str(row['assumed_available_at']));latest.append(known)
   if observed>signal or known>signal:reason=reason or'INPUT_NOT_YET_AVAILABLE'
   if observed!=close[d] or known!=avail[d]:reason=reason or'CLOCK_CONTRACT_MISMATCH'
  value=None
  if reason is None:
   series=old.kernel(values,period=14)
   verification=reference.compare(sid,values,series)
   if on_verification is not None:on_verification(verification)
   if len(values)<15:reason='FIXED_SEED_WARMUP'
   elif not math.isfinite(float(series[-1])):reason='NONFINITE_OUTPUT'
   else:value=float(series[-1])
  output.append({'origin':'REAL','source_id':p['source_id'],'source_version':p['source_version'],'definition_version':p['project_version'],'security_id':sid,'period_id':'202012','signal_available_at':signal.isoformat(),'latest_input_available_at':max(latest).isoformat()if latest else None,'availability_basis':p['availability_basis'],'component_id':'rsi','raw_value':value,'value_status':'VALID'if reason is None else reason,'direction':None,'score':None,'seed_start':p['seed_start'],'input_endpoint':p['endpoint'],'input_rows_required':len(dates),'input_rows_present':source_counts[sid],'input_grid_rows':counts[sid],'input_manifest_sha256':authorization_refs['input_manifest']['sha256'],'input_acceptance_sha256':authorization_refs['input_receipt']['sha256'],'run_authorization_sha256':authorization_refs['run_authorization']['sha256'],'stage5_guard_code':decision.code,'equivalence_scope':'FIXED_DECLARED_SEED_PROJECT_VERSION_NOT_SINCE_LISTING_HISTORY'})
  progress({'stage':'SECURITY_RESULT','security_id':sid,'status':output[-1]['value_status'],'source_rows':source_counts[sid],'expected_grid_rows':len(dates)})
 fail(len(output)==3 and len(output)<=p['max_outputs'],'OUTPUT_SCOPE')
 # Recheck boundinput content and approvals to detect midread changes;return no values ondrift.
 for ref in m['datasets']:_checked_small(ref,p['max_dataset_bytes'])
 _checked_small(m['calendar'],p['max_calendar_bytes']);prepare_real(**authorization_refs)
 return output
