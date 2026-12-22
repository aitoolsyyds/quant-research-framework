"""One adopted read of exact accepted result artifacts. No underlying source cache reader."""
from pathlib import Path
from datetime import datetime
from dataclasses import asdict
from collections import Counter
from decimal import Decimal
import json,hashlib,os,resource
from api import H,metadata_preflight,canonical,scope_matches
from dependencies import stage5_beta_guard,stage5_other_guard,output_writer,d24_codec,feature_types
from beta_adapter import normalize,instant,validate_schema
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');AUTH=P/'因子研究与量化选股/中控/新中控接手_2026-12-01/固定接口V20已签结果消费中控采用_v1.json'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def input_refs(registry,cases):
 refs=[]
 for case in cases:
  ref=registry.data['active_fixed_result_cases'][case]
  if case=='BETA_V2':refs.extend({k:x[k]for k in ['path','bytes','sha256']}for x in json.loads((H/'beta_payload_plan.json').read_text())['parts'])
  else:refs.append(ref['input'])
 return sorted(refs,key=lambda x:x['path'])
def preflight(calls,scope,execution,*,beta_binding=None):
 registry,cases=metadata_preflight(calls,scope,beta_binding=beta_binding)
 if not execution or set(execution)!={'authorization','output_root','resume'}or execution['resume']is not False:raise ValueError('EXACT_EXECUTION_NO_AUTO_REPLAY')
 ap=execution['authorization']
 if set(ap)!={'path','bytes','sha256'}or Path(ap['path']).resolve()!=AUTH:raise ValueError('EXACT_NEW_V20_RESULT_READ_ADOPTION')
 if pin(AUTH)!=ap:raise ValueError('AUTHORITY_PIN_DRIFT')
 a=json.loads(AUTH.read_text())
 if a['status']!='CONTROLLER_ADOPT_FIXED_ACCEPTED_CASE_CONSUMPTION_V20'or a['CODE_READY']!=pin(H/'CODE_READY.json')or not scope_matches(scope,a['scope']):raise ValueError('EXACT_V20_CODE_SCOPE_ADOPTION')
 if a['source_reads']!=0 or a['formula_runs']!=0 or a['effects_allowed']is not False or sorted(a['cases'])!=sorted(cases):raise ValueError('ONLY_EXACT_ACCEPTED_RESULT_CONSUMPTION')
 expected=input_refs(registry,cases)
 if a['inputs']!=expected:raise ValueError('EXACT_CASE_INPUT_WHITELIST')
 if type(a['payload_byte_cap'])is not int or not sum(x['bytes']for x in expected)<=a['payload_byte_cap']<=16777216:raise ValueError('EXACT_PAYLOAD_CAP')
 if type(a['RSS_bytes'])is not int or not 0<a['RSS_bytes']<=1073741824 or a['threads']!=2:raise ValueError('EXACT_RESOURCE_PROFILE')
 if type(a['output_root_cap'])is not int or not 0<a['output_root_cap']<=33554432:raise ValueError('EXACT_OUTPUT_ROOT_CAP')
 root=Path(execution['output_root']).resolve();roots=[Path(x)for x in a['allowed_output_roots']]
 if any(not x.is_absolute()or x.resolve()!=x or x in [P,H.parent]or not x.is_relative_to(P)for x in roots)or not any(root.is_relative_to(x)for x in roots):raise ValueError('EXACT_APPROVED_OUTPUT_ROOT')
 if root.exists()and any(root.iterdir()):raise ValueError('PRESERVE_EXISTING_RESULT_CONSUMPTION')
 m=json.loads((H/'code_manifest.json').read_text())
 for ref in m['files']:
  if pin(ref['path'])!=ref:raise ValueError('BOUND_CODE_METADATA_DRIFT')
 guards={}
 for case,items in cases.items():guards[case]=stage5_beta_guard()if case=='BETA_V2'else stage5_other_guard(case,[x['source_id']for x in items])
 return registry,cases,a,root,guards

def consume(calls,scope,execution,*,beta_binding=None):
 registry,cases,a,root,guards=preflight(calls,scope,execution,beta_binding=beta_binding);sink=output_writer().OutputRoot(root,a['output_root_cap'])
 try:return _consume_validated(registry,cases,a,root,guards,calls,scope,sink)
 except BaseException as e:
  try:sink.write_json('failure.json',dict(status='FAILED_PRESERVED_NO_AUTOMATIC_RESULT_REOPEN',PID=os.getpid(),error=repr(e),source_reads=0,formula_runs=0))
  except output_writer().OutputLimit:pass
  raise

def _consume_validated(registry,cases,a,root,guards,calls,scope,sink):
 sink.write_json('start.json',dict(status='STARTED_ADOPTED_FIXED_RESULT_CONSUMPTION',PID=os.getpid(),scope=scope,cases=list(cases),source_reads=0,formula_runs=0))
 reads={};rows=[];locators=[]
 def rss_check():
  if resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>a['RSS_bytes']:raise MemoryError('FIXED_CASE_RSS_CAP')
 def buffer(ref):
  p=Path(ref['path']);key=str(p)
  if key in reads:raise ValueError('NO_REOPEN_ACCEPTED_RESULT')
  if sum(x['bytes']for x in reads.values())+p.stat().st_size>a['payload_byte_cap']:raise ValueError('BATCH_PAYLOAD_BYTE_CAP')
  if p.stat().st_size!=ref['bytes']:raise ValueError('ACCEPTED_RESULT_SIZE_DRIFT_BEFORE_OPEN')
  anticipated=json.dumps(dict(path=key,bytes=ref['bytes'],opens=1,sha256='0'*64),ensure_ascii=False,separators=(',',':'))+'\n';sink.ensure(len(anticipated.encode()))
  b=p.read_bytes();rss_check();actual=hashlib.sha256(b).hexdigest();reads[key]=dict(bytes=len(b),opens=1,sha256=actual)
  sink.append_log('input_reads.jsonl',json.dumps(dict(path=key,**reads[key]),ensure_ascii=False,separators=(',',':'))+'\n')
  if len(b)!=ref['bytes']or actual!=ref['sha256']:raise ValueError('ACCEPTED_RESULT_PIN_DRIFT')
  return b
 for case,items in cases.items():
  case_ref=registry.data['active_fixed_result_cases'][case]
  if case=='BETA_V2':
   import pyarrow as pa,pyarrow.parquet as pq
   pa.set_cpu_count(2);pa.set_io_thread_count(2);plan=json.loads((H/'beta_payload_plan.json').read_text());plan['_manifest_sha256']=hashlib.sha256((H/'beta_payload_plan.json').read_bytes()).hexdigest();mapped=[];native=set();states=Counter()
   for part in plan['parts']:
    table=pq.read_table(pa.BufferReader(buffer(part)),columns=[x[0]for x in plan['schema_from_producer_code']],use_threads=False);rss_check();validate_schema(table.schema,plan);records=table.to_pylist();reads[part['path']].update(decoded_rows=table.num_rows,columns=table.column_names)
    if len(records)!=part['rows']or {x['permaticker']for x in records}!=set(part['native_ids']):raise ValueError('EXACT_PER_PART_ACCEPTED_TARGETS')
    features,proof=normalize(records,items[0],plan,part_ref=part,origin='REAL_ACCEPTED_CACHE')
    if native&{x['permaticker']for x in records}:raise ValueError('DUPLICATE_ACROSS_BETA_RESULT_PARTS')
    native.update(x['permaticker']for x in records);mapped.extend(features);locators.extend(proof);states.update(x.value_status for x in features)
   if len(mapped)!=2590 or dict(states)!=plan['expected_states']:raise ValueError('EXACT_BETA_FULL_FIXED_TARGET_AND_NULL_SET')
   rows.extend(mapped)
  else:
   raw=buffer(case_ref['input']);text=raw.decode();payload=json.loads(text)
   if len(payload)!=case_ref['rows']:raise ValueError('EXACT_ACCEPTED_FEATURE_ROW_COUNT')
   if case=='D24_TYPED_V19':decoded=d24_codec().deserialize_features(text)
   else:
    decoded=[]
    for value in payload:
     x=dict(value)
     if x['value_kind']=='decimal'and x['raw_value']is not None:raise ValueError('DECIMAL_SOURCE_MUST_USE_DECLARED_D24_CODEC')
     if x['value_kind']=='float'and x['raw_value']is not None and type(x['raw_value'])is not float:raise ValueError('FLOAT_KIND_REQUIRES_BINARY64_LITERAL')
     if x['value_kind']=='integer'and x['raw_value']is not None and type(x['raw_value'])is not int:raise ValueError('INTEGER_KIND_REQUIRES_EXACT_INTEGER')
     x['reason_codes']=tuple(x['reason_codes']);decoded.append(feature_types().FeatureRow(**x))
   by_route={x['route_id']:x for x in items}
   for ordinal,x in enumerate(decoded):
    rt=x.evidence_ref.removeprefix('unified:')
    if rt not in by_route:continue
    call=by_route[rt]
    if x.source_id!=call['source_id']or x.project_definition_version!=call['project_version']or x.original_definition_version!=call['source_version']or x.period_id!=scope['period_id']or instant(x.signal_available_at)!=instant(scope['signal_at']):raise ValueError('EXACT_SIGNED_FEATURE_SCOPE')
    if x.latest_input_available_at is not None and instant(x.latest_input_available_at)>instant(scope['signal_at']):raise ValueError('FEATURE_INPUT_AFTER_SIGNAL')
    rows.append(x);locators.append(dict(case=case,result_part=case_ref['input'],result_part_physical_ordinal=ordinal,source_evidence_ref=x.evidence_ref))
 keys=[(x.source_id,x.evidence_ref,x.security_id,x.period_id,x.component_id)for x in rows]
 route_counts=Counter(x.evidence_ref.removeprefix('unified:')for x in rows)
 for call in calls:
  sid=call['source_id'];expected=(6 if sid in ['TALIB::MAMA','TALIB::HT_SINE']else 3)if sid.startswith('TALIB::')else 2593 if sid=='OSAP:2026.10:FirmAge'else 2590
  if route_counts[call['route_id']]!=expected:raise ValueError('EXACT_FULL_CASE_ROUTE_COMPONENT_COUNT')
 if len(keys)!=len(set(keys))or {x.source_id for x in rows}!={x['source_id']for x in calls}:raise ValueError('COMPLETE_UNIQUE_REQUESTED_SOURCE_OUTPUTS')
 rss_check()
 wire=[asdict(x)for x in rows];body=(json.dumps(wire,default=str,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode();p=sink.write_bytes('feature_rows.json',body);ref=dict(path=p.name,bytes=len(body),sha256=hashlib.sha256(body).hexdigest());sink.write_json('source_locators.json',locators);sink.write_json('receipt.json',dict(status='ACCEPTED_FIXED_CASE_CONSUMPTION_WAIT_INDEPENDENT_QA',PID=os.getpid(),scope=scope,rows=len(rows),reads=reads,guards=guards,source_reads=0,formula_runs=0,effects=0,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));return sink.publish('summary.json',artifacts=[ref],counts=dict(rows=len(rows),sources=len(set(x.source_id for x in rows))))
