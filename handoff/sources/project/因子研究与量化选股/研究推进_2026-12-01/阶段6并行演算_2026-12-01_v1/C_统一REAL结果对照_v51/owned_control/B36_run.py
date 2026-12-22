"""Fixed810 REAL calls over accepted A45 input; no G5/raw reads or formula rewrite."""
from pathlib import Path
from datetime import date,datetime
from fractions import Fraction
from collections import Counter,defaultdict
import hashlib,json,sys,os,time,resource,csv,io,importlib.util,traceback,copy
import pyarrow as pa,pyarrow.parquet as pq
import bridge as b
H=b.H;N=b.N;A=b.A;V=b.V;start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2);sys.dont_write_bytecode=True
p=N/'B_阶段6统一调用_v18/output_handling.py';s=importlib.util.spec_from_file_location('_B36_output_root',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);sink=m.OutputRoot(H,64*1024**2)
RUN='actual_run_v4';data_reads=[];artifacts=[];dep_index={};rows=[];errors=[]
def put(name,value):
 body=(json.dumps(value,ensure_ascii=False,separators=(',',':'),default=str,allow_nan=False)+'\n').encode();p=sink.write_bytes(name,body);ref=dict(path=str(p),bytes=len(body),sha256=hashlib.sha256(body).hexdigest());artifacts.append(ref);return ref
RECOVERY_INPUT={x['path']:x for x in json.loads((H/'failure_v2.json').read_text())['payload_reads']}
def payload(pin,label):
 path=Path(pin['path']);old=RECOVERY_INPUT.get(str(path))
 if old is None:raise ValueError('RECOVERY_MISSING_OWN_CHECKPOINT_NO_SOURCE_OPEN')
 local=Path(old['checkpoint'])
 if not local.is_relative_to(H/'actual_run_v2/input_checkpoint'):raise ValueError('OWN_INPUT_CHECKPOINT_SCOPE')
 if sum(x['bytes']for x in data_reads)+local.stat().st_size>32*1024**2:raise ValueError('CURRENT_AUTHORIZED_CHECKPOINT_RECOVERY32_BEFORE_READ')
 with local.open('rb')as f:raw=f.read(pin['bytes']+1)
 e=dict(path=str(path),read_path=str(local),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),opens=1,class_name='OWN_VERIFIED_INPUT_CHECKPOINT_RECOVERY',checkpoint=str(local))
 data_reads.append(e)
 if len(raw)!=pin['bytes']or e['sha256']!=pin['sha256']or e['sha256']!=old['sha256']:raise ValueError('RECOVERY_INPUT_PIN_DRIFT')
 return raw

def compact_result(z,source):
 used=[]
 for ref0 in z.pop('used'):
  ref=copy.deepcopy(ref0);sr=ref.get('source_ref',{})
  if sr.get('namespace')=='ARTIFICIAL_DECLARED_UNRESOLVED_REPORT':sr.update(namespace='REAL_PREPARED_REPORT_GAP',input_origin='REAL')
  raw=json.dumps(ref,ensure_ascii=False,sort_keys=True,default=str,separators=(',',':')).encode();rid=hashlib.sha256(raw).hexdigest();dep_index[rid]=ref
  if rid not in used:used.append(rid)
 d=z.pop('details');summary={k:v for k,v in d.items()if k in['merge_reason','required_branches','calendar_lag','monthly_carry','current_report','lag_report']}
 if 'branches'in d:
  summary['branches']={dim:{k:v for k,v in row.items()if k not in['used','operator_branches']}for dim,row in d['branches'].items()}
 z.update(execution_version=b.VERSION,request_id='B36:'+z['security_id']+':'+source,parameters={'accepted_spec_sha256':hashlib.sha256(json.dumps(b.SPECS[source],ensure_ascii=False,sort_keys=True).encode()).hexdigest(),'source_name':(b.SPECS[source].get('source_entry')or{}).get('name'),'strict_four_quarters':b.SPECS[source].get('strict_four_quarters',False),'dimensions':b.SPECS[source].get('dimensions'),'style':b.SPECS[source].get('style'),'model':b.SPECS[source].get('model')},dependency_ids=used,branch_summary=summary,input_manifest_sha256='9fe15adf5630ee065b5cab4a92d7a3924c3f75c967bef00cc9019db2366389b6',input_contexts_sha256=CONTEXT_PIN['sha256'],availability_basis='MAX_NATIVE_AR_DAY_MODEL_AND_DECLARED_AUTHOR_PERIOD_MODEL',model_clock_rule='first session strictly after source MONTH_START or MONTH_END anchor at close',actual_historical_publication_at=None,actual_historical_available_at=None,currency_basis='CURRENT_MASTER_NATIVE_CURRENCY_NOT_HISTORICAL_ROW_CERTIFIED',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE',author_dataset_equivalence=False,output_unit='DAYS'if source in{'JKP-EXT251:ap_days','JKP-EXT251:inv_days','JKP-EXT251:rec_days','JKP-EXT251:cash_conversion'}else'DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO',score=None)
 if(z['state']=='FINITE')!=(z['raw_exact']is not None):
  raise ValueError('KERNEL_STATE_VALUE_CONTRADICTION:'+source)
 return z

try:
 if(H/RUN).exists():raise RuntimeError('NO_AUTOMATIC_REPLAY_EXISTING_RUN')
 # Metadata + exact source/role/defaults preflight before any input context or facts body.
 root=b.pj(V/'delivery_manifest.json');rootraw=b.pub(V/'delivery_manifest.json');assert hashlib.sha256(rootraw).hexdigest()=='9fe15adf5630ee065b5cab4a92d7a3924c3f75c967bef00cc9019db2366389b6';rootpins={x['path']:x for x in root['files']};pm=b.pj(V/'prepared_manifest.json');cards=b.pj(V/'field_contracts.json');requests=b.pj(A/'requests162_targets5.json')['requests'];CONTEXT_PIN=rootpins[str(V/'input_contexts.json')]
 assert len(requests)==810 and {r['source_id']for r in requests}==set(b.SPECS)
 assert len({(r['source_id'],r['security_id'],r['period_id'])for r in requests})==810
 # Preserve public metadata once before810 mapping diagnostics; no monetary input bodies.
 metadata_index=[]
 for path,raw in b.PUBLIC.items():
  sha=hashlib.sha256(raw).hexdigest();local='public_metadata_checkpoint/'+sha+'.bin'
  if not(H/local).exists():sink.write_bytes(local,raw)
  metadata_index.append(dict(original_path=str(path),local_path=str(H/local),bytes=len(raw),sha256=sha))
 
 if not(H/'public_metadata_checkpoint/index.json').exists():put('public_metadata_checkpoint/index.json',metadata_index)

 meta=dict(origin='REAL',field_contracts=cards,accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'},identities={'SHARADAR:'+str(i):dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')for i in b.TARGETS})
 matrix=[]
 for sid,spec in b.SPECS.items():
  need=b.effective_fields(spec);missing=set(need)-set(pm['fields']);matrix.append(dict(source_id=sid,source_version=spec['source_version'],project_version=spec['project_version'],kind=spec['kind'],fields=need,missing_fields=sorted(missing),strict_four_quarters=spec.get('strict_four_quarters',False),dimensions=spec.get('dimensions'),style=spec.get('style'),source_entry_sha256=hashlib.sha256(json.dumps(spec.get('source_entry'),sort_keys=True,ensure_ascii=False).encode()).hexdigest(),role_bindings=spec.get('role_bindings',spec.get('accepted_role_bindings')),context_storage_fields=(spec.get('source_entry')or{}).get('numeric_fields',['assets']),currency_limit='native reporting currency / current master snapshot only',ME_role='NO_ME_OR_PER_SHARE_SUBSTITUTION'))
 for r in requests:
  q=b.request(r['source_id'],r['security_id']);b.preflight(q,meta);spec=b.SPECS[r['source_id']];need=b.effective_fields(spec)
  check={'required_fields':set(need)==set(r['required_fields']),'source_version':q['source_version']==r['source_version'],'project_version':q['project_version']==r['project_version'],'period':r['period_id']==b.PERIOD,'clock':b.BASE.aware(r['signal_at'])==b.BASE.aware(b.SIGNAL)}
  if not all(check.values()):
   put('mapping_diagnostic_v2.json',dict(source_id=r['source_id'],security_id=r['security_id'],checks=check,requested_fields=r['required_fields'],calculation_fields=need,input_request_source_version=r['source_version'],calculation_source_version=q['source_version'],input_request_project_version=r['project_version'],calculation_project_version=q['project_version'],payload_opens=0))
   raise ValueError('EXACT_MAPPING_MISMATCH:'+r['source_id']+':'+','.join(k for k,v in check.items()if not v))
 refs={Path(x['output']).name:x for x in pm['references']};inputpins=[CONTEXT_PIN]+[f for p in pm['parts']for f in p['files']if f['kind']=='facts']+[dict(path=refs[n]['output'],bytes=refs[n]['bytes'],sha256=refs[n]['sha256'])for n in['security_master_selected.csv','sessions.csv']]
 assert sum(x['bytes']for x in inputpins)<32*1024**2
 put('role_requirement_matrix_v4.json',matrix);put('readset_plan_v4.json',dict(status='EXACT810_PREFLIGHT_ALLOW_BEFORE_DATA',payload_pins=inputpins,total_bytes=sum(x['bytes']for x in inputpins),cap=32*1024**2,public_metadata_cap=32*1024**2,scope='fixed5/202012/asof20210104T21Z; selected native financial facts, not formulas already accepted on these targets',missing_fields_by_source={x['source_id']:x['missing_fields']for x in matrix if x['missing_fields']}))
 codepins=[]
 for p in[H/'bridge.py',H/'run_real_recovery_v4.py',H/'test_public_v4.py',H/'public_tests_v4.json',N/'B_阶段6统一调用_v18/output_handling.py']:
  raw=p.read_bytes();codepins.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()))
 put('CODE_READY_v4.json',dict(status='CODE_READY_PUBLIC20_PASS_EXACT810_REAL_METADATA_PREFLIGHTED',PID=os.getpid(),code_pins=codepins,payload_opens=0,source_definition_count=162,pure_math='D31/D32 unchanged methods/operators; constructor/cells/formatter are REAL boundaries; public pin loop checked once',fixed_model='source AR day firststrictnextsession; author month anchors firststrictnextsession close; public clocks remainunknown'))
 contexts=json.loads(payload(CONTEXT_PIN,'contexts.json'));raw_rows=[]
 for k,p in enumerate(pm['parts']):
  f=next(x for x in p['files']if x['kind']=='facts');raw=payload(f,'facts_'+str(k)+'.parquet');t=pq.read_table(pa.BufferReader(raw),columns=['native_security_id','ticker','dimension','reportperiod','fiscalperiod','parquet_physical_ordinal','revision_state','history_use_restriction','lastupdated'],use_threads=True);raw_rows.extend(t.to_pylist())
 master=list(csv.DictReader(io.StringIO(payload(inputpins[-2],'security_master.csv').decode())));sessions0=list(csv.DictReader(io.StringIO(payload(inputpins[-1],'sessions.csv').decode())));sessions=sorted((date.fromisoformat(x['session_date']),x['close'])for x in sessions0)
 assert len(raw_rows)==219 and len(contexts)==10
 for pid in b.TARGETS:
  ident=[x for x in master if x['security_id']=='SHARADAR:'+str(pid)];assert len(ident)==1 and ident[0]['currency']=='USD'
 memo={};selected_count=0
 for pid in b.TARGETS:
  sid='SHARADAR:'+str(pid);own=[x for x in raw_rows if x['native_security_id']==pid];selected=[]
  for c in contexts:
   if c['security_id']==sid:
    assert c['decision_at']==b.SIGNAL
    selected+=c['facts']+c['unclocked_candidates']
  selected_count+=len(selected);memo[sid]=b.SelectedFiscalContext(sid,own,selected,pm['fields'],sessions,'REAL')
 put(RUN+'/input_read_ledger.json',dict(reads=data_reads,bytes=sum(x['bytes']for x in data_reads),selected_cells=selected_count,raw_catalog_rows=len(raw_rows),contexts=len(contexts),normalize_calls=0,original_G5_or_string_reads=0,read_basis='OWN_INPUT_CHECKPOINT_ONLY',prior_original_input_bytes=sum(x['bytes']for x in RECOVERY_INPUT.values()),current_checkpoint_recovery_bytes=sum(x['bytes']for x in data_reads),prior_checkpoint_recovery_bytes=sum(x['bytes']for x in RECOVERY_INPUT.values()),cumulative_physical_payload_bytes=3*sum(x['bytes']for x in RECOVERY_INPUT.values()),scope_note='original_source15.536MiB once; two separately authorized own-checkpoint recovery runs; no original source reopen',per_native_field_filing_conflicts={sid:ctx.field_filing_conflicts for sid,ctx in memo.items()}))
 # All product/control/log writes pass one whole-root V18 sink. Native stdout is compact only.
 bysource=defaultdict(list)
 for i,r in enumerate(requests):
  sid=r['source_id'];security=r['security_id'];q=b.request(sid,security)
  try:z=compact_result(b.calculate(q,memo[security],meta),sid)
  except Exception as exc:
   errors.append(dict(source_id=sid,security_id=security,error=repr(exc),traceback=traceback.format_exc()));raise
  expected='B36:'+security+':'+sid;assert z['request_id']==expected and z['origin']=='REAL'and z['period_id']==b.PERIOD
  bysource[sid].append(z);rows.append(z)
  if (i+1)%162==0:put(RUN+'/native_batch_'+security.split(':')[1]+'.json',dict(rows=rows[-162:],dependencies={k:dep_index[k]for z in rows[-162:]for k in z['dependency_ids']},status='COMMITTED_NATIVE162_NOT_FULL_BATCH'))
  if i%80==0:put(RUN+'/progress_'+str(i)+'.json',dict(PID=os.getpid(),outputs=len(rows),states=dict(Counter(x['state']for x in rows))))
 assert len(rows)==810 and len({(x['source_id'],x['security_id'],x['period_id'])for x in rows})==810
 for i,(sid,group)in enumerate(bysource.items()):put(RUN+'/source_'+str(i).zfill(3)+'.json',group)
 put(RUN+'/dependencies.json',dep_index)
 for z in rows:
  clocks=[b.BASE.aware(ref[k])for rid in z['dependency_ids']for ref in[dep_index[rid]]for k in['native_assumed_available_at','model_anchor_next_session_close']if ref.get(k)]
  assert z['latest_input_available_at']==(max(clocks).isoformat()if clocks else None)
  if z['state']=='FINITE':assert all(t<=b.BASE.aware(b.SIGNAL)for t in clocks)
 result=dict(status='COMPLETE_REAL810_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),actual_exit=0,seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,sources=len(bysource),outputs=len(rows),states=dict(Counter(x['state']for x in rows)),per_source={sid:dict(states=dict(Counter(x['state']for x in rr)),outputs=len(rr))for sid,rr in bysource.items()},public_metadata_bytes=sum(x['bytes']for x in b.PUBLIC_READS),payload_bytes=sum(x['bytes']for x in data_reads),payload_opens=len(data_reads),new_G5_or_raw_reads=0,shared_contexts=len(memo),normalizations=0,selected_fact_cells=selected_count,dependencies=len(dep_index),scope='5fixednative/202012/A45 bounded selected ARY and discrete ARQ; no universalhistory/issuerME/PIT/effectiveness proof',new_math_count=0,score_count=0,errors=errors,threads2=True)
 assert result['peak_RSS_bytes']<1024**3 and result['public_metadata_bytes']<32*1024**2
 put(RUN+'/result.json',result);put(RUN+'/public_read_ledger.json',b.PUBLIC_READS);put(RUN+'/artifact_refs.json',artifacts);put('ACTUAL_RUN_COMPLETE_v4.json',dict(status=result['status'],PID=os.getpid(),actual_exit=0,outputs=len(rows),sources=162,states=result['states'],whole_output_root_bytes_before_this_marker=sink.used()))
 print(json.dumps({k:result[k]for k in['status','PID','actual_exit','seconds','peak_RSS_bytes','sources','outputs','states','payload_bytes','public_metadata_bytes']},ensure_ascii=False))
except BaseException as exc:
 error=dict(status='FAILED_KEEP_CHECKPOINT_NO_AUTO_SOURCE_REREAD',PID=os.getpid(),actual_exit=1,seconds=time.monotonic()-start,error=repr(exc),traceback=traceback.format_exc(),completed_outputs=len(rows),payload_reads=data_reads,errors=errors)
 try:put('failure_v4.json',error)
 except Exception:pass
 print(json.dumps({k:error[k]for k in['status','PID','actual_exit','error','completed_outputs']},ensure_ascii=False));raise
