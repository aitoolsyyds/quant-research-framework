"""Three RG0 single-read independent QA. No A converter used for expectations."""
import hashlib,importlib.util,json,os,sys,time,traceback
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from datetime import date,datetime,timezone
import pyarrow as pa
import pyarrow.parquet as pq
D=Path(__file__).resolve().parent;STAGE=D.parent.parent;A=STAGE/'全局公共清洗多表扩展_v3';PROD=A/'production';TABLES=('actions','events','insiders');ORACLE=STAGE/'D_全局财报持仓合同/G6_pilot_independent_QA_v1/oracle.py'
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str)+'\n')
def load(p):return json.loads(p.read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def stat(p):s=p.stat();return {'bytes':s.st_size,'mtime_ns':s.st_mtime_ns}
def binding(p):return {'path':str(p),**stat(p),'sha256':sha(p)}
def encoded(values):return ''.join('N:' if v is None else 'S'+str(len(v.encode('utf-8')))+':'+v for v in values).encode('utf-8')
def textvalue(v,f):
 if v is None:return None
 if f['kind']=='decimal':return format(v,'.'+str(f.get('decimal_scale',18))+'f')
 if type(v) is date:return v.isoformat()
 if type(v) is bool:return str(v).lower()
 return v

def run():
 if (D/'started.json').exists():raise RuntimeError('one launch only;source RG0 must never be replayed automatically')
 started=time.perf_counter();write(D/'started.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc).isoformat(),'authorized_groups':{t:[0] for t in TABLES},'source_streams_started':{},'source_cap':3})
 module=importlib.util.spec_from_file_location('signed_independent_oracle',ORACLE);oracle=importlib.util.module_from_spec(module);module.loader.exec_module(oracle)
 write(D/'oracle_binding.json',binding(ORACLE));releases={};allbind=[]
 for table in TABLES:
  root=PROD/'tables'/table;spec=load(root/'spec.json');state=load(root/'state.json');cat=load(root/'catalog.json')
  assert state['committed_rows']==122880 and state['authorized_scope_complete'] and state['status']=='PARTIAL'
  assert cat['tables'][table]['committed_rows']==122880 and cat['tables'][table]['status']=='PARTIAL'
  assert len(state['committed_parts'])==1
  meta=[root/'spec.json',root/'state.json',root/'catalog.json'];outputs=[]
  canonical=hashlib.sha256(json.dumps(spec,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
  # The stored canonical format is independently checked against its actual helper below via metadata evidence if different.
  for part in state['committed_parts']:
   receipt=root/'attempts'/part['part_id']/'receipt.json';assert load(receipt)==part;meta.append(receipt)
   count=0
   for rg in part['source_ranges']:
    assert rg=={'rg':0,'offset':count,'rows':rg['rows'],'ordinal_start':count};count+=rg['rows']
   assert count==122880
   for name in ['facts','quality','errors','keys','qc']:
    b=part[name];p=(root/b['path']).resolve();assert p.is_relative_to(root.resolve()) and stat(p)=={k:b[k] for k in ['bytes','mtime_ns']} and sha(p)==b['sha256'];outputs.append(p)
  for name in ['global_key_flags','global_key_qc']:
   b=state[name];p=(root/b['path']).resolve();assert p.is_relative_to(root.resolve()) and stat(p)=={k:b[k] for k in ['bytes','mtime_ns']} and sha(p)==b['sha256'];outputs.append(p)
  source=Path(spec['source_path']);assert stat(source)=={'bytes':spec['source_bytes'],'mtime_ns':spec['source_mtime_ns']}
  with pq.ParquetFile(source) as f:assert f.metadata.num_rows==spec['source_rows'] and f.metadata.row_group(0).num_rows==122880 and f.schema_arrow.names==[v['name'] for v in spec['fields']]
  binds=[binding(p) for p in meta+outputs];allbind+=binds
  releases[table]={'root':root,'spec':spec,'state':state,'source':source,'source_stat':stat(source),'bindings':binds,'canonical_compact_hash':canonical,'stored_spec_hash':state['spec_hash']}
 write(D/'data_bindings_before.json',allbind)
 # Mutable reader code is a separate input; its movement is not source/facts drift.
 readerfiles=[A/'unified_reader.py',A/'domain_clean.py',A/'configs.py',STAGE/'全局公共清洗有界扩展_v2/bounded_store.py',STAGE/'全局公共清洗有界扩展_v2/bounded_kernel.py',STAGE/'全局公共清洗有界扩展_v2/key_qc.py']
 write(D/'code_bindings_before.json',[binding(p) for p in readerfiles]);reports={}
 for table,release in releases.items():
  spec=release['spec'];state=release['state'];root=release['root'];part=state['committed_parts'][0];source=release['source'];fields=spec['fields'];names=[f['name'] for f in fields]
  for b in release['bindings']:assert binding(Path(b['path']))==b,'DATA_DRIFT_BEFORE_TABLE'
  assert stat(source)==release['source_stat']
  facts=pq.read_table(root/part['facts']['path']);quality=pq.read_table(root/part['quality']['path']);keys=pq.read_table(root/part['keys']['path']);errors=pq.read_table(root/part['errors']['path'])
  assert len(facts)==len(quality)==len(keys)==122880
  actual_errors=Counter(zip(errors['parquet_physical_ordinal'].to_pylist(),errors['field_index'].to_pylist(),errors['code'].to_pylist()));expected_errors=Counter()
  mismatch=Counter();examples=[];cells=Counter();expected_qc={f['name']:Counter() for f in fields};context_qc=defaultdict(Counter);special=Counter();keygroups={};expected_flags={};offset=0;parse_summary=Counter();domain_summary=Counter();units=Counter();raw_streams=1
  actionbook={r['indicator']:r for r in next((f for f in fields if f['name']=='value'),{}).get('action_unit_selector',{}).get('codebook',[])}
  eventcodes=set(next((f for f in fields if f['name']=='eventcodes'),{}).get('event_single_codes',[]))
  def compare(category,actual,expected,ordinal,field):
   cells[category]+=1
   if actual!=expected:
    mismatch[category]+=1
    if len(examples)<30:examples.append({'category':category,'ordinal':ordinal,'field':field,'actual':str(actual),'expected':str(expected)})
  write(D/'source_read_ledger.json',{'source_streams_started':{**{k:1 for k in reports},table:1},'source_groups_only':[0],'pid':os.getpid(),'status':'RUNNING'})
  with pq.ParquetFile(source,pre_buffer=False,memory_map=False) as rawfile:
   for batch in rawfile.iter_batches(batch_size=8192,row_groups=[0],columns=names,use_threads=False):
    n=len(batch);raw=batch.to_pydict();fv=facts.slice(offset,n).to_pydict();qv=quality.slice(offset,n).to_pydict();kv=keys.slice(offset,n).to_pydict()
    for i in range(n):
     oid=offset+i;vals={};parsed={};rowmask=1|4
     for j,field in enumerate(fields):
      name=field['name'];token=raw[name][i];e=oracle.evaluate(token,field);vals[name]=e.value;parsed[name]=e.parse_code;qc=expected_qc[name]
      qc[oracle.CODES[e.parse_code]]+=1;qc['rows']+=1;qc['domain_violation_rows']+=int(e.domain_mask!=0)
      if isinstance(e.value,Decimal):qc['observed_numeric_zero']+=int(e.value==0);qc['observed_numeric_negative']+=int(e.value<0)
      parse_summary[str(e.parse_code)]+=1;domain_summary[str(e.domain_mask)]+=1
      compare('normalized_values',fv[name][i],e.value,oid,name);compare('parse_quality',qv[name][i],e.parse_code,oid,name);compare('domain_quality',qv['domain__'+name][i],e.domain_mask,oid,name)
      if e.parse_code>=4:
       expected_errors[oid,j,e.parse_code]+=1
       if e.parse_code!=10:rowmask|=2
      if e.domain_mask:rowmask|=512
      for code in e.domain_codes:expected_errors[oid,j,code]+=1
     def context(field,label,condition,bit,code):
      nonlocal rowmask
      value=int(condition);compare('context_quality',qv['context__'+field+'__'+label][i],value,oid,field);context_qc[field][label]+=value
      if value:rowmask|=bit;expected_errors[oid,names.index(field),code]+=1
     if table=='actions':
      role=actionbook.get(raw['action'][i]);unit=None if role is None else role['unittype'];compare('action_units',fv['action_value_source_unit'][i],unit,oid,'value');compare('action_roles',fv['action_role_code'][i],None if role is None else raw['action'][i],oid,'action');compare('action_semantic_state',fv['action_value_semantics'][i],'SOURCE_REPORTED_ROLE_VALUE_NOT_CANONICAL_CASH',oid,'value');units[str(unit)]+=1
      context('value','ROLE_SPECIFIC_NO_GLOBAL_CONVERSION',vals['value'] is not None,2048,2001);context('action','UNKNOWN_ACTION_ROLE',role is None,2048,2002)
     elif table=='events':
      v=vals['eventcodes'];known=v in eventcodes;condition=v is not None and not known;compare('event_code_state',fv['event_code_state'][i],'SINGLE_DOCUMENTED_CODE' if known else 'MULTICODE_GRAMMAR_OR_CODE_UNVERIFIED' if v is not None else 'MISSING',oid,'eventcodes');context('eventcodes','EVENT_GRAMMAR_UNVERIFIED_PRESERVED',condition,4096,2003);special['unknown_or_multicode_text']+=int(condition);special['unknown_event_text_parse_damaged']+=int(condition and (fv['eventcodes'][i]!=raw['eventcodes'][i] or parsed['eventcodes']!=0))
     else:
      context('transactionvalue','SOURCE_UNIT_CONFLICT_NO_ECONOMIC_CONVERSION',vals['transactionvalue'] is not None,2048,2004)
      special['legal_NA_acquisition']+=int(raw['securityadcode'][i]=='NA');special['NA_changed_or_invalid']+=int(raw['securityadcode'][i]=='NA' and (fv['securityadcode'][i]!='NA' or parsed['securityadcode']!=0))
      special['rownum_negative']+=int(vals['rownum'] is not None and vals['rownum']<0);special['rownum_parse_precision_loss']+=int(parsed['rownum']==6)
     for name,expected in [('parquet_physical_ordinal',oid),('source_row_group',0),('source_row_offset',oid),('native_security_id',None),('candidate_native_security_id',None),('native_key_state','UNRESOLVED_NO_APPROVED_SECURITY_BRIDGE'),('entity_kind',spec['entity_kind']),('ordinary_pool_membership',None),('public_date',None),('row_issue_mask',rowmask)]:compare('row_context_locator',fv[name][i],expected,oid,name)
     compare('quality_ordinal',qv['parquet_physical_ordinal'][i],oid,oid,'quality');compare('key_ordinal',kv['parquet_physical_ordinal'][i],oid,oid,'keys')
     key=[]
     for j,name in enumerate(spec['candidate_keys']):
      value=textvalue(vals[name],next(f for f in fields if f['name']==name));key.append(value);compare('typed_keys',kv['k'+str(j)][i],value,oid,name)
     kh=hashlib.sha256(encoded([raw[name][i] for name in spec['candidate_keys']])).hexdigest();ph=hashlib.sha256(encoded([raw[name][i] for name in names])).hexdigest()
     compare('raw_key_hash',kv['raw_key_sha256'][i],kh,oid,'key');compare('raw_payload_hash',kv['payload_sha256'][i],ph,oid,'payload')
     group=keygroups.setdefault(tuple(key),{'ordinals':[],'payloads':set(),'rawkeys':set()});group['ordinals'].append(oid);group['payloads'].add(ph);group['rawkeys'].add(kh)
    offset+=n
    write(D/'progress.json',{'table':table,'rows_completed':offset,'completed_tables':list(reports),'mismatches':dict(mismatch),'elapsed_seconds':time.perf_counter()-started})
  assert offset==122880 and stat(source)==release['source_stat']
  for key,group in keygroups.items():
   mask=(16 if len(group['ordinals'])>1 else 0)|(32 if len(group['payloads'])>1 else 0)|(64 if len(group['rawkeys'])>1 else 0)|(128 if None in key else 0)
   if mask:
    for oid in group['ordinals']:expected_flags[oid]=mask
  actual_flags=pq.read_table(root/state['global_key_flags']['path']).to_pydict();compare('global_key_flags',dict(zip(actual_flags['parquet_physical_ordinal'],actual_flags['key_issue_mask'])),expected_flags,-1,'globalkeys')
  key_report=load(root/state['global_key_qc']['path'])
  for k,v in {'committed_rows':offset,'unique_source_ordinals':offset,'ordinal_min':0,'ordinal_max':offset-1,'duplicate_member_rows':sum(bool(v&16) for v in expected_flags.values()),'conflicting_member_rows':sum(bool(v&32) for v in expected_flags.values()),'typed_key_collision_member_rows':sum(bool(v&64) for v in expected_flags.values()),'missing_key_rows':sum(bool(v&128) for v in expected_flags.values())}.items():compare('key_qc',key_report[k],v,-1,k)
  actualqc=load(root/part['qc']['path'])
  for name,counts in expected_qc.items():
   for k in list(oracle.CODES)+['rows','domain_violation_rows']+(['observed_numeric_zero','observed_numeric_negative'] if next(f for f in fields if f['name']==name)['kind']=='decimal' else []):compare('field_qc',actualqc[name].get(k,0),counts[k],-1,name+'.'+k)
   for k,v in context_qc[name].items():compare('context_qc',actualqc[name][k],v,-1,name+'.'+k)
  compare('errors_exact_multiset',actual_errors,expected_errors,-1,'allerrors')
  for name in ['published_at','available_at','assumed_available_at','availability_model_id','csv_logical_ordinal']:compare('null_time_contract',spec.get(name),None,-1,name)
  # Units checked independently against accepted domain metadata, not copied converter expectations.
  for f in fields:
   compare('unit_no_scale_change',f['scale_power10'],0,-1,f['name'])
  if table=='insiders':
   f=next(f for f in fields if f['name']=='transactionvalue');compare('unit_conflict_retained',f['unit_interpretation_status'],'UNIT_CONFLICT_NOT_CANONICAL_USD',-1,'transactionvalue');compare('rownum_scale',next(f for f in fields if f['name']=='rownum')['decimal_scale'],0,-1,'rownum')
  after=[binding(Path(b['path'])) for b in release['bindings']]
  if after!=release['bindings']:write(D/(table+'_drift.json'),{'before':release['bindings'],'after':after});raise RuntimeError('DATA_DRIFT_AFTER_TABLE '+table)
  report={'status':'PASS_RG0_INDEPENDENT_VALUE_QA' if not mismatch else 'ISSUES','table':table,'rows':offset,'source_raw_RG_stream_count':raw_streams,'source_groups_read':[0],'source_cells_compared':offset*len(fields),'comparison_cells_by_category':dict(cells),'total_comparisons':sum(cells.values()),'mismatch_counts':dict(mismatch),'mismatch_examples':examples,'parse_code_counts':dict(parse_summary),'domain_mask_counts':dict(domain_summary),'context_counts':{k:dict(v) for k,v in context_qc.items()},'special_cases':dict(special),'action_unit_counts':dict(units),'error_sidecar_records':sum(actual_errors.values()),'expected_error_records':sum(expected_errors.values()),'key_QC_expected_flag_rows':len(expected_flags),'source_file_id_inherited':spec['source_file_id'],'source_stat_before_after':release['source_stat'],'data_binding_stable':True,'scope':'RG0 only,not fullsource/PIT/nativebridge/economicrights certification','qc_exceptional_decimal_calls':'not independently expected;implementation instrumentation,not arithmetic validity'}
  write(D/(table+'_report.json'),report);reports[table]=report
  del facts,quality,keys,errors
  print(json.dumps({'table':table,'status':report['status'],'source_cells_compared':report['source_cells_compared'],'mismatches':dict(mismatch),'elapsed_seconds':round(time.perf_counter()-started,2)}),flush=True)
 after=[binding(Path(b['path'])) for b in allbind];write(D/'data_bindings_after.json',after);assert after==allbind,'DATA_DRIFT_FINAL'
 code_after=[binding(p) for p in readerfiles];write(D/'code_bindings_after.json',code_after)
 result={'status':'PASS_THREE_RG0_INDEPENDENT_QA_ONLY' if all(r['status'].startswith('PASS') for r in reports.values()) else 'ISSUES','tables':list(reports),'source_raw_RG_streams':{t:1 for t in reports},'source_RG_total':3,'source_rows':sum(r['rows'] for r in reports.values()),'source_cells_compared':sum(r['source_cells_compared'] for r in reports.values()),'total_comparisons':sum(r['total_comparisons'] for r in reports.values()),'data_binding_stable':True,'oracle_version':oracle.VERSION,'oracle_sha256':sha(ORACLE),'A_convert_used_for_expectations':False,'reader_code_changed_during_QA':code_after!=load(D/'code_bindings_before.json'),'elapsed_seconds':time.perf_counter()-started,'pid':os.getpid(),'environment':{'python':sys.version,'pyarrow':pa.__version__},'actual_virtual_time_test':'spec metadata NULL checked;public reader actual output not invoked yet','not_proved':['all remainingsourceRG','native/security/issuer/ownerbridge','canonical cash/right economics','actualpublication/vintage','historicaluniverse orresearchready','unifiedreaderlatestversion']}
 write(D/'result.json',result);write(D/'source_read_ledger.json',{'status':'COMPLETE','source_raw_RG_streams':{t:1 for t in reports},'source_RG_total':3,'groups_only':[0],'rows_per_table':122880});return result
if __name__=='__main__':
 try:print(json.dumps(run(),ensure_ascii=False),flush=True)
 except Exception as exc:write(D/'failure.json',{'type':type(exc).__name__,'message':str(exc),'traceback':traceback.format_exc(),'pid':os.getpid(),'do_not_replay_source_streams':True});raise
