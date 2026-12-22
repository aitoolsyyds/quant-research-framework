"""One accepted-cache complete BAR_DATE pool numeric run, no source quotes or effects."""
from pathlib import Path
from datetime import datetime,date,timezone
from collections import Counter
import json,hashlib,sys,math,os,csv,resource,tracemalloc,time,importlib.util
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from rank_core import calculate,VERSION
from oracle import verify as independent_verify
H=Path(__file__).resolve().parent
COLUMNS=['date','native_security_id','security_id','open','close','field_issue_mask','open_purpose_quality_ready','close_purpose_quality_ready','open_finite_domain_ready','close_finite_domain_ready','bar_close_at','assumed_available_at','available_at','published_at','source_snapshot_id','source_file_id','parquet_physical_ordinal','source_row_group','source_row_offset','native_key_state','origin','availability_model_id','unit_version']
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_FILE_CHANGED '+str(p);return p

def validate_quote(row,snapshot,file_id,unit_version,model,bar_clock,available_clock,expected_ids):
 if set(row)!=set(COLUMNS):raise ValueError('EXACT_SOURCE_COLUMN_WHITELIST')
 pid=row['native_security_id'];sid=row['security_id']
 if type(pid)is not int or sid!='SHARADAR:'+str(pid)or sid not in expected_ids:raise ValueError('EXACT_NATIVE_CLASS')
 if row['date']!=date(2020,12,31)or row['bar_close_at']!=bar_clock or row['assumed_available_at']!=available_clock:raise ValueError('EXACT_BAR_AND_ASSUMED_CLOCK')
 if row['published_at']is not None or row['available_at']is not None:raise ValueError('ACTUAL_PUBLIC_CLOCK_UNKNOWN_NULL')
 if row['source_snapshot_id']!=snapshot or row['source_file_id']!=file_id or row['unit_version']!=unit_version or row['availability_model_id']!=model or row['origin']!='REAL':raise ValueError('SNAPSHOT_UNIT_MODEL_REAL')
 if type(row['parquet_physical_ordinal'])is not int or row['parquet_physical_ordinal']<0 or type(row['source_row_group'])is not int or type(row['source_row_offset'])is not int:raise ValueError('SOURCE_LOCATOR')
 mask=row['field_issue_mask']
 if type(mask)is not int or not 0<=mask<2**16:raise ValueError('FIELD_MASK_TYPE')
 ready={}
 for f,bits in [('open',897),('close',776)]:
  purpose=(mask&bits)==0;value=row[f];domain=type(value)in(int,float)and math.isfinite(value)and value>0
  if type(row[f+'_purpose_quality_ready'])is not bool or row[f+'_purpose_quality_ready']!=purpose or type(row[f+'_finite_domain_ready'])is not bool or row[f+'_finite_domain_ready']!=domain:raise ValueError('FIELD_QUALITY_CONTRACT')
  ready[f]=purpose and domain
 return bool(ready['open']and ready['close'])

def prepare():
 ready=json.loads((H/'READY.json').read_text())
 for b in ready['bindings'].values():checked(b)
 cfg=json.loads((H/'contract.json').read_text());receipt=json.loads(checked(cfg['formal_input_receipt']).read_text())
 if receipt['status']!='CONTROLLER_ACCEPT_FULL_NAMESPACE2020_SHARED_QUOTE_CACHE':raise ValueError('FORMAL_INPUT_ACCEPTANCE_REQUIRED')
 delivery_path=checked(cfg['cache_delivery']);assert sha(delivery_path)==receipt['manifest']['sha256'];delivery=json.loads(delivery_path.read_text());manifest_path=checked(cfg['cache_input_manifest']);assert delivery['files']['input_manifest.json']['sha256']==sha(manifest_path)
 manifest=json.loads(manifest_path.read_text());assert manifest['facts_rows']==1478286 and manifest['namespace_classes']==21052 and manifest['calendar_sessions']==253
 return cfg,manifest,delivery

def main():
 cfg,manifest,delivery=prepare()
 # Existing actual source-role consumer guard BEFORE any cached price hash/read.
 p=checked(cfg['guard_dispatcher']);spec=importlib.util.spec_from_file_location('033_pinned_guard_reuse',p);m=importlib.util.module_from_spec(spec);sys.modules[spec.name]=m;spec.loader.exec_module(m);consumer=m.Calculator();consumer._guard(consumer.request('FORMULAIC101:033'));assert len(consumer.decisions)==2
 expected=json.loads(checked(cfg['expected_pool']).read_text());ids=expected['expected_security_ids'];assert len(ids)==2590 and len(set(ids))==2590;expected_set=set(ids);pidset=pa.array(expected['native_ids'],pa.int64())
 pool_table=pq.ParquetFile(checked(cfg['pool_metadata'])).read();pool_meta={x['security_id']:x for x in pool_table.to_pylist()};assert set(pool_meta)==expected_set
 timeinfo=json.loads(checked(cfg['cache_unit_contract']).read_text());snapshot=manifest['source_snapshot_id'];file_id=manifest['source_file_id'];unit_version=timeinfo['unit_version'];model=timeinfo['availability_model_id'];bar=datetime.fromisoformat('2020-12-31T21:00:00+00:00');signal=datetime.fromisoformat('2021-01-04T21:00:00+00:00')
 run=H/'runs/formulaic033_bar20201231_fullpool_v1';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def event(d):s=json.dumps(d,ensure_ascii=False,default=str,allow_nan=False);print(s,flush=True);log.write(s+'\n')
 event({'stage':'START','pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'expected_pool':2590,'pool':'BAR_DATE_20201231','signal':signal.isoformat(),'source_id':'FORMULAIC101:033','project_version':VERSION,'actual_guard_before_read':consumer.decisions,'original_quote_reads':0})
 (run/'started.json').write_text(json.dumps({'pid':os.getpid(),'argv':sys.argv,'READY_sha256':sha(H/'READY.json')},ensure_ascii=False,indent=2)+'\n')
 try:
  pa.set_cpu_count(2);pa.set_io_thread_count(2);baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();byid={};input_stats=[];decoded=0;hashbytes=0;t0=time.monotonic()
  for i,part in enumerate(manifest['parts']):
   p=Path(part['path']);rel=str(p.relative_to(Path(receipt_root:=cfg['cache_root'])));bound=delivery['files'][rel];assert part['sha256']==bound['sha256']and part['bytes']==bound['bytes'];st=p.stat();assert st.st_size==part['bytes']and sha(p)==part['sha256'];hashbytes+=st.st_size;input_stats.append({'path':str(p),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':part['sha256']})
   f=pq.ParquetFile(p,memory_map=False,pre_buffer=False);names=f.schema_arrow.names;assert set(COLUMNS)<=set(names);groups=[]
   for rg in range(f.metadata.num_row_groups):
    s=f.metadata.row_group(rg).column(names.index('date')).statistics
    if s and s.has_min_max and(s.max<date(2020,12,31)or s.min>date(2020,12,31)):continue
    groups.append(rg)
   for batch in f.iter_batches(columns=COLUMNS,row_groups=groups,batch_size=8192,use_threads=False):
    decoded+=len(batch);t=pa.Table.from_batches([batch]);t=t.filter(pc.and_(pc.equal(t['date'],pa.scalar(date(2020,12,31))),pc.is_in(t['native_security_id'],value_set=pidset)))
    for row in t.to_pylist():
     sid=row['security_id'];valid=validate_quote(row,snapshot,file_id,unit_version,model,bar,signal,expected_set)
     if sid in byid:raise ValueError('DUPLICATE_NATIVE_DATE_IN_ACCEPTED_CACHE')
     byid[sid]=row|{'input_ready':valid}
   if(i+1)%16==0:event({'stage':'CACHE_PROGRESS','parts':i+1,'cache_rows_decoded':decoded,'matched_expected_observations':len(byid)})
  component_rows=[]
  for sid in ids:
   x=byid.get(sid);component_rows.append({'security_id':sid,'open':None if x is None else x['open'],'close':None if x is None else x['close'],'input_ready':False if x is None else x['input_ready'],'invalid_reason':'NO_BAR_DATE_OBSERVATION'if x is None else None if x['input_ready']else'OPEN_OR_CLOSE_QUALITY_DOMAIN_INVALID'})
  outputs=calculate(component_rows,ids);proof=independent_verify(component_rows,outputs);assert not proof['issues']
  assert outputs==calculate(list(reversed(component_rows)),ids)
  for chunk in [17,257]:
   joined=[]
   for start in range(0,len(component_rows),chunk):joined.extend(component_rows[start:start+chunk])
   assert calculate(joined,ids)==outputs
  final=[]
  for out in outputs:
   sid=out['security_id'];x=byid.get(sid);meta=pool_meta[sid]
   out.update({'source_id':'FORMULAIC101:033','source_version':cfg['source_version'],'origin':'REAL','native_security_id':int(sid.split(':')[1]),'period_id':'2020-12-31','input_frequency':'daily','score_frequency':'daily','signal_available_at':signal.isoformat(),'bar_pool_asof':bar.isoformat(),'source_observation_present':x is not None,'input_open':None if x is None else x['open'],'input_close':None if x is None else x['close'],'source_ordinal':None if x is None else x['parquet_physical_ordinal'],'source_row_group':None if x is None else x['source_row_group'],'source_row_offset':None if x is None else x['source_row_offset'],'field_issue_mask':None if x is None else x['field_issue_mask'],'venue_evidence_basis':meta['venue_evidence_basis'],'paired_history':meta['venue_has_paired_history_events'],'transition_adjacent_session_uncertainty':meta['transition_adjacent_session_uncertainty'],'known_at_status':meta['known_at_status'],'strict_known_at_proven':meta['strict_known_at_proven'],'eligibility_reason':meta['eligibility_reason']});final.append(out)
  assert len(final)==2590 and{r['security_id']for r in final}==expected_set
  current,python_peak=tracemalloc.get_traced_memory();tracemalloc.stop();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;prepare()
  for st in input_stats:
   s=Path(st['path']).stat();assert(s.st_size,s.st_mtime_ns)==(st['bytes'],st['mtime_ns'])
  table=pa.Table.from_pylist(final);pq.write_table(table,run/'raw_rank.parquet',compression='zstd');(run/'raw_rank.json').write_text(json.dumps(final,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
  result={'status':'PASS_COMPLETE2590_NUMERIC_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'expected_pool':2590,'observations_found':len(byid),'full_denominator':2590,'valid_denominator':proof['valid_denominator'],'invalid_reasons':dict(Counter(x['missing_reason']for x in final if x['value_status']!='VALID')),'oracle':proof,'permutation_exact':True,'chunks17_257_exact':True,'cache_parts':64,'cache_rows_decoded':decoded,'cache_part_hash_bytes':hashbytes,'old_source_quote_body_reads':0,'baseline_peak_bytes':baseline,'total_peak_bytes':peak,'data_phase_python_alloc_peak':python_peak,'Arrow_current_allocated':pa.total_allocated_bytes(),'RSS_budget_pass':peak<=1024**3,'tracked_data_budget_pass':python_peak+table.nbytes<=128*1024**2,'source_flags':{'paired':sum(x['paired_history']for x in final),'backcast':sum(not x['paired_history']for x in final),'transition_uncertainty':sum(x['transition_adjacent_session_uncertainty']for x in final),'strict_known_at_proven':False},'source_assumptions_retained':True,'project_precision':'exact ratio of observedbinary64 values; float display not tie key','source_value_role':'raw mathematical rank, not adopted score/weight','no_labels_or_effects':True,'elapsed_seconds':time.monotonic()-t0};assert result['RSS_budget_pass']and result['tracked_data_budget_pass']
  (run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(run/'input_binding.json').write_text(json.dumps(input_stats,ensure_ascii=False,indent=2)+'\n');(run/'exit.json').write_text(json.dumps({'actual_exit':0,'pid':os.getpid()})+'\n');event({'stage':'COMPLETE','full_pool':2590,'valid':proof['valid_denominator'],'invalid_reasons':result['invalid_reasons'],'pairwise_comparisons':proof['pairwise_comparisons'],'oracle_issues':0,'peak_RSS':peak,'data_phase_peak':python_peak,'exit':0})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'error':repr(e)})+'\n');event({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
if __name__=='__main__':main()
