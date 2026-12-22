from pathlib import Path
from datetime import datetime,date,timezone
from collections import Counter
from fractions import Fraction
import json,sys,hashlib,os,csv,time,resource,tracemalloc,importlib.util,gc,math
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from operators import Production,IDS
from oracle import SourceASTOracle
H=Path(__file__).resolve().parent
FIELDS=['open','high','low','close','volume']
COLUMNS=['date','native_security_id','security_id',*FIELDS,'field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','origin','parquet_physical_ordinal',*[v for f in FIELDS for v in [f+'_purpose_quality_ready',f+'_finite_domain_ready']]]
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_FILE_CHANGED';return p

def prepare():
 for b in json.loads((H/'READY.json').read_text())['bindings'].values():checked(b)
 c=json.loads((H/'contract.json').read_text());receipt=json.loads(checked(c['cache_receipt']).read_text());assert receipt['status']=='CONTROLLER_ACCEPT_FULL_NAMESPACE2020_SHARED_QUOTE_CACHE';assert sha(checked(c['cache_delivery']))==receipt['manifest']['sha256'];delivery=json.loads(Path(c['cache_delivery']['path']).read_text());assert delivery['files']['input_manifest.json']['sha256']==c['cache_input_manifest']['sha256'];return c,json.loads(checked(c['cache_input_manifest']).read_text()),delivery

def main():
 cfg,manifest,delivery=prepare();gp=checked(cfg['v2_guard']);sp=importlib.util.spec_from_file_location('combo_guard',gp);g=importlib.util.module_from_spec(sp);sys.modules[sp.name]=g;sp.loader.exec_module(g);consumer=g.Calculator();stage=consumer.policy['stage5'];guards=[]
 role={'stocks.open':'O','stocks.high':'H','stocks.low':'L','stocks.close':'C','stocks.volume':'V'}
 for spec in cfg['specs']:
  for f in spec['required_fields']:
   d=consumer.reader.read_for_use(spec['source_id'],role[f],purpose='stage6_numeric_validation',**consumer.reader.guard_identity(),binding={'fields':[f]},stage5_approval={k:stage['approval'][k]for k in ['path','sha256']});assert d.allowed;guards.append({'source_id':spec['source_id'],'role':role[f],'field':f,'allowed':d.allowed,'code':d.code})
 schedule=json.loads(checked(cfg['pool_schedule']).read_text());dates=schedule['date_order'];pools=[schedule['pools'][d]['eligible_native_ids']for d in dates];union=set(p for pool in pools for p in pool);assert len(pools)==20 and len(pools[-1])==2590;expected033=json.loads((H.parent/'C_Formulaic033全池计算_v1/expected_pool.json').read_text())['native_ids'];assert pools[-1]==expected033
 unit_table=pq.ParquetFile(checked(cfg['input_unit_scaffold'])).read();unit_table=unit_table.filter(pc.is_in(unit_table['native_security_id'],value_set=pa.array(sorted(union),pa.int64())));units={};unit_reasons={};transition=set()
 for r in unit_table.to_pylist():
  key=r['native_security_id'],dates.index(r['date']);units[key]=r['common_input_unit_ready']
  if not r['common_input_unit_ready']:unit_reasons[key]=r['reason']
  if r['transition_adjacent_session_uncertainty']:transition.add(key)
 assert len(units)==len(union)*20
 current_metadata={r['permaticker']:r for r in pq.ParquetFile(checked(schedule['pools'][dates[-1]]['metadata'])).read().to_pylist()}
 calendar={r['session_date']:r for r in csv.DictReader(checked(cfg['calendar']).open())};unitc=json.loads(checked(cfg['cache_unit_contract']).read_text());datevals=pa.array([date.fromisoformat(d)for d in dates]);nativevals=pa.array(sorted(union),pa.int64());index={date.fromisoformat(d):i for i,d in enumerate(dates)}
 run=H/'runs/five_ts_fullpool_20201231_v3';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def say(d):t=json.dumps(d,ensure_ascii=False,default=str,allow_nan=False);print(t,flush=True);log.write(t+'\n')
 say({'stage':'START','pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'source_ids':cfg['source_ids'],'current_pool':2590,'historical_union':len(union),'historical_pools':[len(x)for x in pools],'guards_before_body':len(guards),'original_quote_reads':0});(run/'started.json').write_text(json.dumps({'pid':os.getpid(),'argv':sys.argv,'READY_sha256':sha(H/'READY.json')},ensure_ascii=False,indent=2)+'\n')
 try:
  pa.set_cpu_count(2);pa.set_io_thread_count(2);gc.collect();baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();data={};locators={};decoded=0;input_stats=[];selected=0;t0=time.monotonic()
  for part in manifest['parts']:
   p=Path(part['path']);st=p.stat();assert st.st_size==part['bytes']and sha(p)==part['sha256'];rel=str(p.relative_to(Path(cfg['cache_root'])));assert delivery['files'][rel]['sha256']==part['sha256'];input_stats.append({'path':str(p),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':part['sha256']});f=pq.ParquetFile(p,memory_map=False,pre_buffer=False);names=f.schema_arrow.names;groups=[]
   for rg in range(f.metadata.num_row_groups):
    s=f.metadata.row_group(rg).column(names.index('date')).statistics
    if s and s.has_min_max and(s.max<date.fromisoformat(dates[0])or s.min>date(2020,12,31)):continue
    groups.append(rg)
   for batch in f.iter_batches(columns=COLUMNS,row_groups=groups,batch_size=8192,use_threads=False):
    decoded+=len(batch);t=pa.Table.from_batches([batch]);t=t.filter(pc.and_(pc.is_in(t['date'],value_set=datevals),pc.is_in(t['native_security_id'],value_set=nativevals)))
    for r in t.to_pylist():
     pid=r['native_security_id'];di=index[r['date']];key=pid,di;assert key not in data and r['security_id']=='SHARADAR:'+str(pid)and r['origin']=='REAL';assert r['source_snapshot_id']==manifest['source_snapshot_id']and r['source_file_id']==manifest['source_file_id']and r['unit_version']==unitc['unit_version'];assert r['published_at']is None and r['available_at']is None
     clock=calendar[dates[di]];assert r['bar_close_at']==datetime.fromisoformat(clock['close'])and r['assumed_available_at']==datetime.fromisoformat(clock['assumed_available_at'])and r['assumed_available_at']<=datetime.fromisoformat(cfg['time_policy']['signal']);mask=r['field_issue_mask'];values=[]
     for field,bit in zip(FIELDS,[0,1,2,3,4]):
      fm=256|512|(1<<bit)|(128 if field in ['open','high','low']else 0);ready=(mask&fm)==0;v=r[field];domain=type(v)in(int,float)and math.isfinite(v)and(v>=0 if field=='volume'else v>0);assert ready==r[field+'_purpose_quality_ready']and domain==r[field+'_finite_domain_ready'];values.append(v if ready and domain else None)
     data[key]=tuple(values);locators[key]=r['parquet_physical_ordinal'];selected+=1
  say({'stage':'CACHE_READ_COMPLETE','cache_rows_decoded':decoded,'needed_observations':selected,'dynamic_union':len(union),'seconds':time.monotonic()-t0})
  prod=Production(data,pools,units);actual=prod.compute(19);node_stats=[x|{'source_date':dates[x['date_index']]}for x in prod.node_stats];del prod;gc.collect();say({'stage':'PRODUCTION_COMPLETE','formula_count':5,'current_keys_each':2590,'rank_nodes':len(node_stats)})
  oracle=SourceASTOracle(data,pools,units);expected=oracle.compute(cfg['specs'],19);oracle_stats=oracle.node_stats;issues=[];outputs=[];factor_counts={};tol=cfg['operator_profile']['tol']
  def invalid_reasons(sid,pid):
   days=list(range(20-cfg['local_windows'][sid],20))if sid!='053'else[10,19]
   fields=[x.split('.')[-1]for x in next(s for s in cfg['specs']if s['source_id'].endswith(':'+sid))['required_fields']]
   reasons=[]
   if any(not units[pid,k]for k in days):reasons.append('KNOWN_UNIT_OR_PRECOMMON_SEPARATION_IN_REQUIRED_WINDOW')
   if any((pid,k)not in data for k in days):reasons.append('REQUIRED_OBSERVATION_MISSING')
   if any((pid,k)in data and data[pid,k][FIELDS.index(f)]is None for k in days for f in fields):reasons.append('REQUIRED_FIELD_QUALITY_OR_DOMAIN_INVALID')
   if not reasons:reasons.append('ZERO_VARIANCE_CORRELATION'if sid in ['006','026']else'ZERO_DENOMINATOR')
   return reasons
  specmap={s['source_id'].split(':')[-1]:s for s in cfg['specs']}
  for sid in IDS:
   values=actual[sid];counts=Counter();n_valid=sum(x is not None for x in values.values())
   for pid in pools[-1]:
    a=values[pid];b=expected[sid][pid];af=None if a is None else float(a);bf=None if b is None else float(b);match=(af is None)==(bf is None);diff=None if af is None or bf is None else abs(af-bf);ok=match and(diff is None or diff<=tol['atol']+tol['rtol']*abs(bf))
    if not ok:issues.append({'source_id':sid,'native':pid,'actual':af,'expected':bf,'diff':diff})
    reasons=[]if af is not None else invalid_reasons(sid,pid);counts.update(reasons);meta=current_metadata[pid]
    outputs.append({'source_id':'FORMULAIC101:'+sid,'source_version':specmap[sid]['source_version'],'project_version':cfg['operator_profile']['version'],'native_security_id':pid,'security_id':'SHARADAR:'+str(pid),'origin':'REAL','period_id':'2020-12-31','signal_available_at':cfg['time_policy']['signal'],'input_frequency':'daily','score_frequency':'daily','raw':af,'raw_exact_fraction':str(a)if isinstance(a,Fraction)else None,'value_status':'VALID'if af is not None else'INVALID','invalid_reasons':reasons,'independent_expected':bf,'oracle_abs_diff':diff,'oracle_pass':ok,'full_denominator':2590,'valid_endpoint_denominator':n_valid,'paired_history':meta['venue_has_paired_history_events'],'transition_current':meta['transition_adjacent_session_uncertainty'],'dependency_transition_any':any((pid,k)in transition for k in range(20)),'strict_known_at_proven':False,'known_at_status':meta['known_at_status'],'endpoint_source_ordinal':locators.get((pid,19))})
   factor_counts['FORMULAIC101:'+sid]={'full_denominator':2590,'valid':sum(v is not None for v in values.values()),'invalid_reason_counts':dict(counts)};say({'stage':'FORMULA_COMPLETE','source_id':sid,**factor_counts['FORMULAIC101:'+sid]})
  assert len(outputs)==12950 and all(len({x['native_security_id']for x in outputs if x['source_id']==sid})==2590 for sid in cfg['source_ids'])
  # Full source-driven oracle and deterministic reversed pools, no chunk-local ranks.
  del oracle,expected;gc.collect();permuted=Production(data,[list(reversed(p))for p in pools],units).compute(19);assert actual==permuted;del permuted;gc.collect()
  tracked_now,tracked_peak=tracemalloc.get_traced_memory();tracemalloc.stop();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;prepare()
  for st in input_stats:
   s=Path(st['path']).stat();assert(s.st_size,s.st_mtime_ns)==(st['bytes'],st['mtime_ns'])
  table=pa.Table.from_pylist(outputs);pq.write_table(table,run/'raw_outputs.parquet',compression='zstd');(run/'raw_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n');(run/'rank_node_denominators.json').write_text(json.dumps({'production':node_stats,'independent_AST':oracle_stats},ensure_ascii=False,indent=2)+'\n')
  result={'status':'PASS5_SCOPED_PROJECT_CASES_PENDING_ROOT'if not issues else'ISSUES_PRESERVED','actual_pid':os.getpid(),'outputs':len(outputs),'factor_counts':factor_counts,'issues':issues,'independent_AST_comparisons':12950,'production_rank_nodes':len(node_stats),'historical_pools':[len(p)for p in pools],'historical_union':len(union),'known_unit_invalid_dependency_points':len(unit_reasons),'cache_rows_decoded':decoded,'selected_quote_observations':selected,'original_quote_reads':0,'actual_guard_decisions_before_read':guards,'full_reversed_pool_permutation_exact':True,'baseline_process_peak':baseline,'total_process_peak':peak,'data_phase_python_peak':tracked_peak,'Arrow_current':pa.total_allocated_bytes(),'process_budget_pass':peak<=1024**3,'tracked_python_plus_outputs_below128MiB':tracked_peak+table.nbytes<=128*1024**2,'elapsed_seconds':time.monotonic()-t0,'no_efficacy_labels_or_weights':True};(run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(run/'input_binding.json').write_text(json.dumps(input_stats,ensure_ascii=False,indent=2)+'\n');exitcode=0 if not issues and result['process_budget_pass']and result['tracked_python_plus_outputs_below128MiB']else 2;(run/'exit.json').write_text(json.dumps({'actual_exit':exitcode,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','outputs':12950,'issues':len(issues),'RSS':peak,'python_data_peak':tracked_peak,'exit':exitcode})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'pid':os.getpid(),'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
 if exitcode:sys.exit(exitcode)
if __name__=='__main__':main()
