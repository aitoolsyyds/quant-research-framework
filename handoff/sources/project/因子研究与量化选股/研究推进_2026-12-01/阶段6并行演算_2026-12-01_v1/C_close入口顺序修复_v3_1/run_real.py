"""Single bounded fixed3 existing close packet run. No new source scan or efficacy."""
from pathlib import Path
import sys,json,hashlib,os,datetime,resource,time,tracemalloc,csv,math
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq
V3=Path(__file__).resolve().parent.parent/'C_共享时序算子扩展_v3';sys.path.insert(0,str(V3))
from adapter import Calculator,ClosePacket,_REAL_VERIFIED_CAPABILITY
from oracle import qlib_scalar,formulaic_scalar
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def verify():
 ready=json.loads((H/'READY.json').read_text())
 for b in ready['core_files'].values():
  p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'READY_CHANGED'
 c=json.loads((H/'run_contract.json').read_text())
 for k in ['packet','calendar','input_receipt','memory_receipt','previous_result']:
  b=c[k];p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'INPUT_BINDING_CHANGED'
 ir=json.loads(Path(c['input_receipt']['path']).read_text());assert ir['status']=='CONTROLLER_ACCEPTED_RSI_REAL_INPUT'
 assert c['packet']['sha256']=='09db4ceb988c53786e79474619496f93e7ab46da95f44fab7917cfb11a1203da'
 return c
cfg=verify();run=H/'runs/close_fixed3_202012_v3_1';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
def say(d):text=json.dumps(d,ensure_ascii=False,default=str,allow_nan=False);print(text,flush=True);log.write(text+'\n')
start={'stage':'START','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'pid':os.getpid(),'argv':sys.argv,'source_origin':'REAL','new_source_reads':0};(run/'started.json').write_text(json.dumps(start)+'\n');say(start)
try:
 calc=Calculator();
 # Fix: all source roles/metadata are resolved before allocator baseline or packet IO.
 source_cfg=calc.v2.policy['stage5'];preflight=[]
 for sid in calc.contract['source_ids']:
  role='close'if sid.startswith('QLIB')else'C';decision=calc.v2.reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**calc.v2.reader.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={k:source_cfg['approval'][k]for k in ['path','sha256']});assert decision.allowed;preflight.append({'source_id':sid,'role':role,'allowed':decision.allowed,'code':decision.code})
 (run/'source_guards_before_read.json').write_text(json.dumps(preflight,ensure_ascii=False,indent=2)+'\n')
 disp=json.loads((H/'execution_disposition.json').read_text());held=set(disp['held_variant_keys']);baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();arrow_start=pa.total_allocated_bytes()
 with Path(cfg['calendar']['path']).open()as f:cal=list(csv.DictReader(f))
 dates=tuple(x['session_date']for x in cal);assert len(dates)==756 and dates==tuple(sorted(set(dates)))and dates[0]=='2018-01-02'and dates[-1]=='2020-12-31'
 pf=pq.ParquetFile(cfg['packet']['path']);table=pf.read(use_threads=False);assert table.num_rows==2268;table_bytes=table.nbytes;grid=table.to_pylist();outputs=[];issues=[];counts={'compared':0,'masks_match':0};tol=calc.contract['policy']['tolerance'];t0=time.monotonic()
 for native in [107345,108317,108939]:
  rr=sorted([x for x in grid if x['native_security_id']==native],key=lambda x:x['session_date']);assert tuple(str(x['session_date'])[:10]for x in rr)==dates
  assert all(x['origin']=='REAL'and x['published_at']is None and x['available_at']is None for x in rr)
  present=tuple(x['source_observation_present']for x in rr)
  for i,x in enumerate(rr):
   if present[i]:
    assert x['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot'and x['parquet_physical_ordinal']is not None
    assert calc.hh.aware(x['assumed_available_at'].isoformat())==calc.hh.aware(cal[i]['assumed_available_at'])
  packet=ClosePacket('REAL','SHARADAR:'+str(native),dates,tuple(x['close_at']for x in cal),tuple(x['assumed_available_at']for x in cal),tuple(x['close']for x in rr),present,tuple(x['field_issue_mask']for x in rr),tuple(x['parquet_physical_ordinal']for x in rr),'sharadar-full-history-2026-12-01-fixed-snapshot','legacy-first-strictly-next-XNAS-session-close-v1-assumption','USD/fixed-snapshot split-adjusted share')
  entries=[(v['source_id'],v['variant_key'],v['source_version'],v)for v in calc.contract['qlib_variants']if v['variant_key']not in held]+[(f['source_id'],'exact_AST',f['source_version'],f)for f in calc.contract['formulaic_specs']]
  for sid,key,version,v in entries:
   result,series,clean=calc.calculate(sid,key,version,packet,_real_capability=_REAL_VERIFIED_CAPABILITY)
   expected=qlib_scalar(v['source_variant'],clean,755)if sid.startswith('QLIB')else formulaic_scalar(v['exact_formula']['expression_tree'],clean,755)
   actual=result['raw'];match=(actual is None)==(expected is None);diff=None if actual is None or expected is None else abs(actual-expected);ok=match and(diff is None or diff<=tol['atol']+tol['rtol']*abs(expected));counts['compared']+=1;counts['masks_match']+=match
   result.update({'oracle_expected':expected,'oracle_abs_diff':diff,'oracle_pass':ok})
   if not ok:issues.append({'source_id':sid,'variant_key':key,'native':native,'actual':actual,'expected':expected,'diff':diff})
   outputs.append(result)
  say({'stage':'NATIVE_BATCH_COMPLETE','native':native,'outputs':len(entries),'elapsed_seconds':time.monotonic()-t0,'issues_so_far':len(issues)})
 current,tracked_peak=tracemalloc.get_traced_memory();tracemalloc.stop();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;verify()
 result={'status':'PASS_SCOPED_REAL_VALUES_PENDING_CONTROLLER'if not issues else'ISSUES_SCOPED_REAL_PRESERVED','outputs':outputs,'issues':issues,'counts':counts,'held_variants_not_run':sorted(held),'native_guards':calc.guard_decisions,'packet_rows':2268,'packet_bytes':Path(cfg['packet']['path']).stat().st_size,'arrow_table_nbytes':table_bytes,'arrow_active_allocated_bytes_delta':pa.total_allocated_bytes()-arrow_start,'python_tracemalloc_peak_increment_bytes':tracked_peak,'active_data_note':'tracked Python allocation plus Arrow payload measured; native expression buffers bounded by fixed756-series and cache cleared per variant; not all native allocator memory is measured by tracemalloc','baseline_peak_bytes':baseline,'total_peak_bytes':peak,'peak_increment_bytes':peak-baseline,'total_budget_pass':peak<=512*1024**2,'tracked_python_plus_arrow_below128MiB':tracked_peak+table_bytes<=128*1024**2,'new_source_reads':0,'elapsed_seconds':time.monotonic()-t0}
 old_result=json.loads(Path(cfg['previous_result']['path']).read_text());assert outputs==old_result['outputs'],'NEW_OLD_RAW_NULL_QUALITY_ORACLE_FIELDS_DRIFT'
 result['previous_outputs_exact_equal']=True;result['compared_previous_output_rows']=len(outputs);result['source_guards_before_read']=preflight
 (run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n');exitcode=0 if not issues and result['total_budget_pass']and result['tracked_python_plus_arrow_below128MiB']else 2
 say({'stage':'COMPLETE','outputs':len(outputs),'issues':len(issues),'held_variants':len(held),'total_peak_bytes':peak,'python_tracemalloc_peak':tracked_peak,'arrow_table_nbytes':table_bytes,'exit':exitcode,'previous_outputs_exact_equal':True});(run/'exit.json').write_text(json.dumps({'exit':exitcode,'pid':os.getpid()})+'\n')
except BaseException as e:
 import traceback
 (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'exit':1,'pid':os.getpid(),'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
finally:log.close()
if exitcode:sys.exit(exitcode)
