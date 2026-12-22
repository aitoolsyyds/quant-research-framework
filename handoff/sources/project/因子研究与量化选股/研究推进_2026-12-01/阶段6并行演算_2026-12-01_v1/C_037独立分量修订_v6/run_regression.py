from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction
import json,hashlib,sys,os,time,gc,tracemalloc,resource,importlib.util,csv
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq
import components,reference
H=Path(__file__).resolve().parent

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_INPUT_CHANGED';return p

def main():
 ready=json.loads((H/'READY.json').read_text())
 for b in ready['bindings'].values():checked(b)
 cfg=json.loads((H/'contract.json').read_text());cp=json.loads(checked(cfg['checkpoint_contract']).read_text());assert cp['status']=='FROZEN_VALIDATED_BOUNDED_REVIEW_CHECKPOINT_AVAILABLE_FOR_C_NEW_REVISION'
 for value in cp['bindings'].values():
  if isinstance(value,dict)and set(['path','bytes','sha256'])<=set(value):checked(value)
 oldcfg=json.loads(checked(cp['bindings']['Ccontract']).read_text());assert oldcfg['cache_input_manifest']['sha256']==cp['bindings']['cache_input_manifest']['sha256'];receipt=json.loads(checked(oldcfg['cache_receipt']).read_text());assert receipt['status']=='CONTROLLER_ACCEPT_FULL_NAMESPACE2020_SHARED_QUOTE_CACHE';manifest=json.loads(checked(oldcfg['cache_input_manifest']).read_text());assert cp['source_snapshot_id']==manifest['source_snapshot_id']and cp['source_file_id']==manifest['source_file_id'];known={p['path']:p['sha256']for p in manifest['parts']};assert{p['path']:p['sha256']for p in cp['bindings']['cache_parts']}==known
 calendar=list(csv.DictReader(checked(cp['time']['calendar']).open()));assert cp['source_dates']==[r['session_date']for r in calendar]and len(calendar)==201 and cp['time']['score_at']==oldcfg['time_policy']['signal'];assert cp['time']['all_observed_bar_close_matches_calendar']and cp['time']['all_observed_assumed_available_matches_calendar']
 sp=importlib.util.spec_from_file_location('correct037_guard',checked(oldcfg['v2_guard']));g=importlib.util.module_from_spec(sp);sys.modules[sp.name]=g;sp.loader.exec_module(g);calc=g.Calculator();stage=calc.policy['stage5'];guards=[]
 for role,field in [('O','stocks.open'),('C','stocks.close')]:
  d=calc.reader.read_for_use('FORMULAIC101:037',role,purpose='stage6_numeric_validation',**calc.reader.guard_identity(),binding={'fields':[field]},stage5_approval={k:stage['approval'][k]for k in ['path','sha256']});assert d.allowed;guards.append({'role':role,'field':field,'allowed':True,'code':d.code})
 run=H/'runs/separate037_checkpoint_regression_v6';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def say(x):s=json.dumps(x,ensure_ascii=False,default=str,allow_nan=False);print(s,flush=True);log.write(s+'\n')
 (run/'started.json').write_text(json.dumps({'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'argv':sys.argv,'READY_sha256':sha(H/'READY.json')},ensure_ascii=False,indent=2)+'\n');say({'stage':'START','pid':os.getpid(),'guards_before_checkpoint':guards,'cache_body_reads':0,'original_quote_reads':0,'checkpoint_bytes':cp['checkpoint']['bytes']})
 try:
  gc.collect();baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();t0=time.monotonic();q=checked(cp['checkpoint']);stat=q.stat()
  with np.load(q,allow_pickle=False)as z:
   assert set(z.files)=={'O','CL','ordinal','units','pids'};arrays={k:z[k]for k in z.files}
  for desc in cp['fields']:
   a=arrays[desc['name']];assert list(a.shape)==desc['shape']and str(a.dtype)==desc['dtype']and a.nbytes==desc['array_bytes']
   if desc['finite_count']is not None:assert int(np.isfinite(a).sum())==desc['finite_count']
  o=arrays['O'];c=arrays['CL'];pids=arrays['pids'].tolist();ordinal=arrays['ordinal'];units=arrays['units'];assert pids==json.loads(checked(cp['bindings']['expected_pool']).read_text())['native_ids'];assert np.all(np.isnan(o[ordinal<0]))and np.all(np.isnan(c[ordinal<0]));assert np.all(np.isnan(o[~units]))and np.all(np.isnan(c[~units]))
  say({'stage':'CHECKPOINT_READ_COMPLETE','natives':len(pids),'matrix_bytes':sum(a.nbytes for a in arrays.values()),'O_current_missing':int((~np.isfinite(o[:,200])).sum())})
  actual=components.calculate(o,c,pids);expected=reference.calculate(o,c,pids);assert actual==expected,'INDEPENDENT_COMPONENT_KEY_RANK_OR_RAW_MISMATCH';old=json.loads(checked(cfg['old_outputs']).read_text());old={r['native_security_id']:r for r in old if r['source_id']=='FORMULAIC101:037'};assert set(old)==set(pids);outputs=[];diff=[]
  for i,p in enumerate(pids):
   v=actual['raw'][p];s=None if v is None else str(v);same=s==old[p]['raw_exact_fraction']
   if not same:diff.append({'native':p,'old':old[p]['raw_exact_fraction'],'new':s})
   outputs.append({'source_id':'FORMULAIC101:037','project_version':components.VERSION,'native_security_id':p,'security_id':'SHARADAR:'+str(p),'origin':'REAL','period_id':'2020-12-31','signal_available_at':cp['time']['score_at'],'raw':None if v is None else float(v),'raw_exact_fraction':s,'rank1':None if actual['rank1'][p]is None else str(actual['rank1'][p]),'rank2':None if actual['rank2'][p]is None else str(actual['rank2'][p]),'first_component_key':None if actual['first_keys'][p]is None else str(actual['first_keys'][p]),'second_component_key':None if actual['second_keys'][p]is None else str(actual['second_keys'][p]),'first_denominator':actual['first_denominator'],'second_denominator':actual['second_denominator'],'history_inputs_valid':bool(np.isfinite(o[i,:200]).all()and np.isfinite(c[i,:201]).all()),'current_inputs_valid':bool(np.isfinite(o[i,200])and np.isfinite(c[i,200])),'oracle_exact_pass':True,'old_real_value_unchanged':same,'value_status':'INVALID'if v is None else'VALID','endpoint_source_ordinal':None if ordinal[i,200]<0 else int(ordinal[i,200]),'checkpoint_detailed_raw_quality_mask_available':False,'actual_published_available':'NULL upstream verified, not cells stored in NPZ','strict_known_at_proven':False})
  assert len(outputs)==2590 and len({r['native_security_id']for r in outputs})==2590
  peak=tracemalloc.get_traced_memory()[1];tracemalloc.stop();rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert(q.stat().st_size,q.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns)
  for b in ready['bindings'].values():checked(b)
  table=pa.Table.from_pylist(outputs);pq.write_table(table,run/'raw_outputs.parquet',compression='zstd');(run/'raw_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n');result={'status':'PASS037_SEPARATE_DEPENDENCY_REGRESSION_PENDING_CONTROLLER'if not diff else'ISSUES_OLD_REAL_OUTPUT_CHANGED','outputs':2590,'valid':sum(x['raw']is not None for x in outputs),'NULL':sum(x['raw']is None for x in outputs),'rank1_N':actual['first_denominator'],'rank2_N':actual['second_denominator'],'independent_comparisons':2590,'independent_all_components_keys_and_ranks_equal':True,'old_real_differences':diff,'actual_pid':os.getpid(),'RSS':rss,'baseline_RSS':baseline,'python_data_peak':peak,'active_plus_outputs_below128MiB':peak+table.nbytes<=128*1024**2,'RSS_below1GiB':rss<=1024**3,'checkpoint_read_bytes':cp['checkpoint']['bytes'],'cache_body_reads':0,'original_source_reads':0,'elapsed_seconds':time.monotonic()-t0,'guard_before_checkpoint':guards,'detailed_raw_mask_limit':'checkpoint NaNs combine absent/domain/quality/unit; upstream accepted source-bound quality proof reused; no unsupported detailed reason reconstruction'};(run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');code=0 if not diff and result['active_plus_outputs_below128MiB']and result['RSS_below1GiB']else 2;(run/'exit.json').write_text(json.dumps({'actual_exit':code,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','old_real_differences':len(diff),'rank1_N':actual['first_denominator'],'rank2_N':actual['second_denominator'],'RSS':rss,'exit':code})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'pid':os.getpid(),'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
 if code:sys.exit(code)
if __name__=='__main__':main()
