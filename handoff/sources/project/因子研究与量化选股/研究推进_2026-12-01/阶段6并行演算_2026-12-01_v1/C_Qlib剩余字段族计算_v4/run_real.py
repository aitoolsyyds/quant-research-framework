from pathlib import Path
from datetime import datetime,date,timezone
from collections import defaultdict,Counter
import json,sys,hashlib,csv,math,os,time,resource,tracemalloc,importlib.util
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from native_adapter import evaluate as native
from oracle import evaluate as reference
from stable_wvma import evaluate as stable_wvma,VERSION as WVMA_VERSION
H=Path(__file__).resolve().parent
FIELDS=['open','high','low','close','volume']
INPUT_COLUMNS=['session_date','calendar_bar_close_at','calendar_assumed_available_at','native_security_id','security_id',*FIELDS,'source_observation_present','parquet_physical_ordinal','origin','published_at','available_at','field_issue_mask','bar_close_at','assumed_available_at','source_snapshot_id',*[c for f in FIELDS for c in [f+'_purpose_quality_ready',f+'_usable']]]
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'],'BOUND_INPUT_CHANGED';return p

def prepare():
 for b in json.loads((H/'READY.json').read_text())['bindings'].values():checked(b)
 c=json.loads((H/'contract.json').read_text());r=json.loads(checked(c['receipt']).read_text());assert r['status']=='CONTROLLER_ACCEPT_SHARED_OHLCV_FIXED3_REAL_INPUT'and r['packet']==c['packet'];return c

def consumer_preflight(c):
 p=checked(c['guard']);s=importlib.util.spec_from_file_location('Q26_fixed_guard',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);g=m.Calculator();stage=g.policy['stage5'];decisions=[];families={v['source_id']:v['fields']for v in c['variants']}
 for sid,fields in families.items():
  for f in fields:
   role=f.split('.')[1];d=g.reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**g.reader.guard_identity(),binding={'fields':[f]},stage5_approval={k:stage['approval'][k]for k in ['path','sha256']});assert d.allowed;decisions.append({'source_id':sid,'role':role,'field':f,'code':d.code,'allowed':d.allowed})
 return g,decisions

def main():
 c=prepare();g,guards=consumer_preflight(c);cal=list(csv.DictReader(checked(c['calendar']).open()));dates=[x['session_date']for x in cal];assert len(dates)==253;unit={(x['native_security_id'],x['date']):x['known_ordinary_unit_ready']for x in json.loads(checked(c['unit_metadata']).read_text())}
 run=H/'runs/qlib26_fixed3_20201231_v4';run.mkdir(parents=True,exist_ok=False);log=(run/'run.log').open('a',buffering=1)
 def say(d):t=json.dumps(d,ensure_ascii=False,default=str,allow_nan=False);print(t,flush=True);log.write(t+'\n')
 say({'stage':'START','pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'families':26,'variants':318,'expected_outputs':954,'guards_before_body':len(guards),'original_quote_reads':0,'WVMA_lane':'explicit stable project, native retained'})
 (run/'started.json').write_text(json.dumps({'pid':os.getpid(),'argv':sys.argv,'READY_sha256':sha(H/'READY.json')},ensure_ascii=False,indent=2)+'\n')
 try:
  baseline=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();start=time.monotonic();checked(c['packet']);table=pq.ParquetFile(c['packet']['path']).read(columns=INPUT_COLUMNS,use_threads=False);assert table.num_rows==17367
  target_type=table.schema.field('session_date').type;table=table.filter(pc.and_(pc.greater_equal(table['session_date'],pa.scalar(datetime(2020,1,2),type=target_type)),pc.less_equal(table['session_date'],pa.scalar(datetime(2020,12,31),type=target_type))));rows=table.to_pylist();assert len(rows)==759;outputs=[];issues=[]
  for pid in c['native_ids']:
   rr=sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date']);assert[str(x['session_date'])[:10]for x in rr]==dates;inputs={f:[]for f in FIELDS};present=[];locator=[];unit_bad=0
   for i,r in enumerate(rr):
    day=dates[i];has=r['source_observation_present'];present.append(has);locator.append(r['parquet_physical_ordinal']);assert r['origin']=='REAL'and r['security_id']=='SHARADAR:'+str(pid)and r['published_at']is None and r['available_at']is None
    assert r['calendar_bar_close_at']==datetime.fromisoformat(cal[i]['calendar_bar_close_at'])and r['calendar_assumed_available_at']==datetime.fromisoformat(cal[i]['calendar_assumed_available_at'])
    if has:
     assert r['bar_close_at']==r['calendar_bar_close_at']and r['assumed_available_at']==r['calendar_assumed_available_at']and r['assumed_available_at']<=datetime.fromisoformat(c['signal'])and r['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot';mask=r['field_issue_mask'];assert type(mask)is int
    if not unit[pid,day]:unit_bad+=1
    for f,bit in zip(FIELDS,[0,1,2,3,4]):
     if not has:inputs[f].append(None);continue
     fm=256|512|(1<<bit)|(128 if f in ['open','high','low']else 0);ready=(mask&fm)==0;v=r[f];domain=type(v)in(int,float)and math.isfinite(v)and(v>=0 if f=='volume'else v>0);assert ready==r[f+'_purpose_quality_ready'];assert r[f+'_usable']==(ready and domain)
     inputs[f].append(float(v)if ready and domain and unit[pid,day]else None)
   for v in c['variants']:
    native_values,left=native(v['source_variant']['formula'],inputs);native_raw=native_values[-1];expected=reference(v['source_variant']['formula'],inputs)[-1]
    if v['source_id']=='QLIB::WVMA':primary=stable_wvma(inputs,v['source_variant']['parameter'])[-1];version=WVMA_VERSION
    else:primary=native_raw;version='QLIB_NATIVE_DEFAULT_2020_DECLARED_INPUT_PREFIX_v1'
    match=(primary is None)==(expected is None);diff=None if primary is None or expected is None else abs(primary-expected);ok=match and(diff is None or diff<=1e-12+1e-10*abs(expected))
    missing=sum(inputs[f.split('.')[1]][i]is None for f in v['fields']for i in range(max(0,len(dates)-left-1),len(dates)));arg_extrema_gap=v['source_id']in ['QLIB::IMAX','QLIB::IMIN','QLIB::IMXD']and missing>0
    out={'source_id':v['source_id'],'source_version':v['source_version'],'variant_key':v['variant_key'],'source_variant':v['source_variant'],'project_version':version,'origin':'REAL','native_security_id':pid,'security_id':'SHARADAR:'+str(pid),'period_id':'2020-12-31','signal_available_at':c['signal'],'input_frequency':'daily','score_frequency':'daily','raw':primary,'source_native_diagnostic':native_raw,'independent_expected':expected,'oracle_abs_diff':diff,'oracle_pass':ok,'value_status':'SOURCE_UNDEFINED_OR_MISSING'if primary is None else'FINITE_SOURCE_ARGEXTREMA_WITH_GAP_INTERPRETATION_HELD'if arg_extrema_gap else'FINITE_NUMERIC_CASE','declared_source_left_lookback':left,'declared_window_missing_field_cells':missing,'prefix_observed_rows':sum(present),'prefix_known_unit_not_ready':unit_bad,'endpoint_source_ordinal':locator[-1],'data_basis':'fixedsnapshot adjusted units; strictPIT notproven; not adopted score'};outputs.append(out)
    if not ok:issues.append(out)
   say({'stage':'NATIVE_COMPLETE','native':pid,'outputs':318,'observed_rows':sum(present),'issues_so_far':len(issues),'seconds':time.monotonic()-start})
  assert len(outputs)==954;_,python_peak=tracemalloc.get_traced_memory();tracemalloc.stop();peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;prepare();outtable=pa.Table.from_pylist(outputs);pq.write_table(outtable,run/'raw_outputs.parquet',compression='zstd');(run/'raw_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
  result={'status':'PASS_Q26_SCOPED_NUMERIC_PENDING_ROOT'if not issues else'ISSUES_PRESERVED_NO_TOLERANCE_CHANGE','outputs':954,'families':26,'variants':318,'issues':issues,'actual_pid':os.getpid(),'guard_decisions_before_body':guards,'source_packet_rows':17367,'input_grid_rows':759,'prefix_calendar_sessions':253,'total_peak_RSS':peak,'baseline_peak_RSS':baseline,'data_phase_python_peak':python_peak,'Arrow_current':pa.total_allocated_bytes(),'total_RSS_budget_pass':peak<=1024**3,'tracked_python_plus_output_below128MiB':python_peak+outtable.nbytes<=128*1024**2,'WVMA_project_outputs':sum(x['source_id']=='QLIB::WVMA'for x in outputs),'arg_extrema_finite_gap_held':sum(x['value_status']=='FINITE_SOURCE_ARGEXTREMA_WITH_GAP_INTERPRETATION_HELD'for x in outputs),'original_quote_reads':0,'labels_IC_backtest':0,'seconds':time.monotonic()-start};(run/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n');exitcode=0 if not issues and result['total_RSS_budget_pass']and result['tracked_python_plus_output_below128MiB']else 2;(run/'exit.json').write_text(json.dumps({'actual_exit':exitcode,'pid':os.getpid()})+'\n');say({'stage':'COMPLETE','outputs':954,'issues':len(issues),'RSS':peak,'python_peak':python_peak,'exit':exitcode})
 except BaseException as e:
  import traceback
  (run/'failure.txt').write_text(traceback.format_exc());(run/'exit.json').write_text(json.dumps({'actual_exit':1,'error':repr(e)})+'\n');say({'stage':'FAILED','error':repr(e)});raise
 finally:log.close()
 if exitcode:sys.exit(exitcode)
if __name__=='__main__':main()
