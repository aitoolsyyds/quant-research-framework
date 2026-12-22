from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from decimal import Decimal
import json,sys,importlib.util,os,math,collections
import pyarrow.parquet as pq
from native import call
from math_oracle import answer
from stable_project import compute,source_recurrence
from dependencies import status,positions
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text())
def sha(p):
 import hashlib
 return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,d):(H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(H/'READY.json')['core_files'].items():
  assert(H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n
def scalar(v):return v if v is None or not isinstance(v,float)or math.isfinite(v)else str(v)
def match(v,d,name,integer):
 if integer:return Decimal(v)==d
 if not d.is_finite():return math.isnan(v)if d.is_nan()else math.isinf(v)and(v>0)==(d>0)
 if not math.isfinite(v):return False
 tol=Decimal('1e-10')+Decimal('1e-9')*abs(d)if name.startswith('linearreg')or name=='tsf'else Decimal('1e-12')+Decimal('1e-10')*abs(d)
 return abs(Decimal.from_float(float(v))-d)<=tol

def main():
 ready();c=load(H/'contract.json');assert not(H/'run_started.json').exists(),'no blindrerun';log=open(H/'run.log','x',buffering=1)
 def say(d):
  s=json.dumps(d,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha':sha(H/'READY.json'),'new_source_reads':0});say({'stage':'START','pid':os.getpid(),'functions':len(c['functions']),'source_reads':0})
 # Guard covers actual source roles before real packet body read; no inferred role.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('stage5_v3_guard',sd/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity();approval=load(H.parent/'A_共享价格计算组_v2/stage5_guard_binding.json')['stage5_approval'];approval={k:approval[k]for k in ['path','sha256']};guards=[]
 for sid,d in c['functions'].items():
  wanted={'stocks.'+f for f in d['fields']};covered=set()
  for b in d['input_bindings']:
   selected=sorted(wanted&set(b.get('actual_fields',[])))
   if not selected:continue
   kw=dict(purpose='stage6_numeric_validation',**identity,binding={'fields':selected},stage5_approval=approval);decision=reader.read_for_use(sid,b['input'],**kw);assert decision.allowed;covered.update(selected);guards.append({'source_id':sid,'role':b['input'],'fields':selected,'decision':asdict(decision)})
  assert covered==wanted,(sid,wanted-covered)
  neg=reader.check_use(sid,'__INVALID_SOURCE_ROLE',purpose='stage6_numeric_validation',**identity,binding={'fields':sorted(wanted)},stage5_approval=approval);assert not neg.allowed;guards.append({'source_id':sid,'negative':'wrongrole','decision':asdict(neg)})
 put('stage5_guard_actual.json',guards)
 for key in ['packet','input_acceptance','cache_READY']:
  b=c[key];assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 fields=['session_date','native_security_id','open','high','low','close','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','source_row_group','source_row_offset'];table=pq.read_table(c['packet']['path'],columns=fields);assert len(table)==17367;rows=table.to_pylist();score=datetime.fromisoformat(c['score_at']);results=[];deps=[]
 for pid in c['fixed_IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==5789 and str(seq[0]['session_date'])[:10]==c['strict_prefix_start'];assert str(seq[-1]['session_date'])[:10]==c['endpoint']
  for sid,d in c['functions'].items():
   n=d['name'];versions=[('SOURCE_PREFIX19971231_NO_RESET_v1',seq),('PROJECT_STATE_SEED20180102_DAILY_v1',[r for r in seq if str(r['session_date'])[:10]>='2018-01-02'])]if d['category']=='STRICT_PREFIX_STATE'else[(d['project_version']or'SOURCE_DEFAULT_FINITE_WINDOW_v1',seq[-d['container_bars']:])]
   for ver,window in versions:
    if ver=='PROJECT_STATE_SEED20180102_DAILY_v1':assert len(window)==756
    state=status(d,window,score);native=project=None;comparison={};leaf=positions(d,len(window));maxclock=max((window[i]['assumed_available_at']for f,idxs in leaf.items()for i in idxs if window[i]['assumed_available_at']is not None),default=None)
    if state=='VALID':
     # None in ABI-only non-leaves remains NaN, not filled market data.
     cols={f:[float(r[f])if r[f]is not None else float('nan')for r in window]for f in d['fields']};beg,ys=call(sid,cols);assert beg==d['source_lookback'];native=[a[-1]for a in ys.values()];exact=answer(n,cols,d['parameters']);nativepass=all(match(v,x,n,d['output_integer'])for v,x in zip(native,exact));comparison={'oracle_Decimal80':[str(x)for x in exact],'native_math_pass':nativepass,'native_abs_errors':[str(abs(Decimal.from_float(float(v))-x))if math.isfinite(v)and x.is_finite()else None for v,x in zip(native,exact)]}
     if d['category']=='STRICT_PREFIX_STATE':
      reference=source_recurrence(n,cols,d['parameters']);sourceout=next(iter(ys.values()));exactorder=len(reference)==len(sourceout)and all(a==b or(math.isnan(a)and math.isnan(b))for a,b in zip(reference,sourceout));assert exactorder;comparison['binary64_source_order_all_outputs_exact']=True;comparison['source_outputs_compared']=len(sourceout)
     if d['category']=='STABLE_MATH_PROJECT':
      project=compute(n,cols,d['parameters']);projectpass=all(match(v,x,n,False)for v,x in zip(project,exact));assert projectpass;comparison['project_math_pass']=True
     elif not nativepass:state='SOURCE_MATHEMATICAL_LIMIT_REAL_CASE'
    missing=sum(not r['source_observation_present']for r in window);record={'source_id':sid,'source_version':d['source_version'],'execution_version':ver,'parameters':d['parameters'],'native_security_id':pid,'endpoint':c['endpoint'],'score_at':c['score_at'],'input_start':str(window[0]['session_date'])[:10],'window_container_rows':len(window),'value_status':state,'native_raw':None if native is None else list(map(scalar,native)),'stable_project_raw':None if project is None else list(map(scalar,project)),'outputs':d['outputs'],'units':d['units'],'comparison':comparison,'missing_source_container_rows':missing,'max_dependency_assumed_available':maxclock,'actual_published_at':None,'actual_available_at':None,'packet_sha':c['packet']['sha256'],'same_formula_stable_lane':d['category']=='STABLE_MATH_PROJECT','source_lane_diagnostic_retained':True,'direction':None,'score':None,'labels':None};results.append(record)
    deps.append({'source_id':sid,'native_security_id':pid,'execution_version':ver,'required_leaf_positions':leaf,'rows':[{'session':r['session_date'],'present':r['source_observation_present'],'ordinal':r['parquet_physical_ordinal'],'row_group':r['source_row_group'],'row_offset':r['source_row_offset'],'mask':r['field_issue_mask'],'assumed_available_at':r['assumed_available_at']}for r in window]});say({'stage':'CASE_COMPLETE','source_id':sid,'version':ver,'id':pid,'status':state,'native_raw':record['native_raw'],'project_raw':record['stable_project_raw']})
 ready();assert sha(c['packet']['path'])==c['packet']['sha256'];put('raw_results.json',results);put('dependency_windows.json',deps);counts=dict(collections.Counter(r['value_status']for r in results));put('run_result.json',{'status':'EXECUTOR_REAL_FIXEDCASE_COMPLETE_PENDING_CONTROLLER','pid':os.getpid(),'actual_exit':0,'rows':len(results),'counts':counts,'source_IDs':len(c['functions']),'new_source_table_reads':0,'cached_grid_rows_read':len(table),'complete_source_families':0,'controller_acceptance':None});say({'stage':'COMPLETE','counts':counts,'rows':len(results)});log.close()
if __name__=='__main__':main()
