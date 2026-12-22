from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
from dataclasses import asdict
import json,hashlib,sys,os,importlib.util,collections,math
import pyarrow.parquet as pq
from adapter import evaluate
from input_checks import status as input_status
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(H/'READY.json')['core_files'].items():assert(H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n

def enc(v):return v if v is None or math.isfinite(v)else str(v)
def equal(v,q,name):
 if q.is_nan():return math.isnan(v)
 if q.is_infinite():return math.isinf(v)and(v>0)==(q>0)
 if not math.isfinite(v):return False
 return abs(Decimal.from_float(v)-q)<=Decimal('1e-8'if name.startswith('ht_')else'1e-12')+Decimal('1e-9'if name.startswith('ht_')else'1e-10')*abs(q)
def compare_history(source,refs,begin,d):
 out=[]
 for i,(row,ref)in enumerate(zip(source,refs),begin):
  for j,(v,q)in enumerate(zip(row,ref)):
   if not equal(v,q,d['name']):out.append({'input_ordinal':i,'output':d['outputs'][j],'value':enc(v),'oracle80':str(q)})
 return out

def main():
 ready();c=load(H/'contract.json');assert not(H/'run_started.json').exists(),'no blindrun';log=open(H/'run.log','x',buffering=1)
 def say(x):
  s=json.dumps(x,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha':sha(H/'READY.json'),'new_source_body_reads':0});say({'stage':'START','pid':os.getpid(),'source_functions':37,'source_data_reads':0})
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('composite37_stage5guard',sd/'reader.py');mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);reader=mod.Stage5Reader();ident=reader.guard_identity();ap=load(H.parent/'A_共享价格计算组_v2/stage5_guard_binding.json')['stage5_approval'];ap={k:ap[k]for k in ['path','sha256']};guard=[]
 for sid,d in c['functions'].items():
  kw=dict(purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=ap);decision=reader.read_for_use(sid,'inReal',**kw);assert decision.allowed;guard.append({'source_id':sid,'positive':asdict(decision)})
  for role,change in [('nominal_price',{}),('inReal',{'binding':{'fields':['stocks.closeadj']}}),('inReal',{'purpose':'stage8_effects'})]:
   no=reader.check_use(sid,role,**(kw|change));assert not no.allowed;guard.append({'source_id':sid,'negative':role+str(change),'decision':asdict(no)})
 put('stage5_guard_actual.json',guard)
 for key in ['input','input_acceptance']:
  b=c[key];assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 fields=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal'];rows=pq.read_table(c['input']['path'],columns=fields).to_pylist();assert len(rows)==17367;score=datetime.fromisoformat(c['score_at']);out=[];source_limits=[];project_limits=[];unique_dep={};traces=[]
 for pid in c['fixed_IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==5789 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for sid,d in c['functions'].items():
   versions=[(v['version'],[r for r in seq if str(r['session_date'])[:10]>=v['start']])for v in c['state_starts']]if d['kind']=='STRICT_PREFIX_STATE'else[('SOURCE_FINITE_DEFAULT_WINDOW_v1',seq[-d['container_bars']:])]
   for ver,w in versions:
    if '20180102'in ver:assert len(w)==756
    state=input_status(d,w,score);native=project=None;reference=None;comparison={};project_version=None
    if state=='VALID':
     assert all(r['published_at']is None and r['available_at']is None for r in w);data=evaluate(sid,[r['close']for r in w]);source=data['source'];refs=data['reference80'];project_version=data['project_version'];native=source[-1];reference=[str(v)for v in refs[-1]];nend=all(equal(v,q,d['name'])for v,q in zip(native,refs[-1]));nl=compare_history(source,refs,data['source_begin'],d);comparison={'native_endpoint_math_pass':nend,'all_native_history_math_pass':not nl,'native_output_vectors':len(source),'native_history_failed_scalars':len(nl)}
     source_limits.extend({'source_id':sid,'native_security_id':pid,'execution_version':ver,**e}for e in nl)
     if data['project']is not None:
      project=data['project'][-1];proj_errors=compare_history(data['project'],refs,data['source_begin'],d);comparison['project_endpoint_math_pass']=all(equal(v,q,d['name'])for v,q in zip(project,refs[-1]));comparison['all_project_history_math_pass']=not proj_errors;comparison['project_history_failed_scalars']=len(proj_errors);assert project_version==c['stable_project_variants'][sid]['project_version'];project_limits.extend({'source_id':sid,'native_security_id':pid,'execution_version':ver,**e}for e in proj_errors)
     if not nend:state='SOURCE_ENDPOINT_MATH_LIMIT'
     elif nl:state='ENDPOINT_PASS_WITH_NATIVE_HISTORY_LIMITS'
     elif any(not math.isfinite(v)for v in native):state='DEFINED_SINGULAR_SOURCE_AND_MATH_OUTPUT'
    out.append({'source_id':sid,'source_version':d['source_version'],'execution_version':ver,'parameters':d['parameters'],'outputs':d['outputs'],'units':d['units'],'native_security_id':pid,'endpoint':c['endpoint'],'start':str(w[0]['session_date'])[:10],'container_rows':len(w),'structural_lookback':d['lookback'],'value_status':state,'native_raw':None if native is None else list(map(enc,native)),'oracle80':reference,'project_version':project_version,'project_raw':None if project is None else list(map(enc,project)),'comparison':comparison,'max_dependency_assumed_available':max((r['assumed_available_at']for r in w if r['assumed_available_at']is not None),default=None),'published_at':None,'available_at':None,'score_at':c['score_at'],'input_sha':c['input']['sha256'],'direction':None,'score':None,'labels':None})
    # Deduplicate immutable per-native rows. Per-case contiguous grid bounds retain exactwindow.
    key=(pid,str(w[0]['session_date'])[:10],str(w[-1]['session_date'])[:10]);unique_dep.setdefault(key,{'native_security_id':pid,'start':key[1],'end':key[2],'rows':[{'session':r['session_date'],'close':r['close'],'present':r['source_observation_present'],'ordinal':r['parquet_physical_ordinal'],'mask':r['field_issue_mask'],'assumed_available_at':r['assumed_available_at']}for r in w]});traces.append({'source_id':sid,'native_security_id':pid,'execution_version':ver,'dependency_key':list(key)});say({'stage':'CASE_COMPLETE','source_id':sid,'id':pid,'version':ver,'status':state,'native_raw':None if native is None else list(map(enc,native)),'project_raw':None if project is None else list(map(enc,project))})
 ready();assert sha(c['input']['path'])==c['input']['sha256'];put('raw_results.json',out);put('dependency_windows.json',{'shared_contiguous_windows':list(unique_dep.values()),'case_windows':traces});put('real_native_math_limits.json',source_limits);put('real_project_math_limits.json',project_limits);counts=dict(collections.Counter(r['value_status']for r in out));put('run_result.json',{'status':'EXECUTOR37_REAL_FIXEDCASE_COMPLETE_WITH_LOCAL_LIMITS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'rows':len(out),'counts':counts,'source_IDs':37,'project_versions':len(c['stable_project_variants']),'native_history_failure_scalars':len(source_limits),'project_history_failure_scalars':len(project_limits),'new_source_body_reads':0,'cached_grid_rows_read':17367,'full_families_complete':0,'controller_acceptance':None});say({'stage':'COMPLETE','rows':len(out),'counts':counts,'native_history_failed':len(source_limits),'project_history_failed':len(project_limits)});log.close()
if __name__=='__main__':main()
