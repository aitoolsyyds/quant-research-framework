from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
import json,hashlib,sys,importlib.util,os,collections,math
import pyarrow.parquet as pq
from native import call
from predicate_oracle import answer
from rickshaw_project import evaluate,VERSION,PROFILE
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(H/'READY.json')['core_files'].items():assert(H/n).stat().st_size==b['bytes']and sha(H/n)==b['sha256'],n

def main():
 ready();c=load(H/'contract.json');assert not(H/'run_started.json').exists(),'no blindrealrerun';log=open(H/'run.log','x',buffering=1)
 def say(x):
  s=json.dumps(x,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha':sha(H/'READY.json'),'source_body_reads':0});say({'stage':'START','pid':os.getpid(),'source_functions':53,'new_source_reads':0})
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('candles53_stage5',sd/'reader.py');mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);reader=mod.Stage5Reader();ident=reader.guard_identity();ap=load(H.parent/'A_共享价格计算组_v2/stage5_guard_binding.json')['stage5_approval'];ap={k:ap[k]for k in ['path','sha256']};release=load(sd.parent/'B_阶段5用途消费门槛_v1/release_bindings.json');reg=load(release['inputs']['registry']['path']);reg=reg if isinstance(reg,list)else reg['records'];lookup={x['source_id']:x for x in reg};guard=[]
 for sid,d in c['functions'].items():
  wanted={'stocks.'+f for f in d['fields']};seen=set()
  for b in lookup[sid]['stage6_required_validation_conditions']['explicit_input_bindings']:
   fs=sorted(set(b.get('actual_fields',[]))&wanted)
   if not fs:continue
   decision=reader.read_for_use(sid,b['input'],purpose='stage6_numeric_validation',**ident,binding={'fields':fs},stage5_approval=ap);assert decision.allowed;seen.update(fs);guard.append({'source_id':sid,'role':b['input'],'fields':fs,'decision':asdict(decision)})
  assert seen==wanted
  for role,purpose in [('__INVALID_ROLE','stage6_numeric_validation'),('inPriceOHLC','stage8_effects')]:
   no=reader.check_use(sid,role,purpose=purpose,**ident,binding={'fields':sorted(wanted)},stage5_approval=ap);assert not no.allowed;guard.append({'source_id':sid,'negative':purpose+role,'decision':asdict(no)})
 put('stage5_guard_actual.json',guard)
 for k in ['input','input_acceptance']:
  b=c[k];assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 columns=['session_date','native_security_id','open','high','low','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal'];allrows=pq.read_table(c['input']['path'],columns=columns).to_pylist();assert len(allrows)==17367;score=datetime.fromisoformat(c['score_at']);results=[];deps=[]
 for pid in c['fixed_IDs']:
  seq=sorted([r for r in allrows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==5789
  for sid,d in c['functions'].items():
   w=seq[-d['container_bars']:];assert str(w[-1]['session_date'])[:10]==c['endpoint'];state='VALID';nval=qval=fl=None;project=None;trace=[]
   if any(not r['source_observation_present']for r in w):state='MISSING_REQUIRED_WINDOW'
   elif any(r[f]is None or not math.isfinite(r[f])or r[f]<=0 for r in w for f in d['fields']):state='NONFINITE_OR_NONPOSITIVE_REQUIRED_OHLC'
   elif any(r['field_issue_mask']is None or int(r['field_issue_mask'])&911 for r in w):state='OHLC_PURPOSE_MASK_REJECT'
   elif any(r['assumed_available_at']is None or r['assumed_available_at']>score for r in w):state='ASSUMED_TIME_UNAVAILABLE'
   elif any(r['published_at']is not None or r['available_at']is not None for r in w):raise AssertionError('actualNULL contract drift')
   if state=='VALID':
    arrays={f:[r[f]for r in w]for f in d['fields']};b,y=call(sid,arrays);assert b==d['lookback']and len(y)==1;nval=y[0];qval,trace=answer(sid,arrays,True,True);fl=answer(sid,arrays,False)
    if sid=='TALIB::CDLRICKSHAWMAN':
     project=evaluate(arrays);independent_decimal=evaluate(arrays,True);assert project['raw']==qval==independent_decimal['raw']and project['predicates']==independent_decimal['predicates']
    if nval!=qval:state='SOURCE_FLOAT_EXACT_MATH_BRANCH_DIFFERENCE'
    if nval!=fl:state='SOURCE_FRESH_BINARY64_PREDICATE_DIFFERENCE'
   result={'source_id':sid,'source_version':d['source_version'],'parameters':d['parameters'],'native_security_id':pid,'endpoint':c['endpoint'],'window_start':str(w[0]['session_date'])[:10],'container_rows':len(w),'source_lookback':d['lookback'],'status':state,'native_raw':nval,'project_exact':project,'project_constant_profile':PROFILE if project else None,'fresh_rational_predicate_raw':qval,'fresh_binary64_predicate_raw':fl,'integer_comparison':'exact','source_predicates_source_derived_not_independent_author_semantics':True,'oracle_window_average':'fresh; not copied native running totals','score_at':c['score_at'],'max_dependency_assumed_available':max((r['assumed_available_at']for r in w if r['assumed_available_at']is not None),default=None),'actual_published_at':None,'actual_available_at':None,'input_sha':c['input']['sha256'],'investment_direction':None,'score':None,'labels':None};results.append(result);deps.append({'source_id':sid,'native_security_id':pid,'window':[{'date':r['session_date'],'open':r['open'],'high':r['high'],'low':r['low'],'close':r['close'],'present':r['source_observation_present'],'ordinal':r['parquet_physical_ordinal'],'mask':r['field_issue_mask'],'assumed_available_at':r['assumed_available_at']}for r in w],'exact_branch_trace':trace});say({'stage':'RAW_COMPLETE','source_id':sid,'id':pid,'raw':nval,'status':state})
 ready();assert sha(c['input']['path'])==c['input']['sha256'];put('raw_results.json',results);put('dependency_windows.json',deps);counts=dict(collections.Counter(r['status']for r in results));put('run_result.json',{'status':'EXECUTOR_SCOPED_RAW_COMPLETE_PENDING_CONTROLLER','pid':os.getpid(),'actual_exit':0,'rows':len(results),'counts':counts,'nonzero_real':sum(r['native_raw']not in [None,0]for r in results),'source_functions':53,'new_source_body_reads':0,'cached_grid_rows_read':len(allrows),'complete_families':0,'controller_acceptance':None});say({'stage':'COMPLETE','rows':len(results),'counts':counts});log.close()
if __name__=='__main__':main()
