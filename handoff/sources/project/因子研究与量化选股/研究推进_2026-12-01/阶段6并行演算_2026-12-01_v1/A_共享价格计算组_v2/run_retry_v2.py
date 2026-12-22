from pathlib import Path
from dataclasses import asdict
from decimal import Decimal
from datetime import datetime,timezone
import sys,json,hashlib,os,importlib.util,collections
import pyarrow.parquet as pq
from kernel import compute,usable_window,required_positions
from native import call
from oracle import answer
H=Path(__file__).resolve().parent;R=H.parents[2]
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,d):(H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready():
 for n,b in load(H/'READY.json')['core_files'].items():
  p=H/n;assert p.stat().st_size==b['bytes'] and sha(p)==b['sha256'],n
def main():
 ready();c=load(H/'contract.json');assert not(H/'run_started_v2.json').exists(),'no blindrerun'
 log=open(H/'run_v2.log','x',buffering=1)
 def say(x):
  s=json.dumps(x,ensure_ascii=False,default=str);print(s,flush=True);log.write(s+'\n')
 put('run_started_v2.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha':sha(H/'READY.json')})
 say({'stage':'START','pid':os.getpid(),'new_source_reads':0,'packet':c['packet']})
 for k in ['packet','input_receipt']:
  p=Path(c[k]['path']);assert p.stat().st_size==c[k]['bytes'] and sha(p)==c[k]['sha256']
 sys.modules.pop('kernel',None) # isolate local math module from frozen cleaning kernel import
 stage5=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(stage5));sp=importlib.util.spec_from_file_location('guard_shared17',stage5/'reader.py');mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);reader=mod.Stage5Reader();identity=reader.guard_identity();ap=load(H/'stage5_guard_binding.json')['stage5_approval'];ap={k:ap[k]for k in ['path','sha256']};checks=[]
 for sid in c['source_contracts']:
  kw=dict(purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.close']},stage5_approval=ap);d=reader.read_for_use(sid,'inReal',**kw);assert d.allowed;checks.append({'source_id':sid,'positive':asdict(d)})
  for role,change in [('nominal_price',{}),('inReal',{'binding':{'fields':['stocks.closeadj']}}),('inReal',{'purpose':'stage8_effects'})]:
   bad=kw|change;d=reader.check_use(sid,role,**bad);assert not d.allowed;checks.append({'source_id':sid,'negative_role':role,'code':d.code,'allowed':d.allowed})
 put('stage5_guard_actual.json',checks)
 cols=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','bar_close_at'];rows=pq.read_table(c['packet']['path'],columns=cols).to_pylist();assert len(rows)==2268;score=datetime.fromisoformat(c['score_at']);out=[];traces=[]
 for pid in c['IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==756 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for sid,d in c['source_contracts'].items():
   name=sid.split('::')[1];window=seq[-d['window_container_bars']:];status=usable_window(name,window,score);deps=[window[i]for i in required_positions(name,len(window))];raw=stable=None;comp={}
   if status=='VALID':
    x=[r['close']for r in window];start,values=call(name,x,d['parameters']);assert start==len(window)-1 and len(values)==1;raw=values[0];ref=answer(name,x,d['parameters']);stable=compute(name,x,d['parameters']);err=abs(Decimal.from_float(raw)-ref);limit=(Decimal('1e-10')+Decimal('1e-9')*abs(ref))if name.startswith('LINEARREG')or name=='TSF'else(Decimal('1e-12')+Decimal('1e-10')*abs(ref));passed=err<=limit
    comp={'exact_binary_operand_Fraction_Decimal80':str(ref),'native_abs_error':str(err),'limit_preregistered':str(limit),'math_pass':passed,'stable_candidate':stable,'stable_abs_error':str(abs(Decimal.from_float(stable)-ref)),'lane':'raw private pinnedC harness; stablecandidate diagnostic only'}
    if not passed:status='SOURCE_C_MATH_LIMIT_REAL_CASE'
   out.append({'source_id':sid,'source_version':c['source_commit'],'parameters':d['parameters'],'native_security_id':pid,'endpoint':c['endpoint'],'raw':raw,'status':status,'units_source':d['output_units'],'comparison':comp,'window_bars':len(window),'window_start':str(window[0]['session_date'])[:10],'required_leaves':len(deps),'score_at':c['score_at'],'max_dependency_assumed_available':max((r['assumed_available_at']for r in deps if r['assumed_available_at']is not None),default=None),'published_at':None,'available_at':None,'price_role':'inReal fixedsnapshot splitadjusted numeric only','input_sha':c['packet']['sha256'],'direction':None,'labels':None,'score':None})
   traces.append({'source_id':sid,'native_security_id':pid,'dependencies':[{'date':r['session_date'],'source_present':r['source_observation_present'],'close':r['close'],'field_issue_mask':r['field_issue_mask'],'source_ordinal':r['parquet_physical_ordinal'],'assumed_available_at':r['assumed_available_at']}for r in deps]})
   say({'stage':'RAW_COMPLETE','source_id':sid,'native_id':pid,'status':status,'raw':raw,'oracle_pass':comp.get('math_pass')})
 ready();assert sha(c['packet']['path'])==c['packet']['sha256'];put('raw_results.json',out);put('dependency_windows.json',traces);counts=dict(collections.Counter(r['status']for r in out));put('run_result.json',{'status':'EXECUTOR_FIXED_DEFAULT_3ID_RAW_COMPLETE_PENDING_CONTROLLER','pid':os.getpid(),'actual_exit':0,'rows':len(out),'counts':counts,'new_source_body_reads':0,'packet_rows':len(rows),'controller_acceptance':None,'whole_parameter_family_complete':False});say({'stage':'COMPLETE','counts':counts,'rows':len(out)});log.close()
if __name__=='__main__':main()
