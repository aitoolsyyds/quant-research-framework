"""Targeted equality-oracle regression. Reads one accepted small cache, no source tables."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,importlib.util,os,time,resource,math,itertools
from decimal import Decimal,localcontext
from dataclasses import asdict
from datetime import datetime,timezone
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent;A=P/'A_剩余18与非close接口_v6';R=P.parents[1]
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def main():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text())
 for b in c['input_pins']+ready['core_files']:
  p=Path(b['path']);assert p.stat().st_size==b['bytes'] and sha(p)==b['sha256'],str(p)
 assert not(H/'started.json').exists(),'no blind rerun';t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'ready_sha256':sha(H/'READY.json')})
 say({'stage':'START','pid':os.getpid(),'target':c['source_id']})
 old=load('old_trend_oracle',A/'oracle.py');new=load('new_trend_oracle',H/'oracle_equality_v2.py');native=load('old_native_bridge',A/'native.py')
 # Execute the actual decision block extracted from each oracle, not a duplicate of its predicate.
 def block(module,env):
  text=Path(module.__file__).read_text();start=text.index('        if (sine>lead');end=text.index('        out.append((t,trendline',start)
  code='\n'.join(line[8:]for line in text[start:end].splitlines());v={'D':Decimal,**env};exec(compile(code,'<actual oracle mode block>','exec'),v);return v['trend'],v['days']
 fixtures=[]
 for sine,lead,olds,oldl in itertools.product([-1,0,1],repeat=4):
  for override in [False,True]:
   env={'sine':Decimal(sine),'lead':Decimal(lead),'olds':Decimal(olds),'oldl':Decimal(oldl),'days':10,'sp':Decimal(6),'phase':Decimal(0),'oldphase':Decimal(0),'trendline':Decimal(100),'sm':Decimal(102 if override else 100),'trend':1}
   crossing=(sine>lead and olds<=oldl)or(sine<lead and olds>=oldl);expect=1 if override else 0 if crossing else 1
   got,days=block(new,env);prior,_=block(old,env);assert got==expect
   fixtures.append({'inputs':env,'expected_source_mode':expect,'patched_mode':got,'old_mode':prior,'patched_days':days,'finaloverride':override,'kind':'manual state only, reachability not asserted'})
 assert any(r['old_mode']!=r['patched_mode']for r in fixtures)
 put('equality_boundary_tests.json',{'checks':fixtures,'passed':len(fixtures),'old_disagreements':sum(r['old_mode']!=r['patched_mode']for r in fixtures),'overrides_retained':True})
 say({'stage':'MANUAL_BOUNDARIES_COMPLETE','checks':len(fixtures)})
 # Preserve ordinary synthetic-path mismatches; this repair cannot certify phase-domain correctness.
 artificial=[]
 paths={'flat':[7.]*180,'ramp':[float(i+1)for i in range(180)],'alternating':[10.+(2 if i%2 else -1)for i in range(150)],'high_offset':[1e15+(i%17)*2+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)]}
 for name,x in paths.items():
  b,nv=native.call(c['source_id'],x);ob,ov=old.series('ht_trendmode',x,{},63,'STRICT_PREFIX_STATE');nb,v=new.series('ht_trendmode',x,{},63,'STRICT_PREFIX_STATE');assert b==ob==nb==63
  artificial.append({'fixture':name,'rows':len(x),'history':[{'input_ordinal':b+i,'native':a[0],'old_oracle80':str(z[0]),'patched_oracle80':str(q[0])}for i,(a,z,q)in enumerate(zip(nv,ov,v))],'old_source_failures':sum(a[0]!=int(z[0])for a,z in zip(nv,ov)),'patched_source_failures':sum(a[0]!=int(z[0])for a,z in zip(nv,v))})
  say({'stage':'ARTIFICIAL_PATH_COMPLETE','fixture':name,'failures':artificial[-1]['patched_source_failures']})
 put('artificial_path_diagnostics.json',artificial)
 # Real guard and immutable input pins precede payload decode.
 s5=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(s5));m=load('s5_trend_equality',s5/'reader.py');reader=m.Stage5Reader();ident=reader.guard_identity();ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':c['stage5_approval_sha256']};decision=reader.read_for_use(c['source_id'],'inReal',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=ap);assert decision.allowed;put('runtime_guard.json',asdict(decision));say({'stage':'REAL_GUARD_ALLOWED_BEFORE_DECODE'})
 pa.set_cpu_count(2);raw=Path(c['input']['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==c['input']['sha256'];tab=pq.read_table(pa.BufferReader(raw),columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']);rows=tab.to_pylist();assert len(rows)==17367
 checks=load('accepted_input_checks',P/'A_复合时序与Hilbert组件_v5/input_checks.py');score=datetime.fromisoformat(c['score_at']);results=[];hist=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date'])
  for cfg in c['state_starts']:
   w=[r for r in seq if str(r['session_date'])[:10]>=cfg['start']];state=checks.status(c['source'],w,score);rec={'source_id':c['source_id'],'native_security_id':pid,'execution_version':cfg['version'],'oracle_version':c['version'],'state':state,'rows':len(w),'native_raw':None,'patched_oracle80':None,'history_failure_count':None,'score_at':c['score_at'],'max_dependency_assumed_available':max(r['assumed_available_at']for r in w if r['assumed_available_at']is not None),'published_at':None,'available_at':None,'input_sha256':c['input']['sha256']}
   if state=='VALID':
    x=[r['close']for r in w];b,nv=native.call(c['source_id'],x);nb,v=new.series('ht_trendmode',x,{},63,'STRICT_PREFIX_STATE');assert b==nb==63 and len(nv)==len(v)==693
    fail=0
    for i,(a,z)in enumerate(zip(nv,v),b):
     assert z[0] in (Decimal(0),Decimal(1));same=a[0]==int(z[0]);fail+=not same;hist.append({'input_ordinal':i,'native_security_id':pid,'execution_version':cfg['version'],'native':a[0],'patched_oracle80':str(z[0]),'integer_exact_equal':same,'source_ordinal':w[i]['parquet_physical_ordinal'],'date':w[i]['session_date']})
    rec.update(native_raw=nv[-1],patched_oracle80=list(map(str,v[-1])),history_failure_count=fail);assert fail==0
   results.append(rec);say({'stage':'REAL_CASE_COMPLETE',**rec})
 put('raw_results.json',results);put('real_history.json',hist)
 assert len(results)==6 and sum(r['state']=='VALID'for r in results)==1
 for b in c['input_pins']:assert sha(b['path'])==b['sha256']
 usage=resource.getrusage(resource.RUSAGE_SELF);assert usage.ru_maxrss<=1024**3
 out={'actual_exit':0,'pid':os.getpid(),'manual_boundary_checks':len(fixtures),'real_configurations':6,'valid_real_configurations':1,'missing_prefix_configurations':5,'real_historical_integer_outputs':len(hist),'real_mismatches':sum(not h['integer_exact_equal']for h in hist),'artificial_path_failures_retained':{r['fixture']:r['patched_source_failures']for r in artificial},'new_source_table_reads':0,'accepted_cache_payload_bytes':len(raw),'decoded_arrow_bytes':tab.nbytes,'max_RSS_Darwin_bytes':usage.ru_maxrss,'elapsed_seconds':time.monotonic()-t0,'status':'EQUALITY_PATCH_VALIDATED_LIMITED_REAL_CASE_PENDING_CONTROLLER','controller_signoff':None,'full_phase_state_certification':False}
 put('run_result.json',out);say({'stage':'COMPLETE',**out});log.close()
if __name__=='__main__':main()
