import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,time,os,resource,importlib.util,math
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime,timezone
from dataclasses import asdict
import pyarrow as pa
import pyarrow.parquet as pq
_base=Path(__file__).resolve().parent.parent/'A_STC有理目标与分支证书_v11'
def _isolated(name,path):
 spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);sys.modules[name]=module;spec.loader.exec_module(module);return module
_k=_isolated('stc_rational_kernel_v11',_base/'kernel.py');_o=_isolated('stc_closedform_oracle_v11',_base/'oracle.py')
certified=_k.certified;exact_baseline=_k.exact_baseline;Bound=_k.Bound;VERSION=_k.VERSION;reference=_o.reference
H=Path(__file__).resolve().parent;P=H.parent;A=P/'A_剩余18与非close接口_v6';R=P.parents[1]
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def fstr(x):return hex(x.numerator)+'/'+hex(x.denominator)
def main():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text())
 for b in c['input_pins']+ready['core_files']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();start=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc),'ready_sha256':sha(H/'READY.json')});say({'stage':'START','pid':os.getpid(),'profile':VERSION})
 native=load('source_stc_native',A/'native.py')
 # Outward division and rounding checks against exact scalar fractions.
 checks=0
 for a in [F(0),F(1,3),F(100),F(2)**-300,F(123456789,99991)]:
  b=Bound.from_fraction(a);lo,hi=b.fractions();assert lo<=a<=hi;checks+=1
  for den in [F(1,7),F(3),F(1001,999)]:
   z=b.ratio100(Bound.from_fraction(den));l,u=z.fractions();assert l<=100*a/den<=u;checks+=1
 cases=[];fixtures={'ramp':[float(i+1)for i in range(180)],'flat':[7.]*180,'alternating':[10.+(i%2)*2 for i in range(100)],'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(100)],'tiny_units':[1e-20*(2+(i%7))for i in range(100)],'gapless_jump':[2. if i<60 else 200. for i in range(100)]}
 for name,x in fixtures.items():
  say({'stage':'FIXTURE_START','name':name,'rows':len(x)});t=time.monotonic();b,y=exact_baseline(x,seconds=15,progress=say);elapsed=time.monotonic()-t;ob,q=reference(x);assert b==ob and y==q
  z=certified(x);assert z['state']=='CERTIFIED';assert len(y)==len(z['outputs'])
  for v,box in zip(y,z['outputs']):l,u=box.fractions();assert l<=v<=u
  nb,nv=native.call(c['source_id'],x);assert nb==b
  if name=='ramp':assert set(z['macd'])=={F(27,2)}and set(y)=={F(0)}
  if name=='flat':assert set(z['macd'])=={F(0)}and set(y)=={F(0)}
  cases.append({'name':name,'rows':len(x),'exact_baseline_seconds':elapsed,'outputs':[{'input_ordinal':b+i,'exact':fstr(v),'independent_closed_form':fstr(q[i]),'enclosure':z['outputs'][i].record(),'native':nv[i][0]}for i,v in enumerate(y)],'source_native_vs_ideal_tolerance_failures':sum(abs(F(a[0])-v)>F(1,10**12)+F(1,10**10)*abs(v)for a,v in zip(nv,y)),'first_zero_range_holds':z['first_branches'].count('EXACT_ZERO_RANGE_HOLD'),'second_zero_range_holds':sum(r['branch']=='EXACT_ZERO_RANGE_HOLD'for r in z['certificates'])});say({'stage':'FIXTURE_COMPLETE','name':name,'exact_seconds':elapsed,'outputs':len(y)})
 put('artificial_exact_answers.json',cases);put('interval_scalar_tests.json',{'checks':checks,'passed':checks})
 # Real current guard before decoding the accepted small cache.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));m=load('stage5_stc',sd/'reader.py');reader=m.Stage5Reader();ident=reader.guard_identity();ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':c['stage5_approval_sha256']};d=reader.read_for_use(c['source_id'],'inReal',purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.close']},stage5_approval=ap);assert d.allowed;put('runtime_guard.json',asdict(d));say({'stage':'GUARD_ALLOWED_BEFORE_DECODE'})
 pa.set_cpu_count(2);raw=Path(c['input']['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==c['input']['sha256'];tab=pq.read_table(pa.BufferReader(raw),columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']);rows=tab.to_pylist();assert len(rows)==17367;gate=load('old_input_gate',P/'A_复合时序与Hilbert组件_v5/input_checks.py');score=datetime.fromisoformat(c['score_at']);results=[];hist=[];certificates=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date'])
  for cfg in c['state_starts']:
   w=[r for r in seq if str(r['session_date'])[:10]>=cfg['start']];state=gate.status(c['source'],w,score);rec={'source_id':c['source_id'],'project_version':VERSION,'execution_version':cfg['version'],'native_security_id':pid,'state':state,'rows':len(w),'raw':None,'native_SOURCE_DOUBLE':None,'output_enclosure':None,'published_at':None,'available_at':None,'score_at':c['score_at'],'input_sha256':c['input']['sha256']}
   if state=='VALID':
    x=[r['close']for r in w];z=certified(x,progress=say);assert z['state']=='CERTIFIED',z.get('unresolved_range');assert z['lookback']==67 and len(z['outputs'])==len(w)-67
    say({'stage':'REAL_CERTIFICATE_COMPLETE','outputs':len(z['outputs']),'next':'independent closed-form Decimal120 crosscheck'})
    ob,ref=reference(x,precision=120);nb,nv=native.call(c['source_id'],x);assert ob==nb==67
    for i,(box,r,n)in enumerate(zip(z['outputs'],ref,nv),67):
     l,u=box.fractions();mid=(l+u)/2;rawval=float(mid);err=max(abs(F(rawval)-l),abs(F(rawval)-u));tol=F(1,10**12)+F(1,10**10)*abs(mid);assert err<=tol
     # Decimal120 is separately implemented empirical validation; enclosure proof is in the rational kernel.
     dr=F(r);slack=F(1,10**100);assert l-slack<=dr<=u+slack,(i,float(l),float(dr),float(u))
     hist.append({'input_ordinal':i,'date':w[i]['session_date'],'source_ordinal':w[i]['parquet_physical_ordinal'],'project_raw':rawval,'enclosure':box.record(),'max_abs_error_bound':fstr(err),'independent_closedform_Decimal120':str(r),'native_SOURCE_DOUBLE':n[0],'native_vs_ideal_within_original_tolerance':abs(F(n[0])-dr)<=F(1,10**12)+F(1,10**10)*abs(dr),'assumed_available_at':w[i]['assumed_available_at']})
    certificates=z['certificates'];rec.update(raw=hist[-1]['project_raw'],native_SOURCE_DOUBLE=nv[-1][0],output_enclosure=hist[-1]['enclosure'],historical_outputs=len(hist),state='CERTIFIED_RATIONAL_TARGET',native_history_tolerance_failures=sum(not r['native_vs_ideal_within_original_tolerance']for r in hist),max_dependency_assumed_available=max(r['assumed_available_at']for r in w))
   results.append(rec);say({'stage':'REAL_CASE_COMPLETE',**rec})
 put('raw_results.json',results);put('real_history.json',hist);put('real_branch_certificates.json',certificates)
 for b in c['input_pins']:assert sha(b['path'])==b['sha256']
 u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3;out={'actual_exit':0,'pid':os.getpid(),'project_version':VERSION,'real_configurations':len(results),'certified_real_configurations':sum(r['state']=='CERTIFIED_RATIONAL_TARGET'for r in results),'missing_prefix_configurations':sum(r['state']=='MISSING_REQUIRED_PREFIX'for r in results),'certified_history_outputs':len(hist),'source_native_differences_retained':sum(not r['native_vs_ideal_within_original_tolerance']for r in hist),'elapsed_seconds':time.monotonic()-start,'RSS_Darwin_bytes':u.ru_maxrss,'source_table_body_reads':0,'accepted_small_cache_payload_reads':1,'cache_bytes':len(raw),'full_library_performance_validated':False,'controller_signoff':None};put('run_result.json',out);say({'stage':'COMPLETE',**out});log.close()
if __name__=='__main__':main()
