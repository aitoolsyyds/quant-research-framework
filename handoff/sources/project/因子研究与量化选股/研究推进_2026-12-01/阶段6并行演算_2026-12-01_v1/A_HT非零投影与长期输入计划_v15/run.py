import sys
sys.dont_write_bytecode=True
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import json,hashlib,time,os,resource,importlib.util,copy
from datetime import datetime,timezone
from dataclasses import asdict
from interval_dft import I,project,atan_ratio,pi_interval
import reference
H=Path(__file__).resolve().parent;P=H.parent;R=P.parents[1]
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def mod(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text())
 for b in c['input_pins']+ready['core_files']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put('started.json',{'PID':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc)});say({'stage':'START','PID':os.getpid()})
 domain=mod('v15_exact_domain',P/'A_HT精确投影定义域组件_v14/phase_domain.py')
 def check(window,n):
  w=tuple(window);z=project(w,n);s=z['sin_projection'];co=z['cos_projection'];sv=[F(v)-F(w[-j%n])for j,v in enumerate(w)];cv=[F(v)+F(w[-j%n])for j,v in enumerate(w)]
  sinezero=domain.certify(sv,n)['zero_exact'];coszero=domain.certify(cv,n)['zero_exact']
  if sinezero:s=I(0,0)
  if coszero:co=I(0,0)
  rs,rc=reference.project(w,n)
  for interval,value in [(s,rs),(co,rc)]:
   l,u=interval.fractions();assert l-F(1,10**100)<=F(value)<=u+F(1,10**100)
  record={'N':n,'sin_projection':s.record(),'cos_projection':co.record(),'sin_exact_zero':sinezero,'cos_exact_zero':coszero,'reference_sin120':str(rs),'reference_cos120':str(rc),'principal_atan_deg':None,'status':'PROJECTION_ONLY'}
  if sinezero and coszero:record['status']='PHASE_UNDEFINED_ZERO_PROJECTION'
  elif coszero:record['status']='EXACT_COS_ZERO_REQUIRES_PREVIOUS_PHASE_AND_SOURCE_BRANCH'
  elif co.lo<=0<=co.hi:record['status']='COS_SIGN_UNCERTIFIED_FIXED_BUDGET'
  else:
   a=atan_ratio(s,co);l,u=a.fractions();mid=(l+u)/2;raw=float(mid);err=max(abs(F(raw)-l),abs(F(raw)-u));assert err<=F(1,10**12)+F(1,10**10)*abs(mid)
   if sinezero:oracle=Decimal(0)
   else:
    with localcontext()as ctx:ctx.prec=120;oracle=reference.atan(rs/rc)*180/reference.pi()
   assert l-F(1,10**90)<=F(oracle)<=u+F(1,10**90)
   record.update(status='CERTIFIED_NONZERO_PROJECTION_AND_PRINCIPAL_ATAN',principal_atan_deg=raw,atan_interval=a.record(),atan_error_bound_hex=[hex(err.numerator),hex(err.denominator)],independent_principal_deg120=str(oracle))
  return record
 # Fixed independent cases include exact projection zeros, one-coordinatezero and tiny sign uncertainty.
 artificial=[]
 for name,w in [('constant',[7.]*8),('delta',[1.]+[0.]*7),('sine_shape',[0.,1.,0.,-1.]),('cosine_shape',[1.,0.,-1.,0.]),('high_offset',[1e15+float(j*j%17)for j in range(25)]),('tiny',[1e-300,0.,0.,0.])]:
  r=check(w,len(w));artificial.append({'fixture':name,**r});say({'stage':'ARTIFICIAL_COMPLETE','name':name,'status':r['status']})
 put('artificial_projection_tests.json',artificial)
 # Three real role qualifications before reading the existing v14 windows.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));reader=mod('v15_stage5',sd/'reader.py').Stage5Reader();identity=reader.guard_identity();guards=[]
 for sid in c['source_ids']:
  d=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.close']},stage5_approval=c['stage5_approval']);assert d.allowed;guards.append(asdict(d))
 put('runtime_guards.json',{'before_v14_window_payload':True,'decisions':guards});payload=Path(c['window_input']['path']).read_bytes();assert hashlib.sha256(payload).hexdigest()==c['window_input']['sha256'];rows=json.loads(payload);out=[]
 for i,r in enumerate(rows):
  cert=check(r['smoothed_window_newest_first'],r['actual_N']);out.append({'source_id':r['source_id'],'native_security_id':r['native_security_id'],'seed_version':r['seed_version'],'input_ordinal':r['input_ordinal'],'date':r['date'],'original_native_raw':r['original_native_raw'],'source_ordinal':r['source_ordinal'],'actual_N':r['actual_N'],'certification':cert,'assumed_available_at':r['assumed_available_at'],'published_at':None,'available_at':None,'full_HT_raw':None,'not_final_phase':'Need actual smoothPeriod and complete sourcebranch/previousstate; integerN cannot replace smoothPeriod'})
  if(i+1)%128==0:say({'stage':'REAL_WINDOWS_PROGRESS','completed':i+1,'total':len(rows)})
 put('real_nonzero_projection_certificates.json',out);usage=resource.getrusage(resource.RUSAGE_SELF);assert usage.ru_maxrss<1024**3
 counts={s:sum(r['certification']['status']==s for r in out)for s in sorted({r['certification']['status']for r in out})};result={'actual_exit':0,'PID':os.getpid(),'real_windows':len(out),'status_counts':counts,'source_price_body_reads':0,'quote_cache_decodes':0,'v14_derived_window_payload_reads':1,'payload_bytes':len(payload),'RSS_Darwin_bytes':usage.ru_maxrss,'elapsed_seconds':time.monotonic()-t0,'full_HT_or_MAMA_accepted':False,'formal_count_increment':0,'controller_signoff':None};put('run_result.json',result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
