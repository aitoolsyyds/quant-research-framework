from pathlib import Path
from fractions import Fraction as F
import json,hashlib,sys,importlib.util,datetime,math,time,resource,os
from dataclasses import asdict
H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_STC精确unity真实区间独立复核_v1');OUT=Path(__file__).resolve().parent;P=H.parent;A=P/'A_STC有理目标与分支证书_v11_retry_v3';BASE=P/'A_STC有理目标与分支证书_v11'
sys.dont_write_bytecode=True
sys.path.insert(0,str(P/'C_STC精确unity独立答案_v1'))
from independent import ema_weighted,calculate

def read(p):return json.loads(p.read_text())
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def put(n,v):(OUT/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def exact_token(s):
 a,b=s.split('/');return F(int(a,16),int(b,16))
def box(x,bits=256):
 S=1<<bits;q=x*S
 return (F(q.numerator//q.denominator,S),F(-((-q.numerator)//q.denominator),S))
def add(a,b):return (a[0]+b[0],a[1]+b[1])
def sub(a,b):return (a[0]-b[1],a[1]-b[0])
def half(a,bits=256):return(box(a[0]/2,bits)[0],box(a[1]/2,bits)[1])
def rec(a,bits=256):return dict(lo=str((a[0]*(1<<bits)).numerator),hi=str((a[1]*(1<<bits)).numerator),scale_power2=bits)
def certify_independent(x):
 # Exact weighted EMA, not A's recursive EMA. Remaining operations are rational
 # endpoint verification of each outward certificate, never A mathematical calls.
 fast=ema_weighted(x,23);slow=ema_weighted(x,50);m=[a-b for a,b in zip(fast,slow)]
 held=F(0);pf=[];first=[]
 for i in range(9,len(m)):
  w=m[i-9:i+1];lo=min(w);hi=max(w);first.append('POSITIVE_EXACT_RANGE'if hi>lo else'EXACT_ZERO_RANGE_HOLD')
  if hi>lo:held=100*(m[i]-lo)/(hi-lo)
  q=box(held);pf.append(q if not pf else half(add(pf[-1],q)))
 out=[];certs=[];heldbox=(F(0),F(0))
 for i in range(9,len(pf)):
  w=pf[i-9:i+1];lo=(min(v[0]for v in w),min(v[1]for v in w));hi=(max(v[0]for v in w),max(v[1]for v in w));rng=sub(hi,lo)
  if rng[0]>0:
   n=sub(pf[i],lo);n=(max(F(0),n[0]),max(F(0),n[1]))
   heldbox=(max(F(0),box(100*n[0]/rng[1])[0]),min(F(100),box(100*n[1]/rng[0])[1]));branch='POSITIVE_RANGE_CERTIFIED'
  elif all(v[0]==v[1]==w[0][0]for v in w):branch='EXACT_ZERO_RANGE_HOLD'
  else:raise AssertionError(('INDEPENDENT_UNCERTIFIED',i))
  z=heldbox if not out else half(add(out[-1],heldbox));out.append(z)
  certs.append(dict(input_ordinal=58+i,branch=branch,range=rec(rng),held_fraction=rec(heldbox),output=rec(z)))
 return out,certs,first

def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 started=time.monotonic();sd=P.parents[1]/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));from reader import Stage5Reader
 reader=Stage5Reader();approval=P.parents[1]/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';d=reader.read_for_use('TALIB::STC','inReal',purpose='stage6_numeric_validation',**reader.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()});assert d.allowed
 assert (H/'started.json').exists(),'requires original guarded one-decode checkpoint'
 ready=read(A/'DELIVERY_READY.json');assert pin(Path(ready['manifest']['path']))==ready['manifest'];manifest=read(A/'delivery_manifest.json');pins=manifest['files']
 for p in pins:assert pin(Path(p['path']))==p
 c=read(A/'contract.json');assert c['parameters']==dict(fast=23,slow=50,cycle=10)
 metadata=[pin(A/n)for n in ['DELIVERY_READY.json','delivery_manifest.json','contract.json','real_branch_certificates.json','real_history.json','raw_results.json']]+[pin(BASE/'kernel.py'),pin(P/'C_STC精确unity独立答案_v1/independent.py')]
 assert read(H/'started.json')['metadata']==metadata
 # Resume only from guarded C projection; original 63/358 public comparisons retained.
 scalar=63;acount=358
 assert read(H/'guard_before_decode.json')['allowed']
 rows=read(H/'decoded_projection.json')
 for r in rows:
  r['session_date']=datetime.datetime.fromisoformat(r['session_date'])
  if r['assumed_available_at']is not None:r['assumed_available_at']=datetime.datetime.fromisoformat(r['assumed_available_at'])
 inputpath=Path(c['input']['path']);stat=inputpath.stat();assert stat.st_size==c['input']['bytes']
 print('RESUME_OWN_PROJECTION_NO_PACKET_READ',len(rows),flush=True)
 got=read(A/'raw_results.json');hist=read(A/'real_history.json');certs=read(A/'real_branch_certificates.json');score=datetime.datetime.fromisoformat(c['score_at']);cases=[];comparisons=0;certcount=0;maxwidth=F(0);max_error=F(0)
 for pid in c['fixed_IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date'])
  assert len(seq)==5789 and len({r['session_date']for r in seq})==5789
  for cfg in c['state_starts']:
   w=[r for r in seq if r['session_date'].isoformat()>=cfg['start']];state='VALID'
   for r in w:
    if not r['source_observation_present']:state='MISSING_REQUIRED_PREFIX';break
    assert r['close']is not None and math.isfinite(r['close'])and r['close']>0
    assert r['field_issue_mask']is not None and not(r['field_issue_mask']&776)
    assert r['published_at']is None and r['available_at']is None and r['assumed_available_at'].tzinfo is not None and r['assumed_available_at']<=score
   a=next(z for z in got if z['native_security_id']==pid and z['execution_version']==cfg['version'])
   if state!='VALID':assert a['state']==state and a['raw']is None;cases.append(dict(pid=pid,version=cfg['version'],state=state,rows=len(w)));continue
   x=[F.from_float(r['close'])for r in w];out,owncert,first=certify_independent(x);assert len(out)==len(hist)==len(certs)==689 and owncert==certs
   assert a['state']=='CERTIFIED_RATIONAL_TARGET'and a['max_dependency_assumed_available']==max(r['assumed_available_at']for r in w).isoformat(sep=' ')
   for i,(bounds,r)in enumerate(zip(out,hist),67):
    lo,hi=bounds;assert r['input_ordinal']==i and r['enclosure']==rec(bounds)
    assert datetime.datetime.fromisoformat(r['date'])==w[i]['session_date']and r['source_ordinal']==w[i]['parquet_physical_ordinal']
    assert datetime.datetime.fromisoformat(r['assumed_available_at'])==w[i]['assumed_available_at']
    midpoint=(lo+hi)/2;v=float(midpoint);error=max(abs(F(v)-lo),abs(F(v)-hi));assert r['project_raw']==v and exact_token(r['max_abs_error_bound'])==error
    assert error<=F(1,10**12)+F(1,10**10)*abs(midpoint)
    maxwidth=max(maxwidth,hi-lo);max_error=max(max_error,error);comparisons+=1
   assert a['raw']==hist[-1]['project_raw'];certcount+=len(certs);cases.append(dict(pid=pid,version=cfg['version'],state='CERTIFIED',rows=len(w),outputs=len(out),first_branches=dict(__import__('collections').Counter(first)),max_clock=str(max(r['assumed_available_at']for r in w))))
   print('REAL_ALL_CERTIFICATES_MATCH',pid,comparisons,flush=True)
 for p in pins:assert pin(Path(p['path']))==p
 for p in metadata:assert pin(Path(p['path']))==p
 assert (inputpath.stat().st_size,inputpath.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns)
 result=dict(status='PASS_SCOPED_INDEPENDENT_ENCLOSURE_VERIFICATION',cases=cases,primitive_checks=scalar,artificial_exact_comparisons=acount,history_outputs=comparisons,complete_certificate_records_equal=certcount,differences=[],max_interval_width=str(maxwidth),max_float_error_bound=str(max_error),small_packet_reads=1,small_packet_bytes=c['input']['bytes'],decoded_rows=len(rows),source_table_reads=0,source_cache64_reads=0,A_real_math_calls=0,guard_before_decode=True,elapsed_seconds=time.monotonic()-started,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,pid=os.getpid(),metadata_before_after_equal=True,root_acceptance='PENDING')
 put('result.json',result);print(json.dumps({k:v for k,v in result.items()if k not in ['cases','max_interval_width','max_float_error_bound']},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
