from pathlib import Path
from fractions import Fraction
from decimal import Decimal,localcontext
import json,math,random
import pyarrow.parquet as pq
from native import C,call
from stable_project import compute,source_sma_running
H=Path(__file__).resolve().parent;checks=[];stress=[]
def fraction_answer(name,y):
 n=len(y);q=list(map(Fraction.from_float,y));mu=sum(q)/n
 if name=='sma':return mu
 xb=Fraction(n-1,2);slope=sum((Fraction(i)-xb)*(z-mu)for i,z in enumerate(q))/sum((Fraction(i)-xb)**2 for i in range(n));b=mu-slope*xb
 if name=='linearreg_slope':return slope
 if name=='linearreg_intercept':return b
 if name=='linearreg_angle':return None
 return b+slope*(n if name=='tsf'else n-1)
def verify(sid,seq,case):
 c=C[sid];n=int(c['parameters']['optInTimePeriod']);name=c['name'];stable=compute(name,{'close':seq},c['parameters'])[0];q=fraction_answer(name,seq[-n:])
 if q is None:
  slope=fraction_answer('linearreg_slope',seq[-n:]);expected=math.atan(float(slope))*180/math.pi;diff=abs(stable-expected);assert diff<=1e-10+1e-9*abs(expected);checks.append({'source_id':sid,'case':case,'stable':stable,'slope_fraction':str(slope),'angle_reference':'binary64 atan of independently exact rational slope; not arbitraryprecision atan','difference':diff,'pass':True});return
 with localcontext()as ctx:
  ctx.prec=90;exact=Decimal(q.numerator)/q.denominator;err=abs(Decimal.from_float(stable)-exact);limit=Decimal('1e-10')+Decimal('1e-9')*abs(exact)if name.startswith('linearreg')or name=='tsf'else Decimal('1e-12')+Decimal('1e-10')*abs(exact);assert err<=limit;checks.append({'source_id':sid,'case':case,'exact_fraction':str(q),'Decimal90':str(exact),'stable':stable,'absolute_error':str(err),'rounded_exact_binary64':float(q),'ULPs_vs_rounded_exact':abs(stable-float(q))/math.ulp(float(q))if q else abs(stable),'pass':True})
for sid,c in C.items():
 if c['category']!='STABLE_MATH_PROJECT':continue
 n=int(c['parameters']['optInTimePeriod']);rng=random.Random(121)
 cases={'flat':[7.]*n,'random':[1.+rng.random()*100 for _ in range(n)],'highoffset':[1e16+(i%7)*2 for i in range(n)],'low_unit':[1e-18*(1+i%5)for i in range(n)]}
 if c['name']=='sma':cases['known_lost_remaining_ones']=[1e16]+[1.]*60
 for case,seq in cases.items():verify(sid,seq,case)
 # Every position in known SMA running stress, not just endpoint.
 if c['name']=='sma':
  seq=[1e16]+[1.]*60;b,o=call(sid,{'close':seq});assert next(iter(o.values()))==source_sma_running(seq,n)
  for i in range(n-1,len(seq)):verify(sid,seq[:i+1],'running_boundary_'+str(i))
# Finite existing cache only: independent exact-rational checks of actual inputs.
contract=json.loads((H/'contract.json').read_text());rows=pq.read_table(contract['packet']['path'],columns=['session_date','native_security_id','close','source_observation_present']).to_pylist()
for pid in contract['fixed_IDs']:
 seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date'])
 for sid,c in C.items():
  if c['category']=='STABLE_MATH_PROJECT':
   window=seq[-c['container_bars']:];assert all(r['source_observation_present']for r in window);verify(sid,[r['close']for r in window],'real_cached_native_'+str(pid))
out={'status':'PASS_EXPLICIT_PROJECT_STABLE_LANES_INDEPENDENT_FRACTION','count':len(checks),'checks':checks,'cache_read_only':True,'new_source_body_reads':0,'source_SMA_running_bitconformance':True,'upstream_source_numeric_limits_closed':False,'project_version_still_pending_controller':True};(H/'stable_fraction_validation.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'checks':len(checks),'status':out['status']}))
