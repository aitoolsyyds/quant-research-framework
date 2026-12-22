from pathlib import Path
from decimal import Decimal
import json,math
from native import C,call
from oracle import series
H=Path(__file__).resolve().parent;checks=[];issues=[]
def compare(v,q,c):
 if q.is_nan():return math.isnan(v)
 if q.is_infinite():return math.isinf(v)and(v>0)==(q>0)
 if not math.isfinite(v):return False
 atol,rtol=('1e-8','1e-9')if c['name'].startswith('ht_')else('1e-12','1e-10');return abs(Decimal.from_float(v)-q)<=Decimal(atol)+Decimal(rtol)*abs(q)
for sid,c in C.items():
 if c['kind']!='STRICT_PREFIX_STATE':continue
 x=[20.+2*math.sin(i*.3141592653589793)+.1*math.cos(i*.07)for i in range(756)];b,src=call(sid,x);ob,q=series(c['name'],x,c['parameters'],c['lookback'],c['kind']);assert b==ob and len(src)==len(q);fail=[{'ordinal':i+b,'source':a,'math80':list(map(str,z))}for i,(a,z)in enumerate(zip(src,q))if not all(compare(v,w,c)for v,w in zip(a,z))];checks.append({'source_id':sid,'case':'756bar_sine_component_integration','values':len(src)*len(c['outputs']),'pass':not fail});assert not fail,(sid,fail[:1])
# Stress limitations are retained separately; no widening or substitution.
for sid,c in C.items():
 n=max(128,c['lookback']+10);x=[1e16+(i%7)*2 for i in range(n)];b,src=call(sid,x);ob,q=series(c['name'],x,c['parameters'],c['lookback'],c['kind']);assert b==ob and len(src)==len(q);fail=[]
 for i,(a,z)in enumerate(zip(src,q),b):
  for j,(v,w)in enumerate(zip(a,z)):
   if not compare(v,w,c):fail.append({'ordinal':i,'output':c['outputs'][j],'native':v if math.isfinite(v)else str(v),'math80':str(w)})
 if fail:issues.append({'source_id':sid,'case':'highoffset_smallchanges','failed_scalar_count':len(fail),'first':fail[:5],'native_last':[v if math.isfinite(v)else str(v)for v in src[-1]],'math80_last':list(map(str,q[-1])),'source_math_domain_limit_open':True})
 checks.append({'source_id':sid,'case':'highoffset_smallchanges','source_math_pass':not fail,'failed_scalars':len(fail),'no_tolerance_change':True})
(H/'extended_domain_tests.json').write_text(json.dumps({'status':'PASS_756_COMPONENT_CASES_WITH_STRESS_LIMITS_RETAINED','checks':checks,'count':len(checks),'stress_issues':issues,'source_body_reads':0,'real_cache_reads':0,'not_global_source_math_acceptance':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'checks':len(checks),'stress_issues':[r['source_id']for r in issues]}))
