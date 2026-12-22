from pathlib import Path
from decimal import Decimal
import json,math,random
from native import C,call
from oracle import series
H=Path(__file__).resolve().parent;checks=[];issues=[]
def compare(v,q,c):
 if q.is_nan():return math.isnan(v)
 if q.is_infinite():return math.isinf(v)and(v>0)==(q>0)
 if not math.isfinite(v):return False
 atol,rtol=('1e-8','1e-9')if c['name'].startswith('ht_')else('1e-12','1e-10');return abs(Decimal.from_float(v)-q)<=Decimal(atol)+Decimal(rtol)*abs(q)
def encoded(v):return v if math.isfinite(v)else str(v)
for sid,c in C.items():
 n=max(c['lookback']+25,100 if not c['name'].startswith('ht_')else 140);rng=random.Random(1729);cases={'varied':[20.+((i*13)%29)/7+rng.random()*.05 for i in range(n)],'flat':[20.]*n,'zero':[0.]*n,'rising':[10.+i*.25 for i in range(n)],'tiny_units':[1e-18*(20.+(i%7))for i in range(n)]}
 for case,x in cases.items():
  b,a=call(sid,x);ob,q=series(c['name'],x,c['parameters'],c['lookback'],c['kind']);assert b==ob==c['lookback']and len(a)==len(q)==len(x)-b,(sid,b,ob,len(a),len(q));fail=[]
  for i,(got,want)in enumerate(zip(a,q),b):
   for j,(v,ref)in enumerate(zip(got,want)):
    if not compare(v,ref,c):fail.append({'ordinal':i,'output':c['outputs'][j],'native':encoded(v),'math80':str(ref),'error':str(abs(Decimal.from_float(v)-ref))if math.isfinite(v)and ref.is_finite()else None})
  checks.append({'source_id':sid,'case':case,'values_compared':len(a)*len(c['outputs']),'native_end':[encoded(v)for v in a[-1]],'math80_end':[str(v)for v in q[-1]],'pass':not fail})
  if fail:issues.append({'source_id':sid,'case':case,'count':len(fail),'first':fail[:6]});print('FAIL',sid,case,fail[:2],flush=True)
  else:print('PASS',sid,case,'values',len(a)*len(c['outputs']),flush=True)
report={'status':'PASS_ARTIFICIAL_REFERENCE_ALL'if not issues else'ISSUES_ARTIFICIAL_REFERENCE_LOCAL_NOT_IGNORED','checks':checks,'count':len(checks),'issues':issues,'real_cache_reads':0,'source_data_reads':0,'math_reference':'Decimal80 directwindow/cascade/directlag Hilbert, no nativeimport insideoracle','all_source_parameters_unverified':True};(H/'test_results.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print('DONE',len(checks),'issues',len(issues))
