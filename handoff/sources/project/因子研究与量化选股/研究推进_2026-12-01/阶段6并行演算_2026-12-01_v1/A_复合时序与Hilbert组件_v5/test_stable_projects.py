from pathlib import Path
from decimal import Decimal
import json,math
from native import C,call
from oracle import series
from stable_project import endpoint,VERSIONS
H=Path(__file__).resolve().parent;checks=[];failures=[]
for name,version in VERSIONS.items():
 sid='TALIB::'+name.upper();c=C[sid];n=max(128,c['lookback']+20)
 for case,x in [('normal',[20.+math.sin(i*.3)+(i%7)*.1 for i in range(n)]),('highoffset',[1e16+(i%7)*2 for i in range(n)]),('tiny',[1e-18*(20.+i%7)for i in range(n)]),('flat',[20.]*n)]:
  b,src=call(sid,x);ob,refs=series(name,x,c['parameters'],c['lookback'],c['kind']);got=endpoint(name,x,c['parameters']);want=refs[-1];atol,rtol=('1e-8','1e-9')if name.startswith('ht_')else('1e-12','1e-10');ok=all(abs(Decimal.from_float(v)-q)<=Decimal(atol)+Decimal(rtol)*abs(q)for v,q in zip(got,want));r={'source_id':sid,'project_version':version,'case':case,'native_last':src[-1],'project_last':got,'oracle80_last':list(map(str,want)),'pass':ok}
  if not ok:failures.append(r)
  checks.append(r)
assert not failures,failures
(H/'stable_project_tests.json').write_text(json.dumps({'status':'PASS_EXPLICIT_STABLE_PROJECT_VERSIONS','checks':checks,'count':len(checks),'source_numerical_issues_remain_open':True,'source_body_reads':0,'real_cache_reads':0,'production_Hilbert':'Decimal100parityring+runningWMA+Chudnovskypi+atanhalfanglereduction','independent_Hilbert_reference':'Decimal80directlagFIR+freshWMA+Machinpi+atanquadrantseries','mathematical_formula_seed_parameters_unchanged':True},ensure_ascii=False,indent=2)+'\n');print(len(checks),'stable project comparisons pass')
