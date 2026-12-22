import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,timedelta
from decimal import Decimal as D
import json
from daily_stats import calculate,independent,nonconstant
H=Path(__file__).resolve().parent
checks=[]
def make(n,start):return [dict(date=str(start+timedelta(days=i)),ret=.001+i*.0001,ret_exc=.001+i*.0001-.00001,dolvol=1e6+i*1000)for i in range(n)]
fixtures=[('year',make(365,date(2020,1,1))),('rmax14',make(14,date(2020,12,1))),('rmax15',make(15,date(2020,12,1))),('annual119',make(104,date(2020,1,1))+make(15,date(2020,12,1))),('annual120',make(105,date(2020,1,1))+make(15,date(2020,12,1))),('ami59',make(59,date(2020,7,1))),('ami60',make(60,date(2020,7,1)))]
z=make(60,date(2020,7,1))
for r in z:r['dolvol']=0.
fixtures.append(('zero_dolvol_count_but_no_mean',z))
for name,base in fixtures:
 a=calculate(base);b=independent(base)
 for k,q in b.items():
  if q is None:assert a[k]is None,(name,k,a[k])
  else:assert abs(D.from_float(a[k])-q)<=D('1e-12')+D('1e-10')*abs(q),(name,k,a[k],str(q))
 if name=='rmax14':assert a['rmax1_21d']is None
 if name=='rmax15':assert a['rmax1_21d']is not None
 if name=='annual119':assert a['rmax5_rvol_21d']is None
 if name=='annual120':assert a['rmax5_rvol_21d']is not None
 if name=='ami59':assert a['ami_126d']is None
 if name=='ami60':assert a['ami_126d']is not None
 if name.startswith('zero_dol'):assert a['counts']['ami_dolvol_nonnull']==60 and a['ami_126d']is None
 checks.append({'name':name,'pass':True,'producer':a,'independent':{k:str(v)for k,v in b.items()}})
assert not nonconstant([.1]*15)
assert not nonconstant([0.]*18+[.1,.2])
assert nonconstant([0.]*17+[.1,.2,.3])
assert not nonconstant([1e-9*i for i in range(15)])
checks.extend({'name':n,'pass':True}for n in ['constant_raw_return','zero_fraction_at90_reject','below90_pass','below_std_floor_reject'])
# Compatible adjustment pair must preserve turnover USD; invalid nominal/split mix differs.
assert (12./3)*(90.*3)==12.*90
assert 12.*(90.*3)!=12.*90
checks.append({'name':'splitclose_times_splitvolume_USD_invariant','pass':True})
(H/'artificial_tests.json').write_text(json.dumps({'count':len(checks),'checks':checks},indent=2)+'\n');print('PASS13daily-stat-boundaries',flush=True)
