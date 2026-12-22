from pathlib import Path
import json,math
from high52 import calculate,independent_pandas_fraction
H=Path(__file__).resolve().parent
cases=[('one_partial_month',[{'date':'2020-12-10','P':10.},{'date':'2020-12-31','P':8.}],'2020-12',.8),('calendar_not_observed_rowlag',[{'date':'2020-01-31','P':1000.},{'date':'2021-01-29','P':10.}],'2021-01',1.),('source_last_nonmissing',[{'date':'2020-11-30','P':12.},{'date':'2020-12-10','P':10.},{'date':'2020-12-31','P':None}],'2020-12',10/12),('daily_close_max_not_dailyhigh',[{'date':'2020-12-10','P':20.},{'date':'2020-12-31','P':10.}],'2020-12',.5),('currentmonth_allnull',[{'date':'2020-11-30','P':20.},{'date':'2020-12-31','P':None}],'2020-12',None),('currentmonth_absent',[{'date':'2020-11-30','P':20.}],'2020-12',None),('zerodenominator',[{'date':'2020-12-31','P':0.}],'2020-12',None)]
out=[]
for name,rows,target,want in cases:
 a=calculate(rows,target);b=independent_pandas_fraction(rows,target);assert a['status']==b['status']and a['raw']==want and b['raw']==want,(name,a,b);out.append({'case':name,'rows':rows,'target':target,'expected':want,'actual':a,'independent':b})
 # Sourcecommonvintage scaling cancels, evenpartialmonths andnulls.
 scaled=[r|{'P':r['P']*8 if r['P']is not None else None}for r in rows];z=calculate(scaled,target);assert z['status']==a['status']and z['raw']==a['raw'];out[-1]['common_scale8_invariant']=True
for rows,target in [([{'date':'2020-12-31','P':1.}]*2,'2020-12'),([{'date':'2021-01-04','P':1.}],'2020-12')]:
 try:calculate(rows,target);raise AssertionError('not rejected')
 except ValueError as e:out.append({'negative':str(e)})
(H/'High52_artificial_tests.json').write_text(json.dumps({'checks':out,'prices':'artificialalreadyP only, no vendorrows','no_all12_requirement_invented':True},indent=2)+'\n');print('High52operator7positive/nullcases+2rejections+7common-scalechecks')
