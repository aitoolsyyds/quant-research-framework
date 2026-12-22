import json,math
from fractions import Fraction as F
from pathlib import Path
from context import MonthlyContext,DailyPContext,SPECS,month_number,month_string,RETURN_BASIS,HIGH52_BASIS
base=month_number('1998-01');sids=['ARTIFICIAL:ROOT_A','ARTIFICIAL:ROOT_B'];rows=[];values={}
for si,sid in enumerate(sids):
 for k in range(264):
  v=F(((k*7+si*3)%17)-8,256);values[sid,k]=v
  rows.append(dict(security_id=sid,month=month_string(base+k),value=float(v),state='VALID',origin='ARTIFICIAL',unit=RETURN_BASIS,basis=RETURN_BASIS,assumed_available_at=month_string(base+k)+'-28T21:00:00Z',locator=f'root:{sid}:{k}'))
ctx=MonthlyContext(rows,{s:'1998-01'for s in sids});count=0
for sid in sids:
 for target in [251,263]:
  for source,spec in SPECS.items():
   if spec['group']=='HIGH52':continue
   p=spec['parameters'];kind=p['kind']
   if kind in ['COMPOUND','RET_RI_RATIO']:
    lags=p['lags']if kind=='COMPOUND' else range(p['i'],p['j']);answer=F(1)
    for lag in lags:answer*=1+values[sid,target-lag]
    answer-=1
   elif kind=='SEASONAL_SUM':
    lags=p['annual_lags']if p['part']=='an' else sorted(set(p['all_lags'])-set(p['annual_lags']));answer=sum((values[sid,target-lag]for lag in lags),F(0))/len(lags)
   else:answer=sum((values[sid,target-lag]for lag in p['lags']),F(0))/len(p['lags'])
   out=ctx.calculate(source,sid,month_string(base+target),'2021-01-01T00:00:00Z')
   assert out['state']=='FINITE' and math.isclose(out['raw_value'],float(answer),rel_tol=1e-12,abs_tol=3e-15),(source,sid,target,out['raw_value'],float(answer))
   count+=1
# Separate daily P fixture uses an interior-month high, excludes previous year's extreme.
hp=[]
for sid in sids:
 for d,v in [('2019-12-20',9999),('2020-01-20',80),('2020-11-10',160),('2020-11-28',120),('2020-12-20',60)]:
  hp.append(dict(security_id=sid,date=d,value=v,state='VALID',origin='ARTIFICIAL',unit='USD_PER_SHARE',basis=HIGH52_BASIS,assumed_available_at=d+'T21:00:00Z',locator=f'{sid}:{d}'))
for sid in sids:
 out=DailyPContext(hp).calculate(sid,'2020-12','2021-01-01T00:00:00Z');assert out['raw_value']==0.375;count+=1
result={'status':'PASS_ROOT_NONCONSTANT_FRACTION_ORACLE','checks':count,'source_ids':48,'real_reads':0,'effect_tests':0,'scope':'Artificial supplied context only; no REAL dispatch or source-data equivalence acceptance'}
Path(__file__).with_name('root_independent_result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
