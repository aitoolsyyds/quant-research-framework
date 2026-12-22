from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date
import importlib.util,json,sys
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155上下文缺失与合并修复_v31';sp=importlib.util.spec_from_file_location('A31_stat_module',D/'fiscal_context.py');m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m)
x=json.loads((A/'independent_artificial/own_fixture.json').read_text());rows=x['facts'];kw=x['kwargs'];kw['model_clocks']={(r['policy'],r['month']):r['at'] for r in kw['model_clocks']};c=m.FiscalContext(rows,**kw)
ATOL=RTOL=Decimal('1e-70')
def ym(s):d=date.fromisoformat(s);return d.year*12+d.month-1
index={(r['security_id'],r['dimension'],ym(r['reportperiod'])):r for r in rows}
def decimal(v):return Decimal(v.numerator)/Decimal(v.denominator)
answers=[]
for sid in kw['identities']:
 for year,clock in [(2019,'2020-01-06T22:00:00Z'),(2020,'2021-01-04T22:00:00Z')]:
  target=year*12+5
  def v(f,lag=0):return F(index[sid,'ARQ',target-lag]['values'][f])
  ratios=[v('ncfo',lag)/v('revenue',lag)for lag in range(0,48,3)]
  changes=[v('revenue',lag)-v('revenue',lag+12)for lag in range(3,27,3)]
  # Pairwise squared differences, independent of producer sum-square minus n*mean-square implementation.
  def sample_sd(xs):
   n=len(xs);variance=sum(((xs[i]-xs[j])**2 for i in range(n) for j in range(i)),F(0))/(n*(n-1))
   return decimal(variance).sqrt()
  with localcontext() as context:
   context.prec=120
   expect={'JKP153:ocfq_saleq_std':sample_sd(ratios),'JKP153:saleq_su':decimal(v('revenue')-v('revenue',12)-sum(changes,F(0))/len(changes))/sample_sd(changes)}
   for source,answer in expect.items():
    got=c.calculate(source,sid,str(year)+'12',clock);assert got['state']=='FINITE';actual=Decimal(got['raw_exact']);error=abs(actual-answer);tol=ATOL+RTOL*abs(answer);assert error<=tol,(source,error,tol)
    answers.append(dict(source_id=source,security_id=sid,period=str(year)+'12',independent_decimal120=str(answer),actual=got['raw_exact'],absolute_error=str(error),atol=str(ATOL),rtol=str(RTOL),method='pairwise-difference exact Fraction variance then Decimal120 sqrt',effective_n=len(ratios)if 'std'in source else len(changes),units='dimensionless original quarterly ratio or surprise profile'))
(A/'statistics_independent_answers.json').write_text(json.dumps(dict(status='PASS',answers=answers,checks=len(answers),REAL_reads=0),indent=2)+'\n');print('PASS',len(answers),'nonconstant independent quarterly-statistic cases')
