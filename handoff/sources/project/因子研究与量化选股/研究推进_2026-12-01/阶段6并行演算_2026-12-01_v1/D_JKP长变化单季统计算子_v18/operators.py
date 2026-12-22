from decimal import Decimal,localcontext
from fractions import Fraction as F
from flow_context import InputIssue

def dec(v):return Decimal(v.numerator)/Decimal(v.denominator)
def sample(values):
 n=len(values);mean=sum(values,F(0))/n;variance=(sum((v*v for v in values),F(0))-n*mean*mean)/(n-1)
 with localcontext()as ctx:ctx.prec=80;sd=dec(variance).sqrt()
 return mean,variance,sd

def gp(c,lag):
 if c.dimension=='ARY':
  try:return c.read('gp',lag)
  except InputIssue as e:
   if not e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise
 return c.read('revenue',lag)-c.read('cor',lag)
def calculate(name,c,count):
 if name in('gmar_ch5','gpoa_ch5'):
  if count<=60:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_60')
  field='revenue'if name=='gmar_ch5'else'assets';role='raw'if field=='revenue'else'at_x'
  d=c.read(field,role=role)
  if d<=0:raise InputIssue('SOURCE_CURRENT_RATIO_DEN_NOT_POSITIVE')
  now=gp(c,0)/d;old=c.read(field,60,role=role)
  if old<=0:raise InputIssue('SOURCE_OLD_RATIO_DEN_NOT_POSITIVE')
  return now-gp(c,60)/old
 if c.dimension=='ARY':raise InputIssue('SOURCE_ANNUAL_SINGLE_QUARTER_FIELDS_EXPLICIT_NULL')
 if name=='ocfq_saleq_std':
  if count<=45:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_45')
  values=[]
  for lag in range(0,48,3):
   sales=c.quarter('revenue',lag)
   if sales is None or sales<=0:continue
   cash=c.quarter('ncfo',lag)
   if cash is not None:values.append(cash/sales)
  c.statistics={'effective_n':len(values),'window_calendar_lags':list(range(0,48,3))}
  if len(values)<8:raise InputIssue('SOURCE_VOLQ_N_LT8')
  mean,var,sd=sample(values);c.statistics.update(mean_rational=str(mean),variance_rational=str(var),sd_decimal80=str(sd));return sd
 if name=='saleq_su':
  if count<=36:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
  now=c.quarter('revenue',0);prior=c.quarter('revenue',12)
  if now is None or prior is None:raise InputIssue('SOURCE_CURRENT_D12_SALES_NULL')
  values=[]
  for lag in range(3,27,3):
   a=c.quarter('revenue',lag);b=c.quarter('revenue',lag+12)
   if a is not None and b is not None:values.append(a-b)
  c.statistics={'effective_n':len(values),'forecast_past_lags':list(range(3,27,3))}
  if len(values)<=6:raise InputIssue('SOURCE_SURPRISE_N_NOT_GT6')
  mean,var,sd=sample(values);c.statistics.update(mean_rational=str(mean),variance_rational=str(var),sd_decimal80=str(sd))
  if not sd:raise InputIssue('SOURCE_SURPRISE_OLD_SD_ZERO')
  with localcontext()as ctx:ctx.prec=80;return dec(now-prior-mean)/sd
 raise ValueError(name)
