"""Source window operator on explicitly supplied, already split-adjusted P.
No source price conversion, no repeated cfacpr, no price returns or labels.
"""
from datetime import date
from fractions import Fraction
import math

def month_key(d):
 d=date.fromisoformat(str(d)[:10]);return d.year*12+d.month-1

def calculate(rows,target_month):
 target=month_key(target_month+'-01');buckets={};seen=set()
 for r in sorted(rows,key=lambda r:str(r['date'])):
  d=str(r['date'])[:10]
  if d in seen:raise ValueError('DUPLICATE_NATIVE_DATE')
  seen.add(d);m=month_key(d)
  if m>target:raise ValueError('FUTURE_INPUT_MONTH')
  if m<target-11:continue
  a=buckets.setdefault(m,{'month':d[:7],'source_rows':0,'last_P':None,'max_P':None,'last_date':None,'max_dates':[]});a['source_rows']+=1;p=r['P']
  if p is None or not math.isfinite(p):continue
  a['last_P']=p;a['last_date']=d
  if a['max_P']is None or p>a['max_P']:a['max_P']=p;a['max_dates']=[d]
  elif p==a['max_P']:a['max_dates'].append(d)
 if target not in buckets:return {'status':'NO_CURRENT_SOURCE_MONTH','raw':None,'numerator':None,'denominator':None,'months':list(buckets.values())}
 num=buckets[target]['last_P'];vals=[r['max_P']for r in buckets.values()if r['max_P']is not None];den=max(vals)if vals else None
 state='VALID'if num is not None and den is not None and den>0 else'MISSING_CURRENT_P'if num is None else'ZERO_OR_MISSING_DENOMINATOR'
 return {'status':state,'raw':num/den if state=='VALID'else None,'numerator':num,'denominator':den,'valid_max_months':len(vals),'calendar_months_observed':len(buckets),'months':list(buckets.values()),'current_last_P_date':buckets[target]['last_date']}

def independent_pandas_fraction(rows,target_month):
 import pandas as pd
 # Source-style aggregation, then explicitcalendar12months, separate exactdivision.
 df=pd.DataFrame(rows,columns=['date','P']);df['date']=pd.to_datetime(df['date']);df['month']=df['date'].dt.to_period('M');target=pd.Period(target_month,freq='M');df=df[df['month']<=target]
 if not (df['month']==target).any():return {'status':'NO_CURRENT_SOURCE_MONTH','raw':None,'exact':None}
 agg=df.groupby('month').agg(P=('P','last'),maxpr=('P','max'));calendar=pd.period_range(target-11,target,freq='M');win=agg.reindex(calendar);num=win.loc[target,'P'];den=win['maxpr'].max(skipna=True)
 if pd.isna(num):return {'status':'MISSING_CURRENT_P','raw':None,'exact':None}
 if pd.isna(den)or den<=0:return {'status':'ZERO_OR_MISSING_DENOMINATOR','raw':None,'exact':None}
 exact=Fraction.from_float(float(num))/Fraction.from_float(float(den));return {'status':'VALID','raw':float(exact),'exact':str(exact)}
