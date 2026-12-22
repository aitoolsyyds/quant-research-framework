"""C43 new artificial namespace; binary-exact powers-of-two tail design."""
from decimal import Decimal,localcontext

def label(i):return f'{2004+i//12:04d}-{i%12+1:02d}'
def reference(i):return label(i+1)+'-03T21:00:00+00:00'
def tail_x(i):
 with localcontext() as c:
  c.prec=120
  return float(Decimal(2).ln()*Decimal(1+i%3)/2)

def fixture():
 ids=[f'ARTIFICIAL:{801+j}' for j in range(10)];monthly=[];daily=[];refs=[];observed=[i for i in range(130) if i not in [13,62]]
 for j,sid in enumerate(ids):
  for oi,i in enumerate(observed):
   y=(2+j/4)*tail_x(i)+j/16
   monthly.append(dict(security_id=sid,month=label(i),vendor_observed_month_count=12+20*j+oi,vendor_history_origin='2003-03-01',vendor_left_censored=False,last_observed_closeunadj=11.+j,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=y,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=reference(i),units=dict(age='OBSERVED_MONTH_COUNT',nominal='USD_PER_UNADJUSTED_CLASS_SHARE',monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN'),locator=f'ARTIFICIAL:C43_MONTH:{sid}:{i}'))
 for i in range(130):
  keys=[]
  for j,sid in enumerate(ids):
   for day in range(4):
    k=j*4+day;v=-.5 if k==0 else -2.**(-(2+i%3)) if k==1 else (k+1)/128
    d=label(i)+f'-{4+day:02d}';keys.append([sid,d]);daily.append(dict(security_id=sid,date=d,price_index_return=v,return_status=0,field_issue_mask=0,assumed_available_at=reference(i),unit='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN',locator=f'ARTIFICIAL:C43_DAY:{sid}:{i}:{day}'))
  refs.append(dict(month=label(i),reference_at=reference(i),known_at=reference(i),complete=True,namespace=ids[:],candidate_keys=keys,rule_profile='SYNTHETIC_ACCEPTED_V16_ENUM_SEMANTICS'))
 schedules=[dict(month=label(i),signal_available_at=reference(i),pool=dict(members=ids[:],complete=True,known_at=reference(i)),output_members=ids[:3]) for i in [128,129]]
 return dict(origin='ARTIFICIAL',synthetic=True,version='NATIVE3_SUPPLIED_ARTIFICIAL_CONTEXT_1',namespace=ids,monthly=monthly,daily=daily,references=refs,schedules=schedules,monthly_history_complete={sid:True for sid in ids})
