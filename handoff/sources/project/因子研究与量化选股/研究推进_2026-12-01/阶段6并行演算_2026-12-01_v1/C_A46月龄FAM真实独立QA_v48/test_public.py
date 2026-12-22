from oracle import *
from copy import deepcopy
from pathlib import Path
import json,os
score=datetime.fromisoformat('2021-01-04T21:00:00+00:00');ids=list(range(1,11));rows=[];checks=[]
for p in ids:
 for m in range(7,13):rows.append(dict(permaticker=p,month=f'2020-{m:02}',vendor_observed_month_count=p+12,vendor_history_origin=date(2010,1,1),vendor_left_censored=False,assumed_available_at=datetime.fromisoformat('2020-12-31T21:00:00+00:00'),monthly_price_index_return_last_observed=.1,monthly_return_status=0,endpoint_field_issue_mask=0,last_observed_closeunadj=10.,nominal_price_quality_ready=True,endpoint_source_row_id=p*100+m,v16_locator={'kind':'NEW_SYNTHETIC','p':p,'m':m}))
a,f,diag=answer(rows,ids,'2020-12',score);assert [z['value'] for z in a]==list(range(13,23));assert [z['age_quintile'] for z in f]==[1,1,2,2,3,3,4,4,5,5];assert all(abs(z['value']-float((1+F.from_float(.1))**5-1))<1e-15 for z in f[:2]);checks+=['nonconstant_age_literal','ten_rank_literal','two_fraction_momentum']
x=deepcopy(rows);x[0]['monthly_price_index_return_last_observed']=None;x[0]['monthly_return_status']=2;a,g,d=answer(x,ids,'2020-12',score);assert d['endpoint_prefilter_n']==10 and [z['age_quintile'] for z in g]==[z['age_quintile'] for z in f] and g[0]['status']=='HELD_REQUIRED_LAG_CALENDAR_MONTH_GAP';checks.append('missing_momentum_not_remove_reference')
x=deepcopy(rows);x[5]['last_observed_closeunadj']=0.;a,g,d=answer(x,ids,'2020-12',score);assert g[0]['status']=='EXCLUDED_ABS_NOMINAL_LT5' and d['endpoint_prefilter_n']==9;checks.append('zero_nominal_price_prefilter')
x=deepcopy(rows);x[5]['vendor_observed_month_count']=11;a,g,d=answer(x,ids,'2020-12',score);assert g[0]['status']=='EXCLUDED_AGE_LT12';checks.append('short_age_prefilter')
x=deepcopy(rows);x[5]['vendor_observed_month_count']=True;a,g,d=answer(x,ids,'2020-12',score);assert a[0]['status']=='HELD_AGE_TYPE' and all(z['status']=='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE' for z in g);checks.append('bool_count_not_integer_age')
x=deepcopy(rows);x[5]['vendor_history_origin']=date(1997,12,31);x[5]['vendor_left_censored']=True;a,g,d=answer(x,ids,'2020-12',score);assert a[0]['value']is None and a[0]['status']=='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED';checks.append('left_boundary_not_IPO_age')
assert codes([12]*10)==([None]*10,[12]);checks.append('constant_tie_no_bins')
x=deepcopy(rows);x[0]['month']='2020-06';a,g,d=answer(x,ids,'2020-12',score);assert g[0]['value']is None;checks.append('missing_calendar_slot_not_observation_compression')
x=deepcopy(rows);x[5]['assumed_available_at']=datetime.fromisoformat('2021-01-05T21:00:00+00:00');a,g,d=answer(x,ids,'2020-12',score);assert a[0]['status']=='HELD_INPUT_CLOCK';checks.append('future_input_held')
r=dict(status='PASS_PUBLIC_INDEPENDENT_ONLY',PID=os.getpid(),checks=checks,real_payload_reads=0);(Path(__file__).parent/'public_result.json').write_text(json.dumps(r,indent=2)+'\n');print('PUBLIC_PASS',len(checks))
