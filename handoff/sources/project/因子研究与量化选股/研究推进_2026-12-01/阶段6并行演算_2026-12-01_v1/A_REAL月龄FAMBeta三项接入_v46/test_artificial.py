from real_context import *
from fractions import Fraction
from copy import deepcopy
import json,os
from pathlib import Path
q=Path(__file__).resolve().parent;clock=datetime.fromisoformat('2021-01-04T21:00:00+00:00');rows=[]
for n in range(1,11):
 for m in range(7,13):
  rows.append(dict(permaticker=n,month=f'2020-{m:02}',vendor_observed_month_count=12+n, vendor_history_origin=date(2010,n,1),vendor_left_censored=False,last_observed_closeunadj=10.,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=.1,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=datetime.fromisoformat('2020-12-31T21:00:00+00:00'),v16_locator={'kind':'NEW_ARTIFICIAL','native':n,'month':m},endpoint_source_row_id=n*100+m))
a,f=compute(rows,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert len(a)==len(f)==10;assert all(x['value']==12+x['permaticker']for x in a);finite=[x for x in f if x['value']is not None];assert len(finite)==2;assert all(abs(x['value']-float(Fraction(11,10)**5-1))<1e-12 for x in finite)
checks=13
x=deepcopy(rows);x[0]['endpoint_field_issue_mask']=800;a0,f0=compute(x,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert f0[0]['value']is None and f0[0]['status'].startswith('HELD_REQUIRED_LAG_');checks+=1
for key,val,expected in [('vendor_observed_month_count',True,'HELD'),('assumed_available_at',datetime.fromisoformat('2021-01-05T21:00:00+00:00'),'HELD')]:
 x=deepcopy(rows);x[5][key]=val;a,f=compute(x,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert a[0]['status'].startswith(expected);checks+=1
x=deepcopy(rows);x[0]['monthly_return_status']=2;x[0]['monthly_price_index_return_last_observed']=None;a,f=compute(x,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert f[0]['value']is None;checks+=1
x=deepcopy(rows);x[5]['vendor_history_origin']=date(1997,12,31);x[5]['vendor_left_censored']=True;a,f=compute(x,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert a[0]['value']is None;checks+=1
x=deepcopy(rows);x.pop(0);a,f=compute(x,list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL');assert f[0]['value']is None;checks+=1
try:compute(rows+[rows[0]],list(range(1,11)),'2020-12',clock,'NEW_ARTIFICIAL')
except ValueError:checks+=1
else:raise AssertionError('duplicate')
(q/'artificial_checks.json').write_text(json.dumps({'status':'PASS_NEW_ARTIFICIAL_BOUNDARIES_REAL_ADAPTER','checks':checks,'PID':os.getpid(),'finite_fraction_momentum_cases':2,'real_payload_reads':0,'note':'fresh synthetic inputs exercise the REAL schema adapter; output not represented as REAL research'},indent=2)+'\n');print('PASS',checks)
