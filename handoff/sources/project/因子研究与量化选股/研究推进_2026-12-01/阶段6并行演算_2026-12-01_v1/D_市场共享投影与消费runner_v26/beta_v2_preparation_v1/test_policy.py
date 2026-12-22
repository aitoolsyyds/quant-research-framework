import sys
sys.dont_write_bytecode=True
from datetime import datetime,timezone,timedelta
from fractions import Fraction
import json
from pathlib import Path
import native_policy as N
clock=datetime(2021,1,4,21,tzinfo=timezone.utc)
checks={}
def d(value=.1,status=0,mask=0,at=clock):return {'price_index_return':value,'return_status':status,'field_issue_mask':mask,'assumed_available_at':at,'v16_bucket':0,'v16_file_ordinal':1}
def tail(rows,**kw):return N.tail_stream(iter(rows),clock,accepted_v16_rules=True,**kw)
a=tail([d(-.5)]+[d(None,i)for i in range(1,8)])
checks['all8census_onevalid']=a['population_rows']==8 and a['valid_rows']==1 and a['held_rows']==0
checks['known_enum_separate']=len(a['reason_counts'])==8 and all('SOURCE_NULL'not in x for x in a['reason_counts'])
checks['unknown_bool_held']=tail([d(.1,True)])['status']=='HELD_REFERENCE_MONTH'
checks['unknown99_held']=tail([d(.1,99)])['status']=='HELD_REFERENCE_MONTH'
checks['contradict_held']=tail([d(.1,2)])['status']=='HELD_REFERENCE_MONTH'
checks['NaN_held']=tail([d(float('nan'))])['status']=='HELD_REFERENCE_MONTH'
checks['mask_contradict']=tail([d(.1,mask=800)])['status']=='HELD_REFERENCE_MONTH'
checks['irrelevant_mask_pass']=tail([d(.1,mask=1)])['valid_rows']==1
checks['positive_price_contradict']=tail([d(-1.1)])['status']=='HELD_REFERENCE_MONTH'
checks['ownmonth_late_excluded']=tail([d(.1,at=clock+timedelta(seconds=1))])['status']=='NATIVE_EMPTY_AFTER_QUALITY_FILTER'
checks['no_provenance_held']=N.tail_stream([d()],clock)['status']=='HELD_REFERENCE_MONTH'
checks['zero_cut_held']=tail([d(0)])['status']=='HELD_SOURCE_LOG_ZERO_CUTOFF'
checks['positive_cut_finite']=tail([d(.1)])['status'].startswith('FINITE_')
checks['inclusive_tie']=tail([d(-.5),d(-.5)])['n']==2
rows=[];factors={};refs={}
for i in range(140):
    month=f'{2000+i//12}-{i%12+1:02}'
    rows.append({'month':month,'monthly_price_index_return_last_observed':2*i+1.,'monthly_return_status':0,'endpoint_field_issue_mask':0,'assumed_available_at':clock,'v16_bucket':0,'v16_file_ordinal':i})
    factors[month]={'status':'FINITE_ARTIFICIAL','value':str(i)};refs[month]=clock
b=N.beta_window(rows,factors,refs,accepted_v16_rules=True)
checks['exact120_beta2']=b['window_observed_rows']==120 and b['value']==float(Fraction(2)) and b['intercept']==1
for i in range(20,69):rows[i].update(monthly_price_index_return_last_observed=None,monthly_return_status=1)
b=N.beta_window(rows,factors,refs,accepted_v16_rules=True)
checks['71_not_held']=b['pairs']==71 and b['status']=='NATIVE_LT72_VALID_PAIRS'
rows[68].update(monthly_price_index_return_last_observed=137.,monthly_return_status=0)
b=N.beta_window(rows,factors,refs,accepted_v16_rules=True)
checks['72_ready_beta2']=b['pairs']==72 and b['value']==2.
factors[rows[-1]['month']]['status']='HELD_REFERENCE_MONTH'
checks['held_not_pairdrop']=N.beta_window(rows,factors,refs,accepted_v16_rules=True)['status']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT'
months=N.month_clocks([{'session_date':'2020-12-31','close':'2020-12-31T21:00:00+00:00'},{'session_date':'2021-01-04','close':'2021-01-04T21:00:00+00:00'}],['2020-12'],clock)
checks['strict_month_next_session']=months['2020-12']==clock
result={'status':'PASS'if all(checks.values())else'FAIL','checks':checks,'count':len(checks),'real_body_reads':0,'real_Beta_values':0}
(Path(__file__).parent/'test_result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result));assert all(checks.values())
