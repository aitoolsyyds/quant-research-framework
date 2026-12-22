"""Actual public beta consumer; two artificial rows, no OLS/REAL/reference payload."""
from pathlib import Path
from copy import deepcopy
import json
import os
from datetime import datetime
from context_factory import H,N,public_module,aware_beta_reference

policy=public_module('_B42_ACTUAL_BETA_POLICY',N/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py')
checks=[]
def ck(ok,name):
    assert ok,name;checks.append(name)
def no_OLS(*a,**k):raise AssertionError('NO_OLS_IN_SHORT_PUBLIC_BOUNDARY')
policy.K.rolling_beta=no_OLS
clocks={'2020-10':'2020-11-02T21:00:00+00:00','2020-11':'2020-12-02T08:00:00+11:00'}
tail={m:dict(month=m,value='-0.25',status='FINITE_ARTIFICIAL_REFERENCE')for m in clocks}
rows=[dict(month=m,monthly_price_index_return_last_observed=.125,monthly_return_status=0,
           endpoint_field_issue_mask=0,assumed_available_at=datetime.fromisoformat(at),v16_bucket=0,v16_file_ordinal=i)
      for i,(m,at) in enumerate(clocks.items())]
before=deepcopy((tail,rows))
try:policy.beta_window(rows,tail,clocks,accepted_v16_rules=True)
except AttributeError as e:ck('tzinfo'in str(e),'old_string_clock_actual_consumer_AttributeError')
else:raise AssertionError('OLD_CLOCK_PATH_NOT_REPRODUCED')
typed={m:aware_beta_reference(at)for m,at in clocks.items()}
ck(all(typed[m].isoformat()==at for m,at in clocks.items()),'exact_timezone_and_date_retained')
ck(policy.C.classify(.125,0,0,rows[-1]['assumed_available_at'],typed['2020-11'],daily=False,accepted_v16_rules=True)[0]=='VALID','actual_classify_accepts_aware_clock')
result=policy.beta_window(rows,tail,typed,accepted_v16_rules=True)
ck(result['status']=='NATIVE_LT72_VALID_PAIRS'and result['pairs']==2 and result['value']is None,'actual_beta_window_min72_retained')
ck(result['latest_required_assumed_at']==clocks['2020-11'],'actual_max_clock_isoformat_exact')
ck((tail,rows)==before,'tail_status_history_not_modified')
for bad in ['2020-11-02T21:00:00',None,True,1,datetime(2020,11,2,21)]:
    try:aware_beta_reference(bad)
    except ValueError:checks.append('reject_naive_or_nonISO_'+type(bad).__name__)
    else:raise AssertionError('BAD_CLOCK_ACCEPTED')
sink=public_module('_B42_BETA_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_json('beta_clock_result.json',dict(status='PASS_ACTUAL_PUBLIC_CONSUMER_SHORT_WINDOW',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),origin='ARTIFICIAL',REAL_numeric_body_reads=0,OLS_calls=0,old_beta_window_calls=1,new_beta_window_calls=1,new_classify_calls=1,result=result))
print('PASS_B42_BETA_CLOCK',len(checks),'PID',os.getpid())
