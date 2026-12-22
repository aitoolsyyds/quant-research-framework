"""New streaming/count/schema fixtures, not a replay of C18's58 or16 checks."""
from datetime import date
import json,random
import pandas as pd
from reference import Census,age_output,fam_output,q5,calendar_clock_lookup
from runner import calculate_from_verified_batches,require_real_binding

checks={}


def row(sid,m,count,origin=date(2010,1,4)):
    return dict(permaticker=sid,month=m,vendor_observed_month_count=count,vendor_history_origin=origin,vendor_left_censored=origin==date(1997,12,31),first_observed_date=date.fromisoformat(m+'-01'),last_observed_closeunadj=10.,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=.01,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at='2021-01-04T21:00:00+00:00',endpoint_source_row_id=sid*1000+count,previous_month_endpoint_source_row_id=sid*1000+count-1,endpoint_typed_bucket_physical_ordinal=count,input_part='ARTIFICIAL',input_part_sha256='ARTIFICIAL',v16_monthly_physical_ordinal=count)


def reject(name,fn):
    try:fn()
    except (ValueError,PermissionError):checks[name]=True;return
    raise AssertionError(name)


c=Census([1]);c.consume(dict(row(1,'2010-01',1),first_observed_date=date(2010,1,4)));c.consume(row(1,'2020-12',2))
checks['full_observed_census_not_calendar_elapsed']=c.cells[1,'2020-12']['reconstructed_observed_count']==2
reject('boolean_count_rejected',lambda:Census([1]).consume(row(1,'2020-12',True)))
reject('incorrect_cumulative_count_rejected',lambda:Census([1]).consume(row(1,'2020-12',2)))
reject('future_month_rejected',lambda:Census([1]).consume(row(1,'2021-01',1)))
reject('censor_conflict_rejected',lambda:Census([1]).consume(dict(row(1,'2020-12',1),vendor_left_censored=True)))
reject('origin_conflict_rejected',lambda:Census([1]).consume(row(1,'2020-12',1)))
reject('firstday_month_conflict_rejected',lambda:Census([1]).consume(dict(row(1,'2020-12',1),first_observed_date=date(2019,12,1))))
reject('future_clock_rejected',lambda:Census([1]).consume(dict(row(1,'2020-12',1),assumed_available_at='2021-01-05T21:00:00+00:00')))
reject('source_duplicate_key_rejected',lambda:c.consume(row(1,'2020-12',3)))
checks['only_target_six_month_cells_retained']=len(c.cells)==1
checks['source_style_label_not_used']=age_output(c,[1],signal_at='2021-01-04T21:00:00+00:00')[0]['reason']=='FINITE_VENDOR_OBSERVED_MONTH_COUNT'
cal=calendar_clock_lookup([dict(session_date='2020-12-31',close_at='2020-12-31T21:00:00+00:00'),dict(session_date='2021-01-04',close_at='2021-01-04T21:00:00+00:00'),dict(session_date='2021-01-05',close_at='2021-01-05T21:00:00+00:00')])
checks['strict_next_not_same_session']=cal(date(2020,12,31)).isoformat()=='2021-01-04T21:00:00+00:00'
reject('non_session_date_rejected',lambda:cal(date(2021,1,1)))
rng=random.Random(123)
for n in range(1,61):
    values=[rng.randint(12,277)for _ in range(n)]
    expected=pd.qcut(pd.Series(values,dtype='float64'),5,labels=False,duplicates='drop')+1
    want=[None if pd.isna(v)else int(v)for v in expected]
    assert q5(values)[0]==want,(n,values,q5(values)[0],want)
checks['new_scalar_q5_matches60_public_source_profiles']=True
# Build complete18observed rows per class, with all chronology before target.
rows=[]
for sid in range(1,11):
    for count in range(1,19):
        y,m=divmod(2019*12+6+count-1,12)
        rows.append(row(sid,f'{y:04d}-{m+1:02d}',count,origin=date(2019,7,1)))
whole=calculate_from_verified_batches([rows],list(range(1,11)),'2021-01-04T21:00:00+00:00')
chunks=calculate_from_verified_batches([rows[i:i+7]for i in range(0,len(rows),7)],list(range(1,11)),'2021-01-04T21:00:00+00:00')
checks['batch_boundary_oracle_identical']=whole==chunks
checks['targets_and_separate_diagnostics_preserved']=len(whole['age'])==10 and len(whole['fam'])==10 and len(whole['diagnostics'])==3
checks['tied_endpoint_all_no_bin']=all(r['age_quintile']is None for r in whole['fam'])
checks['only6cells_each_retained']=whole['retained_cells']==60
vary=[]
for sid,n in enumerate((18,20,22,24,26),1):
    first=2020*12+11-n+1;fy,fm=divmod(first,12);origin=date(fy,fm+1,1)
    for i in range(n):
        y,m=divmod(first+i,12);vary.append(row(sid,f'{y:04d}-{m+1:02d}',i+1,origin=origin))
v=calculate_from_verified_batches([vary],list(range(1,6)),'2021-01-04T21:00:00+00:00')
from fractions import Fraction as F
checks['new_oracle_finite_rational_product']=abs(v['fam'][0]['raw_value']-float((1+F.from_float(.01))**5-1))<1e-12
bad=[dict(r)for r in vary]
for r in bad:
    if r['permaticker']==1 and r['month']=='2020-10':r.update(monthly_return_status=2,monthly_price_index_return_last_observed=None)
v=calculate_from_verified_batches([bad],list(range(1,6)),'2021-01-04T21:00:00+00:00')
checks['derived_gap_not_authorNULL_zero']=v['fam'][0]['raw_value']is None and v['fam'][0]['dependencies'][1]['prefilter_or_return_state']=='DERIVED_UNUSABLE_RETURN_STATUS_2'
reject('no_controller_auth_zero_reads',lambda:require_real_binding(None))
reject('unknown_D_manifest_not_guessed',lambda:require_real_binding({'controller_QA_authorization':{'fixture':'publiconly'}}))
result={'status':'PASS_PREPARATION_FIXTURES_ONLY','checks':checks,'passed':all(checks.values()),'real_data_opens':0,'A18_D_math_imports':0,'complete_real_runner_ready':False}
print(json.dumps(result),flush=True)
assert result['passed']
