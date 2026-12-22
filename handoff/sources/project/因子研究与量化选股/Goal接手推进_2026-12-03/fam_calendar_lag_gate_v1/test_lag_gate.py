"""Artificial calendar/filter evidence cases plus the original lag helper, not full OSAP scripts."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import inspect
import ast
import json
import math

import pandas as pd

from lag_gate import BINDINGS,OWN,aggregate,calendar_lag,classify_lag

HERE=Path(__file__).resolve().parent
N=1004;T='2010-01';KNOWN='2010-02-01T21:00:00+00:00';SIGNAL='2010-02-01T21:00:01+00:00'
LAG_KNOWN='2010-01-04T21:00:00+00:00';FUTURE='2010-03-01T21:00:00+00:00'


def artificial_pin(label):
    return dict(path='/ARTIFICIAL/'+label,bytes=1,sha256=sha256(label.encode()).hexdigest())


def prefix():
    return dict(native=N,target_month=T,source_version=BINDINGS['source_version'],snapshot_id='ARTIFICIAL_FIXED_SNAPSHOT',
        complete=True,lookup_complete=True,unique_native_months=True,row_retention='ALL_OBSERVED_NATIVE_MONTHS_NOT_OUTPUT_FILTERED',
        coverage_start_month='1997-12',coverage_end_month=T,prefix_asof_month=T,known_at=KNOWN,
        observed_count_through_target=25,count_chain_verified=True,count_chain_known_at=KNOWN,
        prefix_observation_sha256='a'*64,current_fact_pin=artificial_pin('own_prefix_fact'),
        input_pins=dict(prefix=artificial_pin('prefix'),monthly_extension=artificial_pin('extension')))


def row(lag,count=None,price=10.0):
    return dict(permaticker=N,month=calendar_lag(T,lag),source_observed_month_row=True,endpoint_source_row_id=71+lag,
        vendor_observed_month_count=25-lag if count is None else count,vendor_left_censored=False,
        last_observed_date=calendar_lag(T,lag)+'-28',last_observed_closeunadj=price,nominal_price_quality_ready=True,
        endpoint_field_issue_mask=0,assumed_available_at=LAG_KNOWN,
        monthly_price_index_return_last_observed=0.02,monthly_return_status=0)


def current():
    return dict(native=N,month=T,source_id=BINDINGS['source_id'],source_version=BINDINGS['source_version'],
        context_version=OWN.BINDINGS['context_version'],pre_filter_decision='PASS',factor_state_candidate='PENDING_REFERENCE',
        signal_available_at=SIGNAL,latest_required_at=KNOWN,origin='ARTIFICIAL')


def run():
    checks=[]
    def check(name,rows,status,reason=None,*,lag=1,proof=None,witness=None):
        result=classify_lag(N,T,lag,SIGNAL,prefix()if proof is None else proof,rows,witness)
        assert result['status']==status,(name,result)
        if reason:assert result['reason']==reason,(name,result)
        assert result['qcut_calls']==result['momentum_calls']==result['return_zero_fill_calls']==0
        assert result['final_factor_certified']is False and result['formal_credit']==0
        if result['latest_required_at']is not None:assert result['latest_required_at']<=SIGNAL
        checks.append(dict(name=name,status=status,reason=result['reason']))
        return result
    check('normal_row_survives_without_final_factor',[row(1)],'PRESENT_PREFILTER_PASS')
    check('2009_warmup_is_in_input_domain',[row(5)],'PRESENT_PREFILTER_PASS',lag=5)
    r=row(1);r['past_output_eligible']=False
    check('past_nonoutput_eligibility_does_not_delete_existing_lag',[r],'PRESENT_PREFILTER_PASS')
    check('complete_exact_lookup_proves_absent',[],'ABSENT_CONFIRMED')
    p=prefix();p['complete']=False
    check('unsupplied_prefix_is_not_absence',[],'HELD_LAG_EVIDENCE','NATIVE_PREFIX_OR_LOOKUP_INCOMPLETE',proof=p)
    p=prefix();p['lookup_complete']=False
    check('incomplete_lookup_is_not_absence',[],'HELD_LAG_EVIDENCE','NATIVE_PREFIX_OR_LOOKUP_INCOMPLETE',proof=p)
    p=prefix();p['row_retention']='OUTPUT_TARGET_ROWS_ONLY'
    check('output_subset_must_not_supply_lag_absence',[],'HELD_LAG_EVIDENCE','PAST_OUTPUT_SUBSET_IS_NOT_LAG_INPUT',proof=p)
    p=prefix();p['coverage_start_month']='2009-10'
    check('warmup_outside_proven_range_is_held',[],'HELD_LAG_EVIDENCE','LAG_OUTSIDE_PROVEN_INPUT_COVERAGE',lag=5,proof=p)
    p=prefix();p['coverage_end_month']='2025-12'
    check('future_prefix_not_cut_at_target_is_rejected',[],'HELD_LAG_EVIDENCE','PREFIX_NOT_CUT_AT_CURRENT_TARGET',proof=p)
    p=prefix();p['known_at']=FUTURE
    check('late_absence_proof_is_not_null',[],'HELD_LAG_EVIDENCE','PREFIX_PROOF_UNKNOWN_OR_AFTER_CURRENT_DECISION',proof=p)
    p=prefix();p['known_at']=None
    check('unknown_absence_clock_is_held',[],'HELD_LAG_EVIDENCE','PREFIX_PROOF_UNKNOWN_OR_AFTER_CURRENT_DECISION',proof=p)
    p=prefix();p['native']=999
    check('wrong_current_prefix_native_is_held',[],'HELD_LAG_EVIDENCE','PREFIX_NATIVE_OR_TARGET_IDENTITY',proof=p)
    p=prefix();p['current_fact_pin']={}
    check('unbound_current_fact_cannot_prove_absence',[],'HELD_LAG_EVIDENCE','CURRENT_CERTIFIED_FACT_PIN_REQUIRED',proof=p)
    p=prefix();p['prefix_observation_sha256']=''
    check('current_prefix_fact_hash_required',[],'HELD_LAG_EVIDENCE','CURRENT_PREFIX_FACT_BINDING_MISSING',proof=p)
    check('duplicate_lag_rows_are_not_silently_deduplicated',[row(1),row(1)],'HELD_LAG_EVIDENCE','DUPLICATE_NATIVE_MONTH_ROWS')
    r=row(2)
    check('nearest_observed_month_cannot_replace_missing_calendar_month',[r],'HELD_LAG_EVIDENCE','EXACT_LAG_NATIVE_MONTH_IDENTITY')
    r=row(1);r['permaticker']=999
    check('wrong_lag_native_does_not_prove_missing',[r],'HELD_LAG_EVIDENCE','EXACT_LAG_NATIVE_MONTH_IDENTITY')
    r=row(1);r['source_observed_month_row']=False
    check('inserted_calendar_row_is_not_original_observation',[r],'HELD_LAG_EVIDENCE','ACTUAL_OBSERVED_LAG_ROW_AND_LOCATOR_REQUIRED')
    p=prefix();p['observed_count_through_target']=12;r=row(1,count=11);r['assumed_available_at']=None;r['nominal_price_quality_ready']=False
    out=check('known_low_historical_age_ignores_unknown_nominal_clock',[r],'FILTERED_AGE_LT12',proof=p)
    assert not any(d['role']=='lag_nominal_price'for d in out['dependencies'])
    assert out['ignored_uncertainties']
    p=prefix();p['observed_count_through_target']=12;r=row(1,count=11);r['assumed_available_at']=FUTURE
    check('known_low_age_not_polluted_by_late_price',[r],'FILTERED_AGE_LT12',proof=p)
    p=prefix();p['count_chain_verified']=False;r=row(1,price=4.0)
    check('known_low_price_ignores_unknown_historical_count',[r],'FILTERED_NOMINAL_LT5',proof=p)
    p=prefix();p['count_chain_known_at']=FUTURE;r=row(1,price=4.0)
    check('known_low_price_ignores_late_count_proof',[r],'FILTERED_NOMINAL_LT5',proof=p)
    p=prefix();p['count_chain_known_at']=None
    check('unknown_required_age_clock_is_not_borrowed_from_price',[row(1)],'HELD_LAG_EVIDENCE','HELD_OWN_AGE_CLOCK',proof=p)
    r=row(1);r['assumed_available_at']=None
    check('prefix_count_clock_cannot_supply_nominal_availability',[r],'HELD_LAG_EVIDENCE','HELD_OWN_NOMINAL_CLOCK')
    r=row(1);r['assumed_available_at']=FUTURE
    check('late_required_nominal_is_held',[r],'HELD_LAG_EVIDENCE','HELD_OWN_NOMINAL_CLOCK')
    r=row(1,count=0)
    check('invalid_zero_age_not_a_known_young_row',[r],'HELD_LAG_EVIDENCE','HELD_LAG_OBSERVED_COUNT_UNPROVED')
    r=row(1,count=1)
    check('impossible_count_jump_is_not_low_age_evidence',[r],'HELD_LAG_EVIDENCE','HELD_LAG_OBSERVED_COUNT_UNPROVED')
    r=row(1);r['vendor_left_censored']=True;r['firmage_value']=None;r['firmage_state']='SOURCE_NULL'
    check('left_censored_age_value_null_does_not_delete_lag',[r],'PRESENT_PREFILTER_PASS')
    r=row(1);r['last_observed_closeunadj']=None;r['nominal_price_quality_ready']=False
    check('unproved_nominal_null_is_unknown',[r],'HELD_LAG_EVIDENCE','HELD_LAG_TRUE_NOMINAL_NULL_UNPROVED')
    witness=dict(native=N,month=r['month'],field='last_observed_closeunadj',state='SOURCE_NULL',coverage_complete=True,
        non_price_quality_proven=True,unit='USD_PER_UNADJUSTED_CLASS_SHARE',known_at=LAG_KNOWN,evidence_pin=artificial_pin('true_null'))
    check('explicit_true_null_price_keeps_source_row',[r],'PRESENT_PREFILTER_PASS',witness=witness)
    witness['known_at']=FUTURE
    check('late_true_null_witness_cannot_pass',[r],'HELD_LAG_EVIDENCE','HELD_OWN_NOMINAL_CLOCK',witness=witness)
    r=row(1);r['endpoint_field_issue_mask']=64;r['nominal_price_quality_ready']=False;r['last_observed_closeunadj']=4.0
    check('bad_quality_low_price_is_not_known_filtered',[r],'HELD_LAG_EVIDENCE','HELD_OWN_NOMINAL_QUALITY_MASK')
    r=row(1);r['last_observed_closeunadj']=0.0;r['nominal_price_quality_ready']=False
    check('zero_price_domain_not_admitted_as_low_price',[r],'HELD_LAG_EVIDENCE')
    r=row(1);r['last_observed_closeunadj']=float('nan');r['nominal_price_quality_ready']=False
    check('nan_is_not_true_null_or_filtered_price',[r],'HELD_LAG_EVIDENCE')
    r=row(1);r['monthly_price_index_return_last_observed']=None;r['monthly_return_status']=2
    out=check('existing_return_null_is_not_absent_row',[r],'PRESENT_PREFILTER_PASS')
    assert out['return_value_is_null']is True and out['return_policy'].startswith('PENDING_')
    r=row(1);del r['monthly_price_index_return_last_observed']
    out=check('unsupplied_return_field_is_not_true_return_null',[r],'PRESENT_PREFILTER_PASS')
    assert out['return_field_present']is False and out['return_value_is_null']is False and out['return_policy']=='PENDING_UNSUPPLIED_RETURN_FIELD'
    evidence=[classify_lag(N,T,j,SIGNAL,prefix(),[row(j)])for j in range(1,6)]
    a=aggregate(current(),evidence)
    assert a['state_candidate']=='PENDING_REFERENCE_AND_RETURN_POLICY'and a['value']is None
    checks.append(dict(name='all_existing_rows_do_not_certify_finite_or_return_policy',status=a['state_candidate']))
    evidence[2]=classify_lag(N,T,3,SIGNAL,prefix(),[])
    r=row(1);r['assumed_available_at']=None
    evidence[0]=classify_lag(N,T,1,SIGNAL,prefix(),[r])
    a=aggregate(current(),evidence)
    assert a['state_candidate']=='SOURCE_NULL'and a['null_witness']['lag']==3
    checks.append(dict(name='one_reliable_absence_witness_dominates_unneeded_other_unknown',status=a['state_candidate']))
    for invalid,label in [(evidence[:4],'missing_lag'),(evidence[:4]+[evidence[0]],'duplicate_lag')]:
        try:aggregate(current(),invalid)
        except ValueError:pass
        else:raise AssertionError(label)
        checks.append(dict(name=label+'_aggregation_rejected',status='EXPECTED_REJECTION'))
    wrong=deepcopy(evidence);wrong[1]['target_month']='2010-02'
    try:aggregate(current(),wrong)
    except ValueError:pass
    else:raise AssertionError('mixed target accepted')
    checks.append(dict(name='mixed_target_evidence_rejected',status='EXPECTED_REJECTION'))
    bad=current();bad['latest_required_at']=FUTURE
    try:aggregate(bad,evidence)
    except ValueError:pass
    else:raise AssertionError('late current own PASS accepted')
    checks.append(dict(name='late_current_own_pass_rejected',status='EXPECTED_REJECTION'))
    assert 'qualification'not in inspect.signature(classify_lag).parameters
    try:classify_lag(N,T,1,SIGNAL,prefix(),[],qualification=1)
    except TypeError:pass
    else:raise AssertionError('past qualification accepted')
    checks.append(dict(name='interface_cannot_inject_past_qualification',status='EXPECTED_REJECTION'))
    for lag in [0,6,True]:
        try:calendar_lag(T,lag)
        except ValueError:pass
        else:raise AssertionError('bad lag accepted')
    assert calendar_lag('2010-01',5)=='2009-08'and calendar_lag('2020-02',2)=='2019-12'
    checks.append(dict(name='exact_calendar_domain_and_year_boundaries',status='PASSED'))
    ref=BINDINGS['stata_lag_helper'];raw=Path(ref['path']).read_bytes()
    assert len(raw)==ref['bytes']and sha256(raw).hexdigest()==ref['sha256']
    utility=ModuleType('_original_stata_pandas_calendar_lag_for_small_fixture');utility.__file__=ref['path']
    utility.pd=pd
    tree=ast.parse(raw)
    nodes=[n for n in tree.body if (isinstance(n,ast.FunctionDef)and n.name in ('_lag_interval','stata_multi_lag_pd'))or
           (isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='_LAG_FREQ_INTERVALS'for t in n.targets))]
    assert len(nodes)==3
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes,type_ignores=[])),ref['path']+':original_pandas_functions_only','exec'),vars(utility))
    dates=pd.date_range('2007-12-01','2010-01-01',freq='MS')
    source=pd.DataFrame(dict(permno=[N]*len(dates),time_avail_m=dates,ret=[0.07]*len(dates),
                            age=list(range(1,len(dates)+1)),prc=[10.0]*len(dates),past_output_eligible=[False]*len(dates)))
    def lagged(table):
        filtered=table[((table['prc'].abs()>=5)|table['prc'].isna())&(table['age']>=12)].copy()
        filtered['_observed']=True
        # Supported original helper path: caller supplies an explicitly complete
        # monthly grid, so fill_gaps=False needs no unavailable Polars package.
        grid=pd.date_range(filtered.time_avail_m.min(),filtered.time_avail_m.max(),freq='MS')
        complete=filtered.set_index('time_avail_m').reindex(grid)
        complete.index.name='time_avail_m'
        complete['permno']=N
        expanded=utility.stata_multi_lag_pd(complete.reset_index(),'permno','time_avail_m','ret',[1,2,3,4,5],prefix='l',fill_gaps=False)
        return expanded[expanded['time_avail_m']==pd.Timestamp('2010-01-01')].iloc[0]
    assert lagged(source)['l2_ret']==0.07
    checks.append(dict(name='original_helper_keeps_lag_from_past_nonoutput_month',status='PASSED'))
    low=source.copy();low.loc[low.time_avail_m==pd.Timestamp('2009-11-01'),'prc']=4.0
    # A literal preexisting0 on the soon-deleted row is not NULL filling. The
    # lag utility must still produce missing after that row is removed.
    low.loc[low.time_avail_m==pd.Timestamp('2009-11-01'),'ret']=0.0
    assert pd.isna(lagged(low)['l2_ret'])
    checks.append(dict(name='original_helper_deleted_prefilter_row_does_not_reappear_as_zero',status='PASSED'))
    absent=source[source.time_avail_m!=pd.Timestamp('2009-12-01')].copy()
    assert pd.isna(lagged(absent)['l1_ret'])and lagged(absent)['l2_ret']==0.07
    checks.append(dict(name='original_helper_calendar_gap_does_not_compress_observations',status='PASSED'))
    present_null=source.copy();present_null.loc[present_null.time_avail_m==pd.Timestamp('2009-12-01'),'ret']=float('nan')
    assert pd.isna(lagged(present_null)['l1_ret'])
    checks.append(dict(name='original_helper_does_not_adopt_existing_return_null_policy',status='PASSED'))
    missing_nominal=source.copy();missing_nominal.loc[missing_nominal.time_avail_m==pd.Timestamp('2009-11-01'),'prc']=float('nan')
    assert lagged(missing_nominal)['l2_ret']==0.07
    checks.append(dict(name='source_filter_true_missing_nominal_keeps_calendar_row',status='PASSED'))
    result=dict(status='PURE_LAG_GATE_AND_ORIGINAL_CALENDAR_HELPER_ARTIFICIAL_CASES_PASSED',check_count=len(checks),checks=checks,
        real_targets_evaluated=0,real_market_payload_opens=0,full_OSAP_predictor_script_executed=False,
        qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,final_factor_certified=False,formal_credit=0,
        original_helper_path='Unmodified stata_multi_lag_pd via source AST; supported fill_gaps=False with explicit complete pandas fixture grid',
        original_polars_gap_fill_verified=False,polars_installed=False)
    with(HERE/'TEST_RESULT.json').open('x')as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in result.items()if k!='checks'}))


if __name__=='__main__':run()
