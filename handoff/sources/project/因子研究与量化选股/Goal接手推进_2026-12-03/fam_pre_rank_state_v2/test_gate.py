"""Artificial FAM own-filter behavior and frozen pure-predicate agreement only."""
from copy import deepcopy
from datetime import date
from pathlib import Path
import json

from gate import evaluate,price_age_filter,BINDINGS
from input_adapter import adapt,UNIT,FIRMAGE_CONTEXT

HERE = Path(__file__).resolve().parent
NATIVE=1004
MONTH='2020-12'
KNOWN='2021-01-04T21:00:00+00:00'
SIGNAL='2021-01-04T21:00:01+00:00'
FUTURE='2021-02-01T21:00:00+00:00'


def fixtures(count=20,price=10.0):
    fact=dict(native=NATIVE,period='202012',source_id='OSAP:2026.10:FirmAge',source_version=BINDINGS['source_version'],
        context_version=FIRMAGE_CONTEXT,signal_available_at=SIGNAL,own_qualification=dict(state=1,known_at=KNOWN),
        observed_prefix_count=count,prefix_complete=True,prefix_observation_sha256='ARTIFICIAL_PREFIX',
        target_observation='OBSERVED',target_input_ordinal=71,input_bundle={'kind':'ARTIFICIAL_BUNDLE'},
        latest_input_available_at=KNOWN,state='FINITE',value=count,reason='FINITE_VENDOR_OBSERVED_MONTH_COUNT')
    row=dict(permaticker=NATIVE,month=MONTH,vendor_observed_month_count=count,vendor_history_origin=date(2019,5,1),
        vendor_left_censored=False,last_observed_closeunadj=price,nominal_price_quality_ready=True,
        last_observed_date=date(2020,12,30),last_price_is_calendar_final_session=False,
        endpoint_source_row_id=71,endpoint_field_issue_mask=0,assumed_available_at=KNOWN)
    return fact,row


def null_proof():
    return dict(native=NATIVE,month=MONTH,field='last_observed_closeunadj',state='SOURCE_NULL',
        coverage_complete=True,non_price_quality_proven=True,unit=UNIT,known_at=KNOWN,
        locator='ARTIFICIAL_EXPLICIT_SOURCE_NULL')


def run():
    checks=[]
    def check(name,packet,decision,reason=None,*,factor=None,used=None,not_used=None):
        result=evaluate(**packet)
        assert result['pre_filter_decision']==decision,(name,result)
        if reason is not None:assert result['pre_filter_reason']==reason,(name,result)
        if factor is not None:assert result['factor_state_candidate']==factor,(name,result)
        roles={r['role']for r in result['dependencies']}
        if used:assert set(used)<=roles,(name,roles)
        if not_used:assert not set(not_used)&roles,(name,roles)
        assert result['qcut_calls']==result['momentum_calls']==result['return_zero_fill_calls']==0
        assert result['factor_value'] is None and result['factor_value_computed'] is False
        assert result['factor_state_certified'] is result['accepted_or_posted'] is False
        if result['latest_required_at'] is not None:assert result['latest_required_at']<=SIGNAL
        checks.append(dict(name=name,decision=decision,factor_state_candidate=result['factor_state_candidate']))
        return result

    f,r=fixtures();p=adapt(f,r)
    check('pass_is_pending_reference_not_finite',p,'PASS',factor='PENDING_REFERENCE')
    for count in [1,11,12,20]:
        for price in [0.01,4.999,5.0,10.0]:
            f,r=fixtures(count,price);packet=adapt(f,r)
            expected=price_age_filter(dict(vendor_observed_month_count=count,nominal_price_state='VALID',
                last_observed_closeunadj=price,nominal_price_quality_ready=True))
            result=check(f'pure_predicate_age{count}_price{price}',packet,'PASS'if expected=='PASS'else'EXCLUDE',
                'OWN_SOURCE_FILTERS_PASS_REFERENCE_NOT_EVALUATED'if expected=='PASS'else expected)
            assert result['pure_predicate_calls']==1
    f,r=fixtures(11);r['last_observed_closeunadj']=None;r['nominal_price_quality_ready']=False
    p=adapt(f,r)
    check('known_low_age_ignores_unproved_price_null',p,'EXCLUDE','EXCLUDED_AGE_LT12',factor='SOURCE_NULL',
          used=['own_observed_age'],not_used=['own_nominal_price'])
    f,r=fixtures(11);p=adapt(f,r);p['nominal']['known_at']=FUTURE
    result=check('known_low_age_ignores_late_nominal_fact',p,'EXCLUDE','EXCLUDED_AGE_LT12',not_used=['own_nominal_price'])
    assert result['ignored_own_uncertainties'][0]['role']=='own_nominal_price'
    f,r=fixtures(20,4);f['prefix_complete']=False;f['latest_input_available_at']=None
    check('known_low_price_ignores_unknown_age_prefix',adapt(f,r),'EXCLUDE','EXCLUDED_ABS_NOMINAL_LT5',
          used=['own_nominal_price'],not_used=['own_observed_age'])
    f,r=fixtures(20,4);f['latest_input_available_at']=FUTURE
    check('known_low_price_ignores_late_whole_prefix',adapt(f,r),'EXCLUDE','EXCLUDED_ABS_NOMINAL_LT5',not_used=['own_observed_age'])
    f,r=fixtures();f['target_observation']='CONFIRMED_NO_OBSERVATION';f['target_input_ordinal']=None
    p=adapt(f,None)
    check('proven_no_current_observation_ignores_unsupplied_price',p,'EXCLUDE','NO_OBSERVED_TARGET_MONTH',factor='SOURCE_NULL',not_used=['own_nominal_price','own_observed_age'])
    f['prefix_complete']=False
    check('absence_without_complete_proof_is_held',adapt(f,None),'HELD',factor='HELD')
    f,r=fixtures();f['target_observation']='UNKNOWN';f['prefix_complete']=False;f['latest_input_available_at']=None
    check('unknown_observation_not_null',adapt(f,None),'HELD',factor='HELD')
    f,r=fixtures();r['last_observed_closeunadj']=None;r['nominal_price_quality_ready']=False
    check('unproved_missing_nominal_is_not_true_null',adapt(f,r),'HELD','HELD_NOMINAL_TRUE_NULL_NOT_DISTINGUISHED_BY_A16',factor='HELD')
    p=adapt(f,r,nominal_null_proof=null_proof())
    check('true_source_null_nominal_passes_price_filter',p,'PASS',factor='PENDING_REFERENCE')
    expected=price_age_filter(dict(vendor_observed_month_count=20,nominal_price_state='SOURCE_NULL',last_observed_closeunadj=None,nominal_price_quality_ready=False))
    assert expected=='PASS'
    proof=null_proof();proof['known_at']=FUTURE
    check('late_null_proof_cannot_pass',adapt(f,r,nominal_null_proof=proof),'HELD','HELD_OWN_NOMINAL_CLOCK')
    proof=null_proof();proof['native']=999
    check('wrong_null_witness_identity_stays_unknown',adapt(f,r,nominal_null_proof=proof),'HELD','HELD_NOMINAL_TRUE_NULL_NOT_DISTINGUISHED_BY_A16')
    f,r=fixtures();r['nominal_price_quality_ready']=False
    check('unknown_nominal_quality_is_held_not_exclusion',adapt(f,r),'HELD','HELD_NOMINAL_PRICE_QUALITY_OR_DOMAIN')
    f,r=fixtures(20,4);r['endpoint_field_issue_mask']=64;r['nominal_price_quality_ready']=False
    check('bad_nominal_field_mask_does_not_prove_low_price',adapt(f,r),'HELD','HELD_OWN_NOMINAL_QUALITY_MASK')
    f,r=fixtures();r['last_observed_closeunadj']=float('nan');r['nominal_price_quality_ready']=False
    check('nan_not_collapsed_to_source_null',adapt(f,r),'HELD','HELD_NOMINAL_NONFINITE_OR_UNPROVED_NULL')
    f,r=fixtures();r['last_observed_closeunadj']=0.0;r['nominal_price_quality_ready']=False
    check('unadmitted_zero_nominal_domain_is_held',adapt(f,r),'HELD','HELD_NOMINAL_PRICE_QUALITY_OR_DOMAIN')
    f,r=fixtures();f.update(state='SOURCE_NULL',value=None,reason='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED');r['vendor_left_censored']=True;r['vendor_history_origin']=date(1997,12,31)
    p=adapt(f,r)
    check('firmage_left_censor_null_does_not_exclude_FAM',p,'PASS',factor='PENDING_REFERENCE')
    assert p['age']['count']==20 and p['age']['left_censored_diagnostic'] is True
    f,r=fixtures(11);f.update(state='SOURCE_NULL',value=None,reason='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED');r['vendor_left_censored']=True
    check('left_censor_with_true_low_observed_count_excludes_only_for_age',adapt(f,r),'EXCLUDE','EXCLUDED_AGE_LT12')
    f,r=fixtures();f['prefix_complete']=False;f['latest_input_available_at']=None
    check('unknown_age_cannot_pass_on_high_known_price',adapt(f,r),'HELD','HELD_OWN_AGE_PREFIX_UNKNOWN')
    f,r=fixtures();f['own_qualification']['state']=2
    check('own_unknown_qualification_is_held_before_local_filters',adapt(f,r),'HELD','HELD_OWN_QUALIFICATION_STATE_OR_CLOCK')
    f,r=fixtures(11);f['own_qualification']['known_at']=FUTURE
    check('late_own_qualification_is_not_local_null',adapt(f,r),'HELD','HELD_OWN_QUALIFICATION_STATE_OR_CLOCK')
    f,r=fixtures();f['own_qualification']['state']=0
    check('known_nonoutput_is_not_a_factor_null',adapt(f,r),'OUTSIDE_OUTPUT_SCOPE','KNOWN_NOT_OUTPUT_ELIGIBLE')
    f,r=fixtures();f['own_qualification']['state']=True
    check('boolean_qualification_not_integer_state',adapt(f,r),'HELD','HELD_OWN_QUALIFICATION_STATE_OR_CLOCK')
    f,r=fixtures();r['last_price_is_calendar_final_session']=False
    check('FAM_uses_last_observed_nominal_not_strict_month_end_filter',adapt(f,r),'PASS',factor='PENDING_REFERENCE')
    f,r=fixtures();r['vendor_observed_month_count']=999
    check('raw_count_mismatch_does_not_certify_age',adapt(f,r),'HELD','HELD_OBSERVED_COUNT_INPUT_MISMATCH')
    f,r=fixtures();p=adapt(f,r);p['age']['known_at']=None
    check('unknown_required_age_clock_is_held',p,'HELD','HELD_OWN_AGE_CLOCK')
    f,r=fixtures();p=adapt(f,r);p['nominal']['known_at']=FUTURE
    check('unknown_required_nominal_clock_is_held',p,'HELD','HELD_OWN_NOMINAL_CLOCK')
    f,r=fixtures();r['last_observed_closeunadj']=None;r['nominal_price_quality_ready']=True
    check('inconsistent_readiness_cannot_become_true_null',adapt(f,r,nominal_null_proof=null_proof()),'HELD','HELD_NOMINAL_VALUE_READINESS_CONFLICT')
    f,r=fixtures();r['nominal_price_quality_ready']=None
    check('unknown_nominal_quality_flag_type_is_held',adapt(f,r),'HELD','HELD_NOMINAL_QUALITY_FLAG_TYPE')
    for name,change,error in [
        ('wrong_month_join',lambda f,r:r.update(month='2020-11'),'NATIVE_MONTH_JOIN_MISMATCH'),
        ('wrong_endpoint_ordinal',lambda f,r:r.update(endpoint_source_row_id=999),'OBSERVED_ENDPOINT_ORDINAL_JOIN_MISMATCH'),
        ('absence_contradicted',lambda f,r:f.update(target_observation='CONFIRMED_NO_OBSERVATION'),'ABSENCE_CONTRADICTED_BY_MONTHLY_ROW'),
        ('old_D53_context_not_admitted',lambda f,r:f.update(context_version='OLD_D53'),'ONLY_ACCEPTED_FIRMAGE_V2_FACTS')]:
        f,r=fixtures();change(f,r)
        try:adapt(f,r)
        except ValueError as exc:assert error in str(exc)
        else:raise AssertionError(name+' accepted')
        checks.append(dict(name=name,result='EXPECTED_REJECTION'))
    result=dict(status='ARTIFICIAL_OWN_GATE_BEHAVIOR_AND_PURE_PREDICATE_AGREEMENT_PASSED',
        checks=checks,check_count=len(checks),real_targets_evaluated=0,real_market_payload_opens=0,
        qcut_calls=0,factor_formula_calls=0,return_zero_fill_calls=0,formal_credit=0)
    with (HERE/'TEST_RESULT.json').open('x')as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in result.items()if k!='checks'}))


if __name__=='__main__':run()
