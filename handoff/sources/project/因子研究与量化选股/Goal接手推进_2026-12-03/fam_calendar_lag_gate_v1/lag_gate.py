"""Pure FAM calendar-lag absence/filter gate; no past qualification or return math."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import json
import re

HERE=Path(__file__).resolve().parent
BINDINGS=json.loads((HERE/'SOURCE_BINDINGS.json').read_bytes())


def _load_owned_logic():
    for key in ('own_gate','own_source_bindings'):
        ref=BINDINGS[key];raw=Path(ref['path']).read_bytes()
        if len(raw)!=ref['bytes'] or sha256(raw).hexdigest()!=ref['sha256']:
            raise ValueError('FROZEN_OWN_HELPER_PIN:'+key)
    ref=BINDINGS['own_gate'];raw=Path(ref['path']).read_bytes()
    module=ModuleType('_fam_own_filter_logic_for_lag');module.__file__=ref['path']
    exec(compile(raw,ref['path'],'exec'),vars(module))
    return module


OWN=_load_owned_logic()
stamp=OWN.stamp


def month_number(value):
    if type(value)is not str or re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])',value)is None:
        raise ValueError('EXACT_CALENDAR_MONTH')
    year,month=map(int,value.split('-'))
    if year<1:raise ValueError('POSITIVE_CALENDAR_YEAR')
    return year*12+month-1


def calendar_lag(target_month,lag):
    if type(lag)is not int or not 1<=lag<=5:raise ValueError('ONLY_FIVE_MANDATORY_CALENDAR_LAGS')
    value=month_number(target_month)-lag
    year,offset=divmod(value,12)
    if year<1:raise ValueError('CALENDAR_LAG_OUTSIDE_DOMAIN')
    return f'{year:04d}-{offset+1:02d}'


def declared_pin(value):
    return (isinstance(value,dict) and type(value.get('path'))is str and Path(value['path']).is_absolute()
        and type(value.get('bytes'))is int and value['bytes']>=0
        and type(value.get('sha256'))is str and re.fullmatch('[0-9a-f]{64}',value['sha256'])is not None)


def _prefix_error(prefix,native,target_month,lag_month,cutoff):
    if not isinstance(prefix,dict) or prefix.get('native')!=native or prefix.get('target_month')!=target_month:
        return 'PREFIX_NATIVE_OR_TARGET_IDENTITY'
    if prefix.get('source_version')!=BINDINGS['source_version'] or type(prefix.get('snapshot_id'))is not str or not prefix['snapshot_id']:
        return 'PREFIX_SNAPSHOT_OR_SOURCE_VERSION'
    if prefix.get('complete')is not True or prefix.get('lookup_complete')is not True or prefix.get('unique_native_months')is not True:
        return 'NATIVE_PREFIX_OR_LOOKUP_INCOMPLETE'
    if prefix.get('row_retention')!='ALL_OBSERVED_NATIVE_MONTHS_NOT_OUTPUT_FILTERED':
        return 'PAST_OUTPUT_SUBSET_IS_NOT_LAG_INPUT'
    try:
        lower=month_number(prefix.get('coverage_start_month'))
        upper=month_number(prefix.get('coverage_end_month'))
    except ValueError:
        return 'PREFIX_COVERAGE_MONTH_FORMAT'
    if upper!=month_number(target_month) or prefix.get('prefix_asof_month')!=target_month:
        return 'PREFIX_NOT_CUT_AT_CURRENT_TARGET'
    if not lower<=month_number(lag_month)<=upper:
        return 'LAG_OUTSIDE_PROVEN_INPUT_COVERAGE'
    at=stamp(prefix.get('known_at'))
    if at is None or at>cutoff:return 'PREFIX_PROOF_UNKNOWN_OR_AFTER_CURRENT_DECISION'
    if type(prefix.get('observed_count_through_target'))is not int or prefix['observed_count_through_target']<0:
        return 'PREFIX_OBSERVATION_COUNT_TYPE'
    if type(prefix.get('count_chain_verified'))is not bool:
        return 'PREFIX_COUNT_CHAIN_CERTAINTY_TYPE'
    if type(prefix.get('prefix_observation_sha256'))is not str or re.fullmatch('[0-9a-f]{64}',prefix['prefix_observation_sha256'])is None:
        return 'CURRENT_PREFIX_FACT_BINDING_MISSING'
    if not declared_pin(prefix.get('current_fact_pin')):
        return 'CURRENT_CERTIFIED_FACT_PIN_REQUIRED'
    inputs=prefix.get('input_pins')
    if not isinstance(inputs,dict) or set(inputs)!={'prefix','monthly_extension'} or not all(declared_pin(ref)for ref in inputs.values()):
        return 'EXISTING_MONTHLY_INPUT_PIN_SET_REQUIRED'
    return None


def _nominal_fact(row,native,month,null_witness=None):
    fact=dict(native=native,month=month,state='UNKNOWN',value=row.get('last_observed_closeunadj'),
        known_at=row.get('assumed_available_at'),unit='USD_PER_UNADJUSTED_CLASS_SHARE',
        field_issue_mask=row.get('endpoint_field_issue_mask'),quality_ready=row.get('nominal_price_quality_ready'),
        explicit_source_null=False,non_price_quality_proven=False,reason='HELD_LAG_NOMINAL_UNKNOWN',
        proof=dict(endpoint_source_row_id=row['endpoint_source_row_id'],last_observed_date=str(row.get('last_observed_date'))))
    # A16's true combined flag is an admitted finite/positive/mask/clock proof;
    # OWN.nominal_status independently validates its value, mask and cutoff.
    if fact['quality_ready']is True and fact['value']is not None:
        fact['state']='VALID'
    elif fact['value']is None and fact['quality_ready']is False:
        witness=null_witness
        if (isinstance(witness,dict) and witness.get('native')==native and witness.get('month')==month and
            witness.get('field')=='last_observed_closeunadj' and witness.get('state')=='SOURCE_NULL' and
            witness.get('coverage_complete')is True and witness.get('non_price_quality_proven')is True and
            witness.get('unit')==fact['unit'] and declared_pin(witness.get('evidence_pin'))):
            times=[stamp(fact['known_at']),stamp(witness.get('known_at'))]
            if all(at is not None for at in times):
                fact.update(state='SOURCE_NULL',known_at=max(times).isoformat(),explicit_source_null=True,
                    non_price_quality_proven=True,reason=None,proof=dict(fact['proof'],null_witness=witness))
        if fact['state']=='UNKNOWN':fact['reason']='HELD_LAG_TRUE_NOMINAL_NULL_UNPROVED'
    elif fact['value']is None and fact['quality_ready']is True:
        fact['reason']='HELD_LAG_NOMINAL_VALUE_READINESS_CONFLICT'
    return fact


def classify_lag(native,target_month,lag,target_signal_at,prefix,lag_rows,nominal_null_witness=None):
    """Rows are the complete exact-key lookup for L, never a past output subset.

    Caller verifies actual buffers/pins, source completeness and the current
    prefix fact. This function validates the declared typed contract, not IO.
    """
    lag_month=calendar_lag(target_month,lag)
    result=dict(native=native,target_month=target_month,lag=lag,lag_month=lag_month,target_signal_at=target_signal_at,
        source_id=BINDINGS['source_id'],source_version=BINDINGS['source_version'],project_version=BINDINGS['project_version'],
        context_version=BINDINGS['context_version'],status='HELD_LAG_EVIDENCE',reason=None,
        terminal_null_witness=False,dependencies=[],own_uncertainties=[],ignored_uncertainties=[],
        latest_required_at=None,return_policy='PENDING_NOT_EVALUATED',return_value_evaluated=False,
        qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,final_factor_certified=False,formal_credit=0,
        actual_published_at=None,actual_available_at=None,input_buffer_admission_verified_by_this_gate=False)
    cutoff=stamp(target_signal_at)
    def held(reason):result['reason']=reason;return result
    def dependency(role,at,proof):
        result['dependencies'].append(dict(role=role,known_at=at.isoformat(),proof=proof))
        previous=stamp(result['latest_required_at'])
        result['latest_required_at']=max(previous,at).isoformat()if previous else at.isoformat()
    def fatal(status,reason):
        result.update(status=status,reason=reason,terminal_null_witness=True)
        used={p['role']for p in result['dependencies']}
        result['ignored_uncertainties']=[u for u in result['own_uncertainties']if u['role']not in used]
        return result
    if type(native)is not int or native<1 or cutoff is None:return held('TARGET_NATIVE_OR_CLOCK')
    if not '2010-01'<=target_month<='2025-12':return held('TARGET_OUTSIDE_APPROVED_CALENDAR_RANGE')
    error=_prefix_error(prefix,native,target_month,lag_month,cutoff)
    if error:return held(error)
    result['prefix_binding_sha256']=sha256(json.dumps(prefix,sort_keys=True,separators=(',',':'),default=str).encode()).hexdigest()
    result['snapshot_id']=prefix['snapshot_id']
    prefix_at=stamp(prefix['known_at'])
    dependency('complete_native_observation_lookup',prefix_at,dict(current_fact_pin=prefix['current_fact_pin'],
        prefix_observation_sha256=prefix['prefix_observation_sha256'],input_pins=prefix['input_pins'],
        coverage_start_month=prefix['coverage_start_month'],coverage_end_month=prefix['coverage_end_month'],
        row_retention=prefix['row_retention']))
    if type(lag_rows)is not list:return held('COMPLETE_EXACT_KEY_LOOKUP_LIST_REQUIRED')
    if len(lag_rows)>1:return held('DUPLICATE_NATIVE_MONTH_ROWS')
    if not lag_rows:return fatal('ABSENT_CONFIRMED','NO_OBSERVED_REQUIRED_CALENDAR_LAG_MONTH')
    row=lag_rows[0]
    if not isinstance(row,dict) or row.get('permaticker')!=native or row.get('month')!=lag_month:
        return held('EXACT_LAG_NATIVE_MONTH_IDENTITY')
    if row.get('source_observed_month_row')is not True or type(row.get('endpoint_source_row_id'))is not int or row['endpoint_source_row_id']<0:
        return held('ACTUAL_OBSERVED_LAG_ROW_AND_LOCATOR_REQUIRED')
    if row.get('actual_available_at')is not None or row.get('actual_published_at')is not None:
        return held('UNADOPTED_ACTUAL_PUBLICATION_CLAIM')
    count=row.get('vendor_observed_month_count')
    count_ok=(prefix['count_chain_verified']is True and type(count)is int and 1<=count<=prefix['observed_count_through_target'] and
        prefix['observed_count_through_target']-count<=lag)
    age=dict(native=native,month=lag_month,state='VALID'if count_ok else'UNKNOWN',count=count,
        prefix_complete=count_ok,known_at=prefix.get('count_chain_known_at'),
        left_censored_diagnostic=row.get('vendor_left_censored'),reason=None if count_ok else'HELD_LAG_OBSERVED_COUNT_UNPROVED',
        proof=dict(current_fact_pin=prefix['current_fact_pin'],prefix_observation_sha256=prefix['prefix_observation_sha256'],
            historical_endpoint_source_row_id=row['endpoint_source_row_id'],historical_observed_month_count=count,
            count_is_historical_row_value_not_current_minus_lag=True))
    nominal=_nominal_fact(row,native,lag_month,nominal_null_witness)
    age_known,age_error,age_at=OWN.age_status(age,native,lag_month,cutoff)
    price_known,price_error,price_at=OWN.nominal_status(nominal,native,lag_month,cutoff)
    result['vendor_left_censored_diagnostic']=row.get('vendor_left_censored')
    for role,error in [('lag_observed_age',age_error),('lag_nominal_price',price_error)]:
        if error:result['own_uncertainties'].append(dict(role=role,reason=error))
    if age_known and count<12:
        reason=OWN.price_age_filter(dict(vendor_observed_month_count=count))
        if reason!='EXCLUDED_AGE_LT12':raise ValueError('FROZEN_AGE_PREDICATE_DRIFT')
        dependency('lag_observed_age',age_at,age['proof'])
        return fatal('FILTERED_AGE_LT12',reason)
    if price_known and nominal['state']=='VALID'and abs(nominal['value'])<5:
        dependency('lag_nominal_price',price_at,dict(nominal['proof'],value=nominal['value'],unit=nominal['unit'],mask=nominal['field_issue_mask']))
        return fatal('FILTERED_NOMINAL_LT5','EXCLUDED_ABS_NOMINAL_LT5')
    if not age_known:return held(age_error)
    if not price_known:return held(price_error)
    decision=OWN.price_age_filter(dict(vendor_observed_month_count=count,nominal_price_state=nominal['state'],
        last_observed_closeunadj=nominal['value'],nominal_price_quality_ready=nominal['quality_ready']))
    if decision!='PASS':raise ValueError('FROZEN_PREFILTER_PASS_DRIFT')
    dependency('lag_observed_age',age_at,age['proof'])
    dependency('lag_nominal_price',price_at,dict(nominal['proof'],nominal_state=nominal['state'],unit=nominal['unit']))
    result.update(status='PRESENT_PREFILTER_PASS',reason='LAG_ROW_SURVIVES_SOURCE_PREFILTER',
        return_field_present='monthly_price_index_return_last_observed'in row,
        return_value_is_null=('monthly_price_index_return_last_observed'in row and row['monthly_price_index_return_last_observed']is None),
        return_status_diagnostic=row.get('monthly_return_status'),
        return_policy='PENDING_PRESENT_RETURN_POLICY_NO_NULL_TO_ZERO'if'monthly_price_index_return_last_observed'in row else'PENDING_UNSUPPLIED_RETURN_FIELD')
    return result


def aggregate(current_own_pass,lag_evidence):
    """One reliable mandatory missing-row witness is sufficient; never ranks."""
    if (current_own_pass.get('source_id')!=BINDINGS['source_id'] or
        current_own_pass.get('source_version')!=BINDINGS['source_version'] or
        current_own_pass.get('pre_filter_decision')!='PASS' or
        current_own_pass.get('factor_state_candidate')!='PENDING_REFERENCE'):
        raise ValueError('CURRENT_OWN_PASS_RECORD_REQUIRED')
    native=current_own_pass['native'];target=current_own_pass['month'];signal=current_own_pass['signal_available_at']
    if (type(native)is not int or native<1 or current_own_pass.get('context_version')!=OWN.BINDINGS['context_version'] or
        stamp(signal)is None or stamp(current_own_pass.get('latest_required_at'))is None or
        stamp(current_own_pass['latest_required_at'])>stamp(signal)):
        raise ValueError('CURRENT_OWN_PASS_IDENTITY_CONTEXT_OR_CLOCK')
    if len(lag_evidence)!=5 or {e.get('lag')for e in lag_evidence}!={1,2,3,4,5}:
        raise ValueError('EXACT_FIVE_UNCOMPRESSED_CALENDAR_LAGS_REQUIRED')
    bindings=set()
    for evidence in lag_evidence:
        if (evidence.get('native')!=native or evidence.get('target_month')!=target or
            evidence.get('lag_month')!=calendar_lag(target,evidence['lag']) or
            stamp(evidence.get('target_signal_at'))!=stamp(signal) or evidence.get('source_version')!=BINDINGS['source_version'] or
            evidence.get('context_version')!=BINDINGS['context_version']):
            raise ValueError('MIXED_TARGET_OR_CALENDAR_LAG_EVIDENCE')
        if 'prefix_binding_sha256'in evidence:bindings.add(evidence['prefix_binding_sha256'])
    if len(bindings)>1:raise ValueError('MIXED_CURRENT_PREFIX_SNAPSHOTS')
    fatal=[e for e in lag_evidence if e['terminal_null_witness']is True and e['status']in
           {'ABSENT_CONFIRMED','FILTERED_AGE_LT12','FILTERED_NOMINAL_LT5'}]
    result=dict(native=native,month=target,source_id=BINDINGS['source_id'],source_version=BINDINGS['source_version'],
        project_version=BINDINGS['project_version'],context_version=BINDINGS['context_version'],signal_available_at=signal,
        state_candidate='HELD_LAG_EVIDENCE',value=None,final_factor_certified=False,formal_credit=0,
        qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,return_policy_adopted=False,
        actual_published_at=None,actual_available_at=None,all_five_lag_diagnostics=lag_evidence)
    if fatal:
        chosen=min(fatal,key=lambda e:e['lag'])
        result.update(state_candidate='SOURCE_NULL',reason='REQUIRED_CALENDAR_LAG_ABSENT_OR_SOURCE_PREFILTERED',
            null_witness=chosen,latest_required_at=max(stamp(current_own_pass['latest_required_at']),stamp(chosen['latest_required_at'])).isoformat(),
            unrelated_unknown_lags_do_not_invalidate_sufficient_null=True)
    elif all(e['status']=='PRESENT_PREFILTER_PASS'for e in lag_evidence):
        result.update(state_candidate='PENDING_REFERENCE_AND_RETURN_POLICY',reason='ALL_FIVE_ROWS_SURVIVE_NO_FACTOR_MATH_OR_RANK')
    else:
        result['reason']='NO_SUFFICIENT_NULL_WITNESS_AND_REQUIRED_LAG_EVIDENCE_UNRESOLVED'
    return result
