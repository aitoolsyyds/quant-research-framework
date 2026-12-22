"""Map already accepted FirmAge facts and A16 monthly rows into own FAM gates.

No Parquet/gzip reader or factor arithmetic is introduced. Caller admits exact
artifact pins and iterates existing per-bucket inputs; this adapter performs no IO.
"""
from math import isfinite
from gate import BINDINGS, stamp

FIRMAGE_CONTEXT = 'REAL_FIRMAGE_OWN_ELIGIBILITY_AND_COMPLETE_NATIVE_OBSERVATION_PREFIX_V2'
UNIT = 'USD_PER_UNADJUSTED_CLASS_SHARE'


def _identity(native,month):
    return dict(native=native,month=month)


def adapt(fact,monthly_row=None,*,fact_artifact=None,monthly_artifact=None,nominal_null_proof=None):
    if fact.get('source_id') != 'OSAP:2026.10:FirmAge' or fact.get('context_version') != FIRMAGE_CONTEXT:
        raise ValueError('ONLY_ACCEPTED_FIRMAGE_V2_FACTS')
    if fact.get('source_version') != BINDINGS['source_version']:
        raise ValueError('FROZEN_SOURCE_VERSION')
    native = fact['native']
    period = fact['period']
    if type(period) is not str or len(period) != 6 or not period.isdigit():
        raise ValueError('FIRMAGE_PERIOD_FORMAT')
    month = period[:4]+'-'+period[4:]
    signal = fact['signal_available_at']
    if monthly_row is not None and (monthly_row.get('permaticker') != native or monthly_row.get('month') != month):
        raise ValueError('NATIVE_MONTH_JOIN_MISMATCH')
    if monthly_row is not None and fact.get('target_observation') == 'OBSERVED':
        expected_ordinal = fact.get('target_input_ordinal')
        if type(expected_ordinal) is not int or type(monthly_row.get('endpoint_source_row_id')) is not int or monthly_row['endpoint_source_row_id'] != expected_ordinal:
            raise ValueError('OBSERVED_ENDPOINT_ORDINAL_JOIN_MISMATCH')
    identity = _identity(native,month)
    provenance = dict(firmage_artifact=fact_artifact,monthly_artifact=monthly_artifact,input_bundle=fact.get('input_bundle'),
        prefix_observation_sha256=fact.get('prefix_observation_sha256'),
        input_admission_verified_by_this_adapter=False)
    qualification = dict(identity,state=fact['own_qualification']['state'],known_at=fact['own_qualification']['known_at'],
        proof=dict(kind='EXISTING_OWN_QUALIFICATION',**provenance))
    prefix_complete = fact.get('prefix_complete') is True
    age_at = fact.get('latest_input_available_at')
    count = fact.get('observed_prefix_count')
    age = dict(identity,state='UNKNOWN',count=count,known_at=age_at,prefix_complete=prefix_complete,
        left_censored_diagnostic=None,reason='HELD_OWN_AGE_PREFIX_UNKNOWN',
        proof=dict(kind='EXISTING_OBSERVED_PREFIX_COUNT_NOT_FIRMAGE_VALUE',**provenance))
    target = fact.get('target_observation')
    observation_clocks = []
    if prefix_complete and stamp(age_at) is not None:
        observation_clocks.append(stamp(age_at))
    if target == 'OBSERVED' and monthly_row is not None and stamp(monthly_row.get('assumed_available_at')) is not None:
        observation_clocks.append(stamp(monthly_row['assumed_available_at']))
    observed_at = min(observation_clocks).isoformat() if observation_clocks else None
    observation = dict(identity,state=target,known_at=observed_at,complete=prefix_complete,
        target_absence_proven=target=='CONFIRMED_NO_OBSERVATION' and prefix_complete,
        proof=dict(kind='ACCEPTED_TARGET_OBSERVATION_CENSUS',target_input_ordinal=fact.get('target_input_ordinal'),
                   clock_basis='Earliest admitted proof of current presence; absence uses complete prefix only',
                   firmage_prefix_clock=age_at,monthly_endpoint_clock=monthly_row.get('assumed_available_at') if monthly_row is not None else None,**provenance))
    if target == 'CONFIRMED_NO_OBSERVATION' and monthly_row is not None:
        raise ValueError('ABSENCE_CONTRADICTED_BY_MONTHLY_ROW')
    if target == 'OBSERVED' and prefix_complete and type(count) is int and count >= 1:
        age['state'] = 'VALID'
        age['reason'] = None
        if monthly_row is not None:
            if type(monthly_row.get('vendor_observed_month_count')) is not int or monthly_row['vendor_observed_month_count'] != count:
                age.update(state='UNKNOWN',reason='HELD_OBSERVED_COUNT_INPUT_MISMATCH')
            age['left_censored_diagnostic'] = monthly_row.get('vendor_left_censored')
    # FirmAge.value and FirmAge.state/reason are intentionally not consulted.
    # In particular its left-boundary NULL is not FAM's observed-age exclusion.
    nominal = dict(identity,state='UNKNOWN',value=None,known_at=None,unit=UNIT,field_issue_mask=None,
        quality_ready=False,reason='HELD_NOMINAL_ROW_UNSUPPLIED',explicit_source_null=False,
        non_price_quality_proven=False,proof=dict(kind='A16_CURRENT_OBSERVED_NOMINAL_ENDPOINT',**provenance))
    if monthly_row is not None:
        value = monthly_row.get('last_observed_closeunadj')
        bits = monthly_row.get('endpoint_field_issue_mask')
        ready = monthly_row.get('nominal_price_quality_ready')
        at = monthly_row.get('assumed_available_at')
        nominal.update(value=value,known_at=at,field_issue_mask=bits,quality_ready=ready,
            proof=dict(nominal['proof'],endpoint_source_row_id=monthly_row.get('endpoint_source_row_id'),
                       last_observed_date=str(monthly_row.get('last_observed_date')),
                       last_price_is_calendar_final_session=monthly_row.get('last_price_is_calendar_final_session')))
        if type(ready) is not bool:
            nominal['reason'] = 'HELD_NOMINAL_QUALITY_FLAG_TYPE'
        elif type(bits) is not int or bits & 832:
            nominal['reason'] = 'HELD_NOMINAL_PRICE_QUALITY_MASK'
        elif ready is True and type(value) in (int,float) and isfinite(value) and value > 0:
            nominal.update(state='VALID',reason=None)
        elif value is None and ready is True:
            nominal['reason'] = 'HELD_NOMINAL_VALUE_READINESS_CONFLICT'
        elif value is None:
            # A16's combined readiness bit does not identify genuine source NULL.
            # Accept this branch only with a separate explicit null/quality/clock
            # witness; an absent price, NaN or false combined bit is insufficient.
            proof = nominal_null_proof
            if (isinstance(proof,dict) and proof.get('native') == native and proof.get('month') == month and
                proof.get('field') == 'last_observed_closeunadj' and proof.get('state') == 'SOURCE_NULL' and
                proof.get('coverage_complete') is True and proof.get('non_price_quality_proven') is True and
                proof.get('unit') == UNIT and stamp(proof.get('known_at')) is not None):
                clocks = [stamp(at),stamp(proof['known_at'])]
                if all(clock is not None for clock in clocks):
                    nominal.update(state='SOURCE_NULL',known_at=max(clocks).isoformat(),reason=None,
                        explicit_source_null=True,non_price_quality_proven=True,
                        proof=dict(nominal['proof'],explicit_null_witness=proof))
            if nominal['state'] != 'SOURCE_NULL':
                nominal['reason'] = 'HELD_NOMINAL_TRUE_NULL_NOT_DISTINGUISHED_BY_A16'
        elif type(value) not in (int,float) or not isfinite(value):
            nominal['reason'] = 'HELD_NOMINAL_NONFINITE_OR_UNPROVED_NULL'
        else:
            nominal['reason'] = 'HELD_NOMINAL_PRICE_QUALITY_OR_DOMAIN'
    return dict(native=native,month=month,signal_available_at=signal,qualification=qualification,
                observation=observation,age=age,nominal=nominal)
