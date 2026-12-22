"""FAM own pre-rank filters only. No qcut, return_value, momentum or dataset reader."""
from datetime import datetime
from hashlib import sha256
from math import isfinite
from pathlib import Path
import ast
import json
import math
import re

HERE = Path(__file__).resolve().parent
BINDINGS = json.loads((HERE/'SOURCE_BINDINGS.json').read_bytes())


def _load_pure_predicate():
    ref = BINDINGS['pins']['pure_kernel']
    raw = Path(ref['path']).read_bytes()
    if len(raw) != ref['bytes'] or sha256(raw).hexdigest() != ref['sha256']:
        raise ValueError('FROZEN_PRICE_AGE_PREDICATE_PIN')
    node, = [n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name == 'price_age_filter']
    namespace = {'math':math}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[node],type_ignores=[])),ref['path']+':pure_price_age_filter_only','exec'),namespace)
    return namespace['price_age_filter']


price_age_filter = _load_pure_predicate()


def stamp(value):
    try:
        result = datetime.fromisoformat(value) if isinstance(value,str) else value
    except ValueError:
        return None
    return result if isinstance(result,datetime) and result.utcoffset() is not None else None


def valid_identity(fact,native,month):
    return isinstance(fact,dict) and fact.get('native') == native and fact.get('month') == month


def age_status(fact,native,month,signal):
    if not valid_identity(fact,native,month):
        return False,'HELD_OWN_AGE_IDENTITY',None
    at = stamp(fact.get('known_at'))
    if fact.get('state') != 'VALID' or fact.get('prefix_complete') is not True:
        return False,fact.get('reason') or 'HELD_OWN_AGE_PREFIX_UNKNOWN',None
    count = fact.get('count')
    if type(count) is not int or count < 1:
        return False,'HELD_OWN_AGE_TYPE',None
    if at is None or at > signal:
        return False,'HELD_OWN_AGE_CLOCK',None
    return True,None,at


def nominal_status(fact,native,month,signal):
    if not valid_identity(fact,native,month):
        return False,'HELD_OWN_NOMINAL_IDENTITY',None
    at = stamp(fact.get('known_at'))
    if at is None or at > signal:
        return False,'HELD_OWN_NOMINAL_CLOCK',None
    if fact.get('unit') != 'USD_PER_UNADJUSTED_CLASS_SHARE':
        return False,'HELD_OWN_NOMINAL_UNIT',None
    bits = fact.get('field_issue_mask')
    if type(bits) is not int or bits & 832:
        return False,'HELD_OWN_NOMINAL_QUALITY_MASK',None
    state = fact.get('state')
    if state == 'SOURCE_NULL':
        if fact.get('value') is not None or fact.get('explicit_source_null') is not True or fact.get('non_price_quality_proven') is not True:
            return False,'HELD_NOMINAL_TRUE_NULL_UNPROVED',None
        return True,None,at
    if state != 'VALID':
        return False,fact.get('reason') or 'HELD_OWN_NOMINAL_UNKNOWN',None
    value = fact.get('value')
    # Current admitted A16 nominal quality requires a finite positive physical
    # price, mask832 clear and modeled clock ready. Source abs() is retained by
    # the pure predicate; unadmitted negative/domain-bad inputs remain HELD.
    if fact.get('quality_ready') is not True or type(value) not in (int,float) or not isfinite(value) or value <= 0:
        return False,'HELD_OWN_NOMINAL_QUALITY_OR_DOMAIN',None
    return True,None,at


def evaluate(native,month,signal_available_at,qualification,observation,age,nominal):
    result = dict(native=native,month=month,source_id=BINDINGS['source_id'],source_version=BINDINGS['source_version'],
        project_version=BINDINGS['project_version'],context_version=BINDINGS['context_version'],
        signal_available_at=signal_available_at,pre_filter_decision='HELD',pre_filter_reason=None,
        factor_state_candidate='HELD',factor_value=None,factor_value_computed=False,
        final_factor_state_determined=False,factor_state_certified=False,rank_pool_required=None,
        vendor_left_censored_diagnostic=age.get('left_censored_diagnostic') if isinstance(age,dict) else None,
        dependencies=[],own_uncertainties=[],ignored_own_uncertainties=[],latest_required_at=None,
        qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,pure_predicate_calls=0,
        actual_published_at=None,actual_available_at=None,accepted_or_posted=False,efficacy_authorized=False,effects=False)
    signal = stamp(signal_available_at)

    def held(reason):
        result['pre_filter_reason'] = reason
        return result

    def add_dependency(role,fact,at):
        fields = {'own_qualification':['state'], 'own_target_absence':['state','complete','target_absence_proven'],
            'own_target_observation':['state'], 'own_observed_age':['count','prefix_complete','left_censored_diagnostic'],
            'own_nominal_price':['state','value','unit','field_issue_mask','quality_ready','explicit_source_null','non_price_quality_proven']}
        result['dependencies'].append(dict(role=role,known_at=at.isoformat(),proof=fact.get('proof'),
            facts={name:fact.get(name) for name in fields[role]}))
        current = stamp(result['latest_required_at'])
        result['latest_required_at'] = max(at,current).isoformat() if current else at.isoformat()

    def exclude(reason):
        used = {d['role'] for d in result['dependencies']}
        result['ignored_own_uncertainties'] = [u for u in result['own_uncertainties'] if u['role'] not in used]
        result.update(pre_filter_decision='EXCLUDE',pre_filter_reason=reason,
            factor_state_candidate='SOURCE_NULL',final_factor_state_determined=True,rank_pool_required=False)
        return result

    if type(native) is not int or native < 1 or signal is None or type(month) is not str or re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])',month) is None:
        return held('HELD_OUTPUT_IDENTITY_OR_SIGNAL_CLOCK')
    if not valid_identity(qualification,native,month):
        return held('HELD_OWN_QUALIFICATION_IDENTITY')
    qclock = stamp(qualification.get('known_at'))
    if qclock is None or qclock > signal or type(qualification.get('state')) is not int or qualification.get('state') not in (0,1):
        return held('HELD_OWN_QUALIFICATION_STATE_OR_CLOCK')
    add_dependency('own_qualification',qualification,qclock)
    if qualification['state'] == 0:
        result.update(pre_filter_decision='OUTSIDE_OUTPUT_SCOPE',pre_filter_reason='KNOWN_NOT_OUTPUT_ELIGIBLE',
                      factor_state_candidate=None,rank_pool_required=False)
        return result
    if not valid_identity(observation,native,month):
        return held('HELD_TARGET_OBSERVATION_IDENTITY')
    oclock = stamp(observation.get('known_at'))
    if oclock is None or oclock > signal:
        return held('HELD_TARGET_OBSERVATION_CLOCK')
    if observation.get('state') == 'CONFIRMED_NO_OBSERVATION':
        if observation.get('complete') is not True or observation.get('target_absence_proven') is not True:
            return held('HELD_UNPROVED_TARGET_ABSENCE')
        add_dependency('own_target_absence',observation,oclock)
        return exclude('NO_OBSERVED_TARGET_MONTH')
    if observation.get('state') != 'OBSERVED':
        return held(observation.get('reason') or 'HELD_TARGET_OBSERVATION_UNKNOWN')
    add_dependency('own_target_observation',observation,oclock)
    age_known,age_error,age_clock = age_status(age,native,month,signal)
    price_known,price_error,price_clock = nominal_status(nominal,native,month,signal)
    if age_error:
        result['own_uncertainties'].append(dict(role='own_observed_age',reason=age_error))
    if price_error:
        result['own_uncertainties'].append(dict(role='own_nominal_price',reason=price_error))
    if age_known and age['count'] < 12:
        # Original predicate short-circuits before any nominal-price access.
        row = dict(vendor_observed_month_count=age['count'])
        reason = price_age_filter(row)
        result['pure_predicate_calls'] += 1
        if reason != 'EXCLUDED_AGE_LT12':
            raise ValueError('PURE_AGE_PREDICATE_DRIFT')
        add_dependency('own_observed_age',age,age_clock)
        return exclude(reason)
    if price_known and nominal['state'] == 'VALID' and abs(nominal['value']) < 5:
        # A proven false price conjunct excludes even if age is unresolved.
        # No fake count is passed to the source predicate. The source's
        # pre-rank filter is (age>=12 AND price-pass), so price-false is decisive.
        add_dependency('own_nominal_price',nominal,price_clock)
        if age_known:
            reason = price_age_filter(dict(vendor_observed_month_count=age['count'],
                nominal_price_state='VALID',last_observed_closeunadj=nominal['value'],nominal_price_quality_ready=True))
            result['pure_predicate_calls'] += 1
            if reason != 'EXCLUDED_ABS_NOMINAL_LT5':
                raise ValueError('PURE_PRICE_PREDICATE_DRIFT')
        return exclude('EXCLUDED_ABS_NOMINAL_LT5')
    if not age_known:
        return held(age_error)
    if not price_known:
        return held(price_error)
    add_dependency('own_observed_age',age,age_clock)
    add_dependency('own_nominal_price',nominal,price_clock)
    row = dict(vendor_observed_month_count=age['count'],nominal_price_state=nominal['state'],
        last_observed_closeunadj=nominal.get('value'),nominal_price_quality_ready=nominal.get('quality_ready',False))
    reason = price_age_filter(row)
    result['pure_predicate_calls'] += 1
    if reason != 'PASS':
        raise ValueError('UNEXPECTED_FROZEN_PREDICATE_OUTCOME:' + reason)
    result.update(pre_filter_decision='PASS',pre_filter_reason='OWN_SOURCE_FILTERS_PASS_REFERENCE_NOT_EVALUATED',
        factor_state_candidate='PENDING_REFERENCE',rank_pool_required=True)
    return result
