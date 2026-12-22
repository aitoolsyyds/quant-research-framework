"""Artificial state and dependency regression cases; no prepared market payload."""
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import json
import sys

from oracle_adapter import MASKS, evaluate, frozen_module
from materialize_samples import narrow_index

HERE = Path(__file__).resolve().parent


def run():
    ready = json.loads((HERE/'READY.json').read_bytes())
    specs = {x['source_id']:x for x in json.loads((HERE/'SIX_FROZEN_SOURCE_SPECS.json').read_bytes())}
    declared = {x['source_id']:x for x in ready['sources']}
    modules = {}
    for row in ready['sources']:
        ref = row['independent_oracle']
        modules.setdefault(ref['path'], frozen_module(ref, '_other6_fixture_' + ref['sha256']))
    native = 1004
    start = date(2010,1,1)
    calendar = []
    rows = {}
    for i in range(40):
        day = start + timedelta(days=i)
        close = datetime.combine(day,time(21),timezone.utc)
        following = close + timedelta(days=1)
        calendar.append(dict(date=day.isoformat(),close_at=close.isoformat(),ready_at=following.isoformat()))
        row = dict(native_security_id=native,source_namespace_id=1,source_row_id=i,date=day.isoformat(),
            open=10.0+i/4,high=14.0+i/4,low=8.0+i/4,close=12.0+i/4,volume=100.0+3*i,
            field_issue_mask=0,assumed_available_at=following.isoformat(),published_at=None,available_at=None)
        for field in MASKS:
            row[field+'_purpose_quality_ready'] = True
            row[field+'_domain_ready'] = True
        rows[day.isoformat()] = row
    endpoint = calendar[-1]['date']
    report = []

    def check(name, suffix, change=None, *, state=None, exact=None, covered=True, dependency_count=None, reason=None, error=None):
        physical = deepcopy(rows)
        if change:
            change(physical)
        sid = 'FORMULAIC101:' + suffix
        sample = dict(key=[endpoint,native,sid,'raw'],window_sessions=declared[sid]['window'],
            qualification_model_at=calendar[-1]['ready_at'],
            signal_available_at=(datetime.fromisoformat(calendar[-1]['ready_at'])+timedelta(seconds=1)).isoformat())
        data = dict(native=native,covered=covered,origin='ARTIFICIAL',rows=physical,input_manifest_sha256='ARTIFICIAL_CENSUS')
        try:
            result = evaluate(specs[sid], modules[declared[sid]['independent_oracle']['path']], sample, data, calendar)
        except ValueError as exc:
            assert error and error in str(exc), (name,repr(exc))
            report.append(dict(name=name,result='EXPECTED_ERROR',error=str(exc)))
            return
        assert error is None,(name,'expected rejection')
        assert result['state'] == state, (name,result)
        if exact is not None:
            assert result.get('exact') == exact, (name,result)
        if dependency_count is not None:
            assert len(result['dependencies']) == dependency_count,(name,result['dependencies'])
        if reason:
            assert any(reason in value for value in result['held_reasons']), (name,result)
        if state != 'FINITE':
            assert result['raw'] is None and 'exact' not in result
        report.append(dict(name=name,state=result['state'],dependencies=len(result['dependencies'])))

    def masks(row, bits):
        row['field_issue_mask'] = bits
        for field,mask in MASKS.items():row[field+'_purpose_quality_ready'] = not bool(bits & mask)

    def constant(physical):
        for row in physical.values():
            row.update(open=10.0,high=14.0,low=8.0,close=12.0,volume=100.0)

    def null_open_held_volume(physical):
        row = physical[calendar[-10]['date']]
        row['open'] = None;row['open_domain_ready'] = None;masks(row,16)

    def null_volume_held_high(physical):
        row = physical[calendar[-11]['date']]
        row['volume'] = None;row['volume_domain_ready'] = None;masks(row,2)

    def bad_clock(physical,value):
        physical[calendar[-4]['date']]['assumed_available_at'] = value

    check('006_literal_perfect_linear_correlation','006',state='FINITE',dependency_count=20)
    r = evaluate(specs['FORMULAIC101:006'],modules[declared['FORMULAIC101:006']['independent_oracle']['path']],
        dict(key=[endpoint,native,'FORMULAIC101:006','raw'],window_sessions=10,
             qualification_model_at=calendar[-1]['ready_at'],signal_available_at=(datetime.fromisoformat(calendar[-1]['ready_at'])+timedelta(seconds=1)).isoformat()),
        dict(native=native,covered=True,origin='ARTIFICIAL',rows=rows,input_manifest_sha256='ARTIFICIAL_CENSUS'),calendar)
    assert r['raw'] == -1.0
    check('006_zero_variance_is_null_not_zero','006',constant,state='SOURCE_NULL',dependency_count=20)
    check('006_second_operand_held_survives_first_null','006',null_open_held_volume,state='HELD',dependency_count=20,reason='G2_PURPOSE_QUALITY')
    check('026_second_operand_held_survives_first_null','026',null_volume_held_high,state='HELD',dependency_count=22,reason='G2_PURPOSE_QUALITY')
    check('026_constant_rank_correlation_undefined','026',constant,state='SOURCE_NULL',dependency_count=22)
    check('023_false_branch_is_legitimate_zero','023',constant,state='FINITE',exact='0',dependency_count=20)
    check('035_legitimate_zero_retains_all_dependencies','035',state='FINITE',exact='0',dependency_count=97)
    def close_held(physical):masks(physical[calendar[-33]['date']],8)
    check('035_return_previous_close_quality_is_held','035',close_held,state='HELD',reason='G2_PURPOSE_QUALITY')
    def only_endpoints(physical):
        constant(physical);del physical[calendar[-4]['date']]
    check('053_unused_interior_absence_does_not_change_state','053',only_endpoints,state='FINITE',exact='0',dependency_count=6)
    def close_equals_low(physical):
        constant(physical);physical[endpoint]['close'] = 8.0
    check('053_zero_denominator_is_null','053',close_equals_low,state='SOURCE_NULL',dependency_count=6)
    check('054_exact_literal_rational','054',constant,state='FINITE',exact='-3125/11664',dependency_count=4)
    def unused_volume_bad(physical):constant(physical);masks(physical[endpoint],16)
    check('054_unused_volume_quality_does_not_hold_OHLC','054',unused_volume_bad,state='FINITE',exact='-3125/11664',dependency_count=4)
    def high_equals_low(physical):constant(physical);physical[endpoint]['high'] = 8.0
    check('054_zero_denominator_is_null','054',high_equals_low,state='SOURCE_NULL',dependency_count=4)
    def missing(physical):del physical[endpoint]
    check('proven_missing_is_source_null','054',missing,state='SOURCE_NULL',dependency_count=4)
    check('unproved_missing_is_held','054',missing,state='HELD',covered=False,reason='UNPROVED_INPUT_OR_COVERAGE')
    late = (datetime.fromisoformat(calendar[-4]['ready_at'])+timedelta(minutes=1)).isoformat()
    check('late_to_own_leaf_clock_even_before_score_is_held','006',lambda p:bad_clock(p,late),state='HELD',reason='INPUT_AFTER_OWN_ASOF')
    check('unknown_assumed_clock_is_held','006',lambda p:bad_clock(p,None),state='HELD',reason='UNKNOWN_ASSUMED_CLOCK')
    def domain_bad(physical):physical[endpoint]['close']=-1.0;physical[endpoint]['close_domain_ready']=False
    check('used_price_domain_violation_is_held','054',domain_bad,state='HELD',reason='PRICE_ROLE_DOMAIN')
    def drift(physical):physical[endpoint]['high_purpose_quality_ready']=False
    check('field_mask_purpose_drift_rejected','054',drift,error='FIELD_PURPOSE_MASK_DRIFT')
    def publication(physical):physical[endpoint]['published_at']=calendar[-1]['close_at']
    check('invented_actual_clock_rejected','054',publication,error='ROW_ROLE_OR_ACTUAL_CLOCK')
    def nan_value(physical):physical[endpoint]['close']={'nonfinite_float':'nan'};physical[endpoint]['close_domain_ready']=False
    check('typed_nonfinite_preserved_then_held','054',nan_value,state='HELD',reason='PRICE_ROLE_DOMAIN')
    index={'observations':{'1004':{'windows':[dict(path='part',cache_row_group=0,day_start='2009-01-01',day_end='2010-12-31')]}}}
    narrow_index(index,'2009-11-16','2010-12-31',[{'path':'part'}],1)
    try:narrow_index(index,'2009-11-16','2010-12-31',[{'path':'wrong'}],1)
    except ValueError:pass
    else:raise AssertionError('wrong prepared-container scope accepted')
    report.append(dict(name='narrow_readset_requires_exact_declared_frame_container_union',result='EXPECTED_ERROR_AND_VALID_BASELINE'))
    assert not any('研究推进' in str(getattr(m,'__file__','')) and Path(str(getattr(m,'__file__',''))).name in ('operators.py','kernels.py') for m in sys.modules.values())
    result=dict(status='ARTIFICIAL_STATE_DEPENDENCY_AND_ORACLE_REGRESSIONS_PASSED',checks=report,
        production_operators_imported=False,real_market_payload_opens=0,real_formula_execution=False,
        sample_plan_changed=False,real_expected_ready_created=False)
    with (HERE/'ARTIFICIAL_TEST_RESULT.json').open('x') as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    print(json.dumps(dict(status=result['status'],checks=len(report),real_market_payload_opens=0)))


if __name__ == '__main__':run()
