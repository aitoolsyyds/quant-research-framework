"""Native-shaped artificial tests with hand-derived expected values and branch states."""
from copy import deepcopy
from datetime import date
from decimal import Decimal
from fractions import Fraction
import gzip
import json
import os
from pathlib import Path
import sys

from observed import calculate_observed
from run_observed import controls, legacy


def main(dest):
    pins, producer, plan, readset, files, versions, strict_refs = controls()
    modules = legacy(producer, fixtures=True)
    original, engine, art = (modules[k] for k in ('run', 'history2', 'test_history2'))
    service = original.load_service(plan)
    math = engine.history_components(plan['code'])
    mean, rd = engine.SOURCES
    a, b, c, d = art.SIDS
    req = art.scope()
    req['anchors']['202105']['output_ids'] = [a, c]
    refs = {'202105': dict(artificial_strict_fixture=True)}
    checks = []

    def check(ok, name):
        assert ok, name
        checks.append(name)

    def run(provider):
        log, commits = [], []
        rows, counts = calculate_observed(engine, provider, req, math, versions, refs, log.append,
                                         checkpoint=lambda period, part: commits.append((period, part)))
        assert commits == [('202105', rows)]
        return {(r['source_id'], r['security_id']):r for r in rows}, counts, log

    def base(unknown_eligible=False):
        return art.fixture(readset, service, unknown_eligible=unknown_eligible)

    def make_current_cohort_eligible(provider, sid):
        roster = provider.roster
        node = roster.nodes[art.TARGET]
        raw = roster.state.copy()
        raw[roster.days[node['node']['date_key']], roster.positions[sid]] = 1
        raw.setflags(write=False)
        roster.state = raw
        node['counts']['ELIGIBLE'] += 1
        node['counts']['UNKNOWN'] -= 1

    def mark_unknown(provider, sid, rp, *, filing=None, clock=None):
        fact = provider.rows[sid][rp][-1]
        ordinal = max(provider.ordinal_part) + 1
        provider.ordinal_part[ordinal] = 'ARTIFICIAL_LATER_OR_UNRESOLVED'
        provider.unknown[sid][rp].append(dict(ordinal=ordinal, filing=filing or fact['filing'],
                                             clock=clock or fact['clock']))
        return ordinal

    known = base()
    actual, counts, ledger = run(known)
    strict, _ = engine.calculate(known, req, math)
    for expected in strict:
        found = actual[expected['source_id'], expected['security_id']]
        check(all(found[k] == expected[k] for k in (
            'value_status', 'reason', 'raw_value', 'raw_exact_rational_diagnostic',
            'diagnostic', 'latest_input_available_at', 'unit_basis')),
            'KNOWN_PEERS_STRICT_VALUE_AND_CLOCK_'+expected['source_id']+expected['security_id'])
    check(actual[mean,a]['raw_exact_rational_diagnostic'] == Fraction(2)
          and actual[mean,c]['raw_exact_rational_diagnostic'] == Fraction(3),
          'KNOWN_RANK_RATIO_ORDER_3_2_11_OVER_10_WITH_FIXED_WEIGHTS')
    check(actual[rd,a]['diagnostic']['rd_intensity_tercile'] == 3
          and abs(actual[rd,a]['raw_value']) < Decimal('1e-60')
          and actual[rd,c]['reason'] == 'NOT_TOP_ANNUAL_COHORT_TERCILE',
          'KNOWN_RD_CONSTANT_LOG2_SLOPE_AND_INTENSITY_BIN_LITERAL')
    encoded = gzip.compress(b''.join(original.payload(q) for q in ledger), mtime=0)
    decoded = [json.loads(line) for line in gzip.decompress(encoded).splitlines()]
    check(len(decoded)==len(ledger) and any(q['kind']=='RD_TARGET_WINDOW_INPUT' for q in decoded)
          and any(q['kind']=='REFERENCE_COUNTS' and q['primary_counts_mutually_exclusive'] for q in decoded)
          and any(q['kind']=='RD_MEMBER_INPUT' and q['candidates'][0]['cells']['rnd']['value']=='21.000000000000000000'
                  for q in decoded if q['kind']=='RD_MEMBER_INPUT' and q['security_id']==a),
          'EXACT_DECIMAL_AND_PREMATH_AUDIT_GZIP_CODEC')
    check(all(r['variant_key'] == versions[r['source_id']] and r['strictD84result_ref']['key']['security_id'] == r['security_id']
              and r['origin'] == 'ARTIFICIAL' and r['actual_available_at'] is r['actual_published_at'] is None
              for r in actual.values()), 'VARIANT_KEY_AND_STRICT_ROW_LINEAGE')

    peer = base(unknown_eligible=True)
    make_current_cohort_eligible(peer, d)
    with_unknown, accounts, log = run(peer)
    strict_unknown, _ = engine.calculate(peer, req, math)
    check(all(r['value_status'] == 'HELD' for r in strict_unknown), 'STRICT_UNKNOWN_PEER_HOLDS_BOTH_DEFINITIONS')
    check(all(with_unknown[k]['raw_value'] == actual[k]['raw_value']
              and with_unknown[k]['value_status'] == actual[k]['value_status'] for k in actual),
          'UNKNOWN_PEER_ONLY_EXCLUDED_FROM_CONDITIONAL_DISTRIBUTION')
    for source,key in ((mean,'HISTORY:201905'),(rd,'HISTORY:202105')):
        node = accounts['202105:'+source][key]
        check(node['primary_partition'] == dict(usable=3,financial_unresolved=1,known_financial_exclusion=0,
              qualification_unknown=0,qualification_excluded=0) and node['reference_eligible']==4,
              'UNKNOWN_PEER_PARTITION_'+source)
        relevant = [x for x in log if x['source_id']==source and x['node']==key]
        boundary = next(i for i,x in enumerate(relevant) if x['kind']=='PRE_MATH_BOUNDARY')
        check(sum(x['kind'].endswith('MEMBER_INPUT') for x in relevant[:boundary])==4,
              'ALL_FOUR_PEERS_AUDITED_PRE_MATH_'+source)

    target_bad = base()
    affected = mark_unknown(target_bad,a,date(2018,11,30))
    held, _, evidence = run(target_bad)
    check(held[mean,a]['value_status']=='HELD' and held[mean,a]['raw_value'] is None
          and held[mean,c]['raw_exact_rational_diagnostic']==Fraction(12,5),
          'UNKNOWN_OWN_HISTORICAL_RANK_HELD_PEER_REMAINS_FINITE')
    check(any(affected in (cell['version_ordinals'] or []) for r in evidence if r['kind']=='RANK_MEMBER_INPUT'
              for piece in r['pair'] if (cell:=piece['input']) is not None),
          'UNKNOWN_FIELD_PHYSICAL_ORDINAL_PRESERVED')

    target_bad = base()
    mark_unknown(target_bad,a,date(2020,11,30))
    held, _, _ = run(target_bad)
    check(held[rd,a]['value_status']=='HELD' and held[rd,a]['raw_value'] is None
          and 'UNRESOLVED_RD_TARGET_CARRIER' in held[rd,a]['reason'], 'UNKNOWN_OWN_RD_TARGET_HELD')

    late = base()
    later_day = date(2020,12,15)
    added = mark_unknown(late, a, date(2018,11,30), filing=later_day,
                         clock=art.close(date(2020,12,16)))
    late_out, _, evidence = run(late)
    check(late_out[mean,a]['raw_value']==Decimal(2)
          and late_out[mean,a]['diagnostic']['ranks']==[2]*5
          and not any(added in (cell['version_ordinals'] or []) for r in evidence if r['kind']=='RANK_MEMBER_INPUT'
                      for piece in r['pair'] if (cell:=piece['input']) is not None),
          'LATER_VINTAGE_DOES_NOT_REWRITE_HISTORICAL_RANK_NODE')

    intensity_only = base()
    current = date(2020,11,30)
    intensity_only.rows[b][current][0]['quality']['revenueusd'] = 1
    intact, ref_counts, log = run(intensity_only)
    check(ref_counts['202105:'+rd]['HISTORY:202105']['primary_partition']['usable']==3
          and intact[rd,a]['diagnostic']['rd_intensity_tercile']==3,
          'MISSING_PEER_USD_DOES_NOT_GATE_NATIVE_RD_INTENSITY')

    tied = base()
    tied.rows[a][current][-1]['fact']['rnd'] = Decimal(10)
    tied.rows[b][current][-1]['fact']['rnd'] = Decimal(10)
    tied.rows[c][current][-1]['fact']['rnd'] = Decimal(10)
    same, counts, _ = run(tied)
    check(all(same[rd,s]['value_status']=='SOURCE_NULL'
              and same[rd,s]['diagnostic']['rd_intensity_tercile'] is None for s in (a,c))
          and counts['202105:'+rd]['HISTORY:202105']['rd_tercile_counts']=={'None':3},
          'DUPLICATE_BIN_EDGES_DROP_WITHOUT_FORCING_BIN_THREE')

    short = base()
    short.rows[a] = {rp: v for rp,v in short.rows[a].items() if rp.year>=2016}
    short_out, _, log = run(short)
    gamma = next(q['gammas'] for q in log if q['kind']=='RD_TARGET_OUTCOME' and q['security_id']==a)
    check(short_out[rd,a]['diagnostic']['rd_intensity_tercile']==3
          and short_out[rd,a]['value_status']=='SOURCE_NULL'
          and short_out[rd,a]['reason']=='SOURCE_NULL_ALL_GAMMAS'
          and gamma[0]['state']=='SOURCE_NULL_LT6_VALID_PAIRS' and gamma[0]['n']==4,
          'TOP_BIN_WITH_FOUR_PAIRS_REMAINS_SOURCE_NULL')

    nonpositive = base()
    nonpositive.rows[b][current][-1]['fact']['rnd'] = Decimal(0)
    _, parts, log = run(nonpositive)
    rd_count = parts['202105:'+rd]['HISTORY:202105']
    check(rd_count['primary_partition']['known_financial_exclusion']==1
          and rd_count['primary_partition']['financial_unresolved']==0
          and rd_count['overlapping_provenance_counts']['KNOWN_NONPOSITIVE:rnd']==1,
          'KNOWN_NONPOSITIVE_IS_EXCLUSION_NOT_UNRESOLVED')
    observed_member = next(q for q in log if q['kind']=='RD_MEMBER_INPUT' and q['security_id']==b)
    check(observed_member['candidates'][0]['cells']['rnd']['value']==Decimal(0)
          and observed_member['primary']=='KNOWN_EXCLUSION', 'OBSERVED_ZERO_PRESERVED_IN_EVIDENCE_ONLY')

    historical_qualification = base()
    ro = historical_qualification.roster
    node = ro.nodes['HISTORY:201905']
    st = ro.state.copy()
    st[ro.days[node['node']['date_key']], ro.positions[a]] = 2
    st.setflags(write=False)
    ro.state = st
    node['counts']['ELIGIBLE'] -= 1
    node['counts']['UNKNOWN'] += 1
    values, parts, _ = run(historical_qualification)
    check(values[mean,a]['reason']=='HELD_TARGET_OWN_RANK_QUALIFICATION'
          and parts['202105:'+mean]['HISTORY:201905']['primary_partition']['qualification_unknown']==2,
          'TARGET_OWN_QUALIFICATION_UNKNOWN_NOT_CONVERTED_TO_SOURCE_NULL')

    try:
        calculate_observed(engine, base(), req, math, {mean:'',rd:versions[rd]}, refs, lambda _: None)
    except ValueError as e:
        check(str(e)=='EXACT_NONEMPTY_VARIANT_KEYS','EMPTY_VARIANT_NOT_ACCEPTED')
    else:
        raise AssertionError('missing variant admitted')

    result = dict(status='ARTIFICIAL_ONLY_PASS', pid=os.getpid(), checks=checks,
                  expected_real_targets=len(plan['target_keys']), declared_nodes=len(readset['nodes']),
                  real_prepared_body_opens=0, raw_source_opens=0, labels_effects=0,
                  adopted_configuration=pins['adopted_config'], real_outputs=0)
    with dest.open('x') as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
        f.write('\n')
    print(result['status'], result['pid'], len(checks), flush=True)


if __name__ == '__main__':
    main(Path(sys.argv[1]))
