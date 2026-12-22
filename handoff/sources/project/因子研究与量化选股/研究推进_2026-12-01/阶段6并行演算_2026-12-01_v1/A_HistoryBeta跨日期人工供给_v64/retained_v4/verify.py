"""Exercise the actual ARTIFICIAL adapter with newly generated nonconstant paths."""
from copy import deepcopy
from datetime import date
from decimal import Decimal as D, ROUND_HALF_EVEN, localcontext
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import json
import math
import os
import resource
import sys

import adapter as a

HERE = Path(__file__).resolve().parent
IDS = [f'ARTIFICIAL:{i}' for i in range(701, 710)]
OUT = IDS[-2:]
PERIODS = ['201912', '202304']
ROLES = {'revenue': 'NATIVE_REVENUE', 'rnd': 'NATIVE_RD_EXPENSE', 'revenueusd': 'VENDOR_USD_REVENUE'}
CHECKS = {}


def check(name, truth):
    CHECKS[name] = bool(truth)
    if not truth:
        raise AssertionError(name)


def reject(name, pattern, call):
    try:
        call()
    except ValueError as e:
        check(name, str(e) == pattern)
    else:
        check(name, False)


def recordable(value):
    if isinstance(value, D):
        return {'decimal80': str(value), 'tuple': tuple(value.as_tuple())}
    if isinstance(value, F):
        return {'fraction': [value.numerator, value.denominator]}
    if isinstance(value, float):
        return {'float64_hex': value.hex()}
    raise TypeError(type(value).__name__)


def stamp(day):
    return f'{day}T21:00:00+00:00'


def month_text(idx):
    return f'{idx//12:04d}-{idx%12+1:02d}'


def slot(period):
    return int(period[:4])*12 + int(period[-2:])-1


def following(idx):
    return month_text(idx+1) + '-03'


def annual_value(position, year):
    i = year - 1985
    # For both output entities, logged annual growth is b*i*ln(2), with nonzero
    # intercept in each regression. The other entities make ordering nontrivial.
    b = {8: 2, 9: 3}.get(position, position % 4 + 1)
    wiggle = 0 if position >= 8 else (i % 3) * position
    return 2 ** (b*i*(i+1)//2 + wiggle)


def market_fixture(index, n):
    # Exactly 25 declared daily observations. The lower 5% cutoff is element 1.
    # The two tail values have ratios 2**a and 1 to that cutoff.
    month = month_text(index)
    a_exp = n % 3 + 1
    returns = [-(2**a_exp)/16, -1/16] + [(j-3)/128 for j in range(23)]
    naive_late = stamp(following(index))
    base = dict(return_status=0, field_issue_mask=0,
                actual_published_at=None, actual_available_at=None)
    rows = [dict(base, price_index_return=r, session_date=f'{month}-{4+q//9:02d}',
                 security_id=IDS[q%9], assumed_available_at=stamp(f'{month}-{4+q//9:02d}'),
                 v16_bucket=q%3, v16_file_ordinal=n*25+q)
            for q, r in enumerate(returns)]
    return dict(month=month, complete=True, native_ids=IDS[:],
                census=[[r['session_date'], r['security_id']] for r in rows], rows=rows), naive_late, a_exp


def make_fixture():
    annual = {}
    for j, sid in enumerate(IDS, 1):
        entity = f'ARTIFICIAL_ENTITY:{j+540}'
        facts = []
        for year in range(1991, 2026):
            cutoff = f'{year}-08-02'
            values = dict(revenue=120, rnd=120*(2**(year-1985+j)-1), revenueusd=annual_value(j, year))
            facts.append(dict(security_id=sid, entity_id=entity, dimension='ARY',
                reportperiod=f'{year}-06-30', fiscalperiod=f'{year}-FY', currency='USD', revision=0,
                known_at=stamp(cutoff), assumed_available_at=stamp(cutoff), filing_day=cutoff,
                locator=f'{sid}:FY{year}:v0', actual_published_at=None, actual_available_at=None,
                cells={f: dict(value=str(v), role=ROLES[f], state='VALID',
                               unit='CURRENCY_AMOUNT', currency='USD', scale_power10=0) for f,v in values.items()}))
        annual[sid] = dict(complete=True, entity_id=entity, facts=facts)
    needed = {slot(p) - 12*j for p in PERIODS for j in range(7)}
    needed.update([slot('201912'), slot('202212')])
    # Diverse point-in-time pools: changes in historical pools do not alter output scope.
    nodes = [dict(period_id=month_text(idx).replace('-',''), model_at=stamp(following(idx)),
                  asof_at=stamp(following(idx)),
                  pool=dict(complete=True, known_at=stamp(following(idx)),
                            members=(IDS[:] if (idx//12) % 2 else IDS[1:])))
             for idx in sorted(needed)]
    schedules = [dict(period_id=p, signal_available_at=stamp(following(slot(p))), output_members=OUT[:])
                 for p in PERIODS]
    qualifications = [dict(period_id=p, complete=True, known_at=stamp(following(slot(p))), members=OUT[:])
                      for p in PERIODS]

    first, last = slot('200701'), slot(PERIODS[-1])
    targets = {sid: [] for sid in OUT}
    refs, calendar, expected_tails = [], [], {}
    for n, idx in enumerate(range(first, last+1)):
        ref, clock, exponent = market_fixture(idx, n)
        refs.append(ref)
        calendar.append(dict(session_date=following(idx), close=clock))
        expected_tails[ref['month']] = exponent
        for j, sid in enumerate(OUT):
            y = F(1,8) + F(exponent,32) if j == 0 else -F(1,16) - F(exponent,64)
            # For the second target, one too-early valid row cannot rescue a
            # window of <72 valid pairs. Baseline exactly 72 at the second endpoint.
            excluded = j == 1 and last-119 <= idx < last-71
            targets[sid].append(dict(month=ref['month'],
                monthly_price_index_return_last_observed=None if excluded else float(y),
                monthly_return_status=3 if excluded else 0, endpoint_field_issue_mask=0,
                assumed_available_at=stamp(ref['month']+'-24'), actual_available_at=None,
                actual_published_at=None, v16_bucket=j, v16_file_ordinal=n))
    supply = dict(origin='ARTIFICIAL', version=a.VERSION, annual_histories=annual,
                  annual_notices={sid:[] for sid in IDS}, history_nodes=nodes, output_pools=qualifications,
                  beta_targets=targets, beta_reference_native_ids=IDS[:], beta_reference_months=refs,
                  calendar=calendar)
    return supply, schedules, expected_tails


def expected_rank(supply, period, sid):
    nodes = {s['period_id']: s for s in supply['history_nodes']}
    own = []
    for lag in range(1, 6):
        idx = slot(period)-lag*12
        node = nodes[month_text(idx).replace('-','')]
        # All fiscal years close in June. June+6 first becomes eligible in
        # December, so January through November carry the previous FY.
        y, m = divmod(idx, 12)
        fy = y if m == 11 else y-1
        ratios = {k: F(annual_value(IDS.index(k)+1, fy), annual_value(IDS.index(k)+1, fy-1))
                  for k in node['pool']['members']}
        own.append(1 + sum(v > ratios[sid] or (v == ratios[sid] and int(k[11:]) < int(sid[11:]))
                           for k,v in ratios.items() if k != sid))
    return own, sum((F(i*r,15) for i,r in zip(range(5,0,-1),own)), F(0))


def by_key(rows):
    out = {(r['source_id'],r['period_id'],r['security_id']):r for r in rows}
    if len(out) != len(rows):
        raise AssertionError('DUPLICATE_TEST_OUTPUT')
    return out


def baseline(supply, schedules, exponents):
    prepared = a.Prepared(supply)
    rows = prepared.calculate(schedules)
    index = by_key(rows)
    check('12_keys_exact', set(index) == {(s,p,i) for s in [a.MEAN,a.RD,a.BETA] for p in PERIODS for i in OUT})
    check('all_three_finite_each_period', all(r['value_status']=='FINITE' for r in rows))
    check('origin_publication_and_kind', all(r['origin']=='ARTIFICIAL' and r['test_only']
           and r['actual_available_at'] is None and r['actual_published_at'] is None
           and type(r['raw_value']) is (float if r['source_id']==a.BETA else D) for r in rows))
    check('adopted_units', {r['source_id']:r['unit_basis'] for r in rows} ==
          {a.MEAN:'weightedordinalrank', a.RD:'log-sales-growth perlogRDintensity slope',
           a.BETA:'PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE'})
    check('normalized_declared_raw_kind', all(r['value_kind']==('float64' if r['source_id']==a.BETA else 'decimal80_text')
                                             for r in rows))
    check('adopted_source_and_project_versions', all(r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'
          and r['project_version']=={
              a.MEAN:'SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21',
              a.RD:'SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21',
              a.BETA:'PROJECT_SHARADAR_QUALITY_CONDITIONED_NATIVE_PRICEINDEX_TAIL_BETA120ROWS_v2'}[r['source_id']]
          for r in rows))
    check('declared_scope_has_independent_reference', all(len(n['pool']['members'])>2 for n in supply['history_nodes'])
          and len(prepared.namespace)==9)
    check('required_clock_is_qualified_own_period', all(r['latest_input_available_at']==r['signal_available_at'] for r in rows))
    with localcontext() as ctx:
        ctx.prec = 80
        ctx.rounding = ROUND_HALF_EVEN
        ln2 = D(2).ln()
        for period in PERIODS:
            for sid in OUT:
                mr, rd, b = (index[s,period,sid] for s in [a.MEAN,a.RD,a.BETA])
                ranks, rational = expected_rank(supply,period,sid)
                check('rank_fraction'+period+sid, F(mr['raw_exact_rational_diagnostic'])==rational
                      and mr['diagnostic']['ranks']==ranks and mr['raw_value']==D(rational.numerator)/D(rational.denominator))
                slope = 2 if sid==OUT[0] else 3
                check('rd_log_identity_ols'+period+sid, abs(rd['raw_value']-D(slope)) < D('1e-68')
                      and rd['diagnostic']['rd_intensity_tercile']==3)
                check('rd_original_annual_cohort'+period+sid, rd['diagnostic']['annual_cohort'] == ('201912' if period=='201912' else '202212'))
                expected = (D(1)/16 if sid==OUT[0] else -D(1)/32)/ln2
                intercept = F(1,8) if sid == OUT[0] else F(-1,16)
                check('beta_log_identity_ols'+period+sid, math.isclose(b['raw_value'],float(expected),rel_tol=1e-14)
                      and math.isclose(b['diagnostic']['intercept'],float(intercept),abs_tol=1e-15)
                      and b['diagnostic']['observed_rows']==120)
                check('beta_exact_rational_roundtrip'+period+sid,float(F(b['raw_exact_rational_diagnostic'])).hex()==b['raw_value'].hex())
                check('beta_retained_all_month_census'+period+sid, len(b['diagnostic']['reference_census'])==120
                       and all(m['population_rows']==25 and m['valid_rows']==25 and m['threshold']==-1/16 and m['tail_rows']==2
                               and len(set(m['input_locators']))==25 for m in b['diagnostic']['reference_census']))
        for month in sorted(prepared.tail_cache):
            result=prepared.tail_cache[month]
            expected=D(exponents[month])*ln2/2
            check('tail_lower_ties_and_log_mean:'+month, result['cutoff']==-1/16 and result['n']==2
                  and abs(D(result['value'])-expected)<D('1e-78'))
    check('second_target_exact_72_pair_boundary',index[a.BETA,'202304',OUT[1]]['diagnostic']['pairs']==72)
    check('shared_refs_memoized', len(prepared.tail_cache)==len({m['month'] for row in rows if row['source_id']==a.BETA
                                                      for m in row['diagnostic']['reference_census']}))
    check('partition_and_reverse_schedule', by_key(sum((prepared.calculate([x]) for x in reversed(schedules)), []))==index)
    check('output_subset_does_not_change_reference', all(by_key(prepared.calculate([dict(sc,output_members=[OUT[0]])]))==
          {(s,sc['period_id'],OUT[0]):index[s,sc['period_id'],OUT[0]] for s in (a.MEAN,a.RD,a.BETA)} for sc in schedules))
    return index


def boundaries(supply, schedules, baseline_by_key):
    early, late = schedules
    sid = OUT[1]
    edited = deepcopy(supply)
    # A newer vintage exists and is known at the 2023 output. It could not feed the
    # 2017 rank or the 2019 output even though it is visible in the supply graph.
    annual = edited['annual_histories'][sid]['facts']
    ref = next(x for x in annual if x['fiscalperiod']=='2017-FY')
    revised = dict(deepcopy(ref), revision=1, known_at=stamp('2023-08-04'),
                   assumed_available_at=stamp('2023-08-04'), filing_day='2023-08-04', locator=sid+':FY2017:v1')
    revised['cells']['revenueusd']['value'] = '1'
    annual.append(revised)
    # An unrelated future reference corruption with valid keys must not affect either output.
    new, clock, _ = market_fixture(slot('202305'), len(edited['calendar']))
    new['complete'] = False
    edited['beta_reference_months'].append(new)
    edited['calendar'].append(dict(session_date='2023-06-03', close=clock))
    edited['beta_targets'][sid].append(dict(edited['beta_targets'][sid][-1], month='2023-05',
             assumed_available_at=stamp('2023-05-24')))
    check('future_append_no_change', by_key(a.Prepared(edited).calculate(schedules)) == baseline_by_key)

    edited = deepcopy(supply)
    annual = edited['annual_histories'][sid]['facts']
    ref = next(x for x in annual if x['fiscalperiod']=='2017-FY')
    revised = dict(deepcopy(ref), revision=1, known_at=stamp('2019-02-04'),
                   assumed_available_at=stamp('2019-02-04'), filing_day='2019-02-04', locator=sid+':FY2017:v1')
    revised['cells']['revenueusd']['state'] = 'UNKNOWN'
    annual.append(revised)
    m = a.Prepared(edited)
    node = m.h.month('201712')
    # Selector observes bad latest at 2019 output but not when asked for 2017 cohort.
    old = next(x for x in m.history.history(node,sid)[0] if x['fiscalperiod']=='2017-FY')
    cur = next(x for x in m.history.history(m.h.month('201912'),sid)[0] if x['fiscalperiod']=='2017-FY')
    check('historical_node_vintage_is_own_and_latest_bad_no_fallback',
          old['_selected_locator'].endswith(':v0') and cur['_selected_locator'].endswith(':v1') and
          cur['cells']['revenueusd']['status'].startswith('rejected_field_quality_'))
    check('later_revision_cannot_rewrite_rank_node',
          m.calculate([early],[a.MEAN])==[baseline_by_key[a.MEAN,early['period_id'],i] for i in OUT])

    edited = deepcopy(supply)
    h = edited['annual_histories'][sid]['facts']
    target = next(r for r in h if r['fiscalperiod']=='2019-FY')
    ambiguous = dict(deepcopy(target), revision=1, known_at=stamp('2019-11-06'),
                     assumed_available_at=None, filing_day='2019-11-05', locator=sid+':FY2019:v1')
    h.append(ambiguous)
    hist = a.Prepared(edited).calculate([early],[a.MEAN,a.RD])
    check('unknown_latest_clock_not_old_fallback',
          all(r['value_status']=='HELD' for r in hist if r['security_id']==sid))

    edited = deepcopy(supply)
    edited['annual_notices'][sid].append(dict(filing_date='2023-02-01', known_at=stamp('2023-02-03'),
          actual_published_at=None, field_scope='UNKNOWN', locator=sid+':notice:20230201'))
    out = by_key(a.Prepared(edited).calculate(schedules,[a.RD]))
    check('post_cohort_known_notice_holds_dependent_carry_not_earlier',
          out[a.RD,'202304',sid]['reason']=='HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT'
          and sid+':notice:20230201' in out[a.RD,'202304',sid]['input_locators']
          and out[a.RD,'201912',sid]==baseline_by_key[a.RD,'201912',sid]
          and out[a.RD,'202304',OUT[0]]==baseline_by_key[a.RD,'202304',OUT[0]])

    edited = deepcopy(supply)
    next(n for n in edited['history_nodes'] if n['period_id']=='201812')['pool']['complete']=False
    got = a.Prepared(edited).calculate([early],[a.MEAN])
    check('incomplete_rank_pool_holds_both_outputs',
          all(r['value_status']=='HELD' and r['reason']=='HELD_INCOMPLETE_REFERENCE_POOL' for r in got))

    edited = deepcopy(supply)
    next(n for n in edited['history_nodes'] if n['period_id']=='202212')['pool']['complete']=False
    check('incomplete_annual_rd_pool_holds_both_outputs',
          all(r['value_status']=='HELD' and r['reason']=='HELD_INCOMPLETE_REFERENCE_POOL'
              for r in a.Prepared(edited).calculate([late],[a.RD])))

    edited = deepcopy(supply)
    edited['annual_histories'][IDS[1]]['complete'] = False
    check('unknown_member_is_not_legitimate_exclusion', all(r['value_status']=='HELD' for r in
          a.Prepared(edited).calculate([early],[a.MEAN,a.RD])))
    edited = deepcopy(supply)
    older = edited['annual_histories'][sid]['facts']
    next(x for x in older if x['fiscalperiod']=='2019-FY')['dimension']='ARQ'
    check('ary_only_no_quarter_substitution', all(r['value_status']=='HELD' for r in
          a.Prepared(edited).calculate([early],[a.MEAN,a.RD]) if r['security_id']==sid))

    edited = deepcopy(supply)
    low_sid = IDS[2]
    edited['output_pools'][0]['members'].append(low_sid)
    rd = a.Prepared(edited).calculate([dict(early,output_members=[low_sid])],[a.RD])[0]
    check('rd_legitimate_low_cohort_bin_retained_null', rd['value_status']=='SOURCE_NULL'
          and rd['reason']=='NOT_TOP_ANNUAL_COHORT_TERCILE' and rd['raw_value'] is None)

    edited = deepcopy(supply)
    facts = edited['annual_histories'][sid]['facts']
    row = next(r for r in facts if r['fiscalperiod']=='2022-FY')
    row.update(known_at=stamp('2023-02-02'),assumed_available_at=stamp('2023-02-02'),filing_day='2023-02-02')
    rd = by_key(a.Prepared(edited).calculate([late],[a.RD]))[a.RD,'202304',sid]
    check('rd_late_annual_input_not_recohorted_at_output', rd['value_status']=='SOURCE_NULL'
          and rd['reason']=='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT')

    edited = deepcopy(supply)
    series = edited['beta_targets'][sid]
    series[-1].update(monthly_price_index_return_last_observed=None, monthly_return_status=3)
    bound = by_key(a.Prepared(edited).calculate([late],[a.BETA]))
    value = bound[a.BETA,'202304',sid]
    check('last120_then_pairwise_71_returns_null', value['reason']=='NATIVE_LT72_VALID_PAIRS'
          and value['value_status']=='SOURCE_NULL' and value['raw_value'] is None
          and value['diagnostic']['pairs']==71 and value['diagnostic']['observed_rows']==120)

    edited = deepcopy(supply)
    # A non-output member was lost from the census at the target month.
    ref = next(r for r in edited['beta_reference_months'] if r['month']=='2023-04')
    ref['rows'].pop(0)
    value = a.Prepared(edited).calculate([late],[a.BETA])
    check('missing_complete_reference_holds_not_target_proxy', all(r['value_status']=='HELD'
          and r['diagnostic']['reference_census'][-1]['status']=='HELD_INCOMPLETE_REFERENCE_POOL' for r in value))

    edited = deepcopy(supply)
    ref = next(r for r in edited['beta_reference_months'] if r['month']=='2023-04')
    ref['rows'][-1]['return_status'] = 99
    held = a.Prepared(edited).calculate([late],[a.BETA])
    check('unknown_non_target_reference_held_not_discarded',
          all(r['value_status']=='HELD' and r['diagnostic']['reference_census'][-1]['status']=='HELD_REFERENCE_MONTH'
              for r in held))

    edited = deepcopy(supply)
    edited['beta_targets'][sid][-1]['monthly_return_status'] = 99
    value = by_key(a.Prepared(edited).calculate([late],[a.BETA]))
    check('unknown_target_not_pair_dropped', value[a.BETA,'202304',sid]['value_status']=='HELD'
          and value[a.BETA,'202304',OUT[0]]==baseline_by_key[a.BETA,'202304',OUT[0]])

    edited = deepcopy(supply)
    series = edited['beta_targets'][sid]
    for r in series[-120:]:
        if r['monthly_return_status']==0:
            r['monthly_price_index_return_last_observed']=0.0
    value = by_key(a.Prepared(edited).calculate([late],[a.BETA]))[a.BETA,'202304',sid]
    check('zero_preserved_as_finite_not_null', type(value['raw_value']) is float and value['raw_value'].hex()=='0x0.0p+0')

    early_clock = dict(late, signal_available_at=stamp('2023-05-02'))
    value = a.Prepared(supply).calculate([early_clock])
    check('future_qualification_does_not_release_values',
          all(r['value_status']=='HELD' and r['reason']=='HELD_FUTURE_OUTPUT_QUALIFICATION' for r in value))
    relaxed = deepcopy(supply)
    relaxed['output_pools'][-1]['known_at'] = early_clock['signal_available_at']
    check('own_reference_month_future_gate',all(r['reason']=='FUTURE_REQUIRED_CONTEXT_CLOCK' for r in
          a.Prepared(relaxed).calculate([early_clock],[a.BETA])))

    prepared = a.Prepared(supply)
    reject('real_input_refused','ARTIFICIAL_SUPPLY_VERSION_REQUIRED',lambda:a.Prepared(dict(supply,origin='REAL')))
    reject('out_of_scope_source','REQUESTED_SOURCE_SCOPE',lambda:prepared.calculate([late],['OTHER']))
    reject('unqualified_output','OUTPUT_OUTSIDE_DECLARED_TARGET_POOL',lambda:prepared.calculate([dict(late,output_members=[IDS[0]])]))
    reject('duplicate_schedule_key','DUPLICATE_REQUEST_KEY',lambda:prepared.calculate([late,late]))
    reject('naive_signal_refused','AWARE_CLOCK_REQUIRED',lambda:prepared.calculate([dict(late,signal_available_at='2023-05-03T21:00')]))
    dup = deepcopy(supply)
    dup['beta_targets'][sid].append(dup['beta_targets'][sid][-1])
    reject('duplicate_observed_month','DUPLICATE_TARGET_OBSERVED_MONTH',lambda:a.Prepared(dup))


def wire(value):
    if isinstance(value, dict):
        return {k: wire(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [wire(v) for v in value]
    if isinstance(value, (D, F, float)):
        return recordable(value)
    return value


def write(name, obj):
    (HERE/name).write_text(json.dumps(wire(obj), ensure_ascii=False, allow_nan=False,
                                      sort_keys=True, indent=2)+'\\n', encoding='utf-8')


def main():
    pin_manifest = json.loads((HERE/'public_input_pins.json').read_text())
    for r in pin_manifest:
        p = Path(r['path'])
        data = p.read_bytes()
        check('pin:'+p.name+':'+str(p.parent.name), len(data)==r['bytes'] and sha256(data).hexdigest()==r['sha256'])
    allowed = {str(Path(r['path']).resolve()) for r in pin_manifest}
    workspace_reads, denied = [], []

    def project_audit(event, args):
        if event!='open' or not isinstance(args[0],str) or not os.path.isabs(args[0]):
            return
        path = args[0]
        if not path.startswith(str(a.ROOT)+os.sep) or path.startswith(str(HERE)+os.sep):
            return
        if path.endswith('.pyc'):
            raise FileNotFoundError(path)  # use attested source bytes; never load project pyc
        if path not in allowed:
            denied.append(path)
            raise PermissionError('non-public project path: '+path)
        workspace_reads.append(path)

    sys.addaudithook(project_audit)
    print(f'pid={os.getpid()} verifying three ARTIFICIAL adapters',flush=True)
    try:
        supply, schedules, exponents = make_fixture()
        before = sha256(json.dumps(supply,sort_keys=True).encode()).hexdigest()
        values = baseline(supply,schedules,exponents)
        boundaries(supply,schedules,values)
        check('input_unchanged', before==sha256(json.dumps(supply,sort_keys=True).encode()).hexdigest())
        check('project_open_whitelist', not denied and all(x in allowed for x in workspace_reads))
        write('artificial_outputs.json', list(values.values()))
        typed_rows = json.loads((HERE/'artificial_outputs.json').read_text())
        for old, stored in zip(values.values(), typed_rows, strict=True):
            value = old['raw_value']
            tag = stored['raw_value']
            exact = old['raw_exact_rational_diagnostic']
            check('wire_exact:'+'/'.join((old['source_id'],old['period_id'],old['security_id'])),
                  (float.fromhex(tag['float64_hex']).hex()==value.hex() if isinstance(value,float)
                   else D(tag['decimal80']).as_tuple()==value.as_tuple())
                  and (exact is None or F(*stored['raw_exact_rational_diagnostic']['fraction'])==exact))
        write('artificial_scope.json', dict(origin='ARTIFICIAL',case_keys=[list(k) for k in sorted(values)],
              schedules=schedules,supply_sha256=before, reference_ids=IDS, observation_months=len(exponents),
              annual_history_ids=len(supply['annual_histories']), full_reference_daily_rows=sum(len(r['rows']) for r in supply['beta_reference_months'])))
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1024 if sys.platform!='darwin' else 1)
        write('verification.json',dict(pid=os.getpid(),python=sys.version,checks=CHECKS,
               checks_passed=sum(CHECKS.values()),checks_failed=len(CHECKS)-sum(CHECKS.values()),
               approved_project_opens=workspace_reads,denied_project_paths=denied,
               manual_pin_reads_bytes=sum(r['bytes'] for r in pin_manifest), peak_rss_bytes=rss,
               paid_or_real_numeric_opens=0,old_answers_opens=0,effect_tests=0,argv=sys.argv))
    print(f'pid={os.getpid()} {len(CHECKS)} checks, 12 artificial keys',flush=True)


if __name__ == '__main__':
    main()
