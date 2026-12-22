"""Exercise the yearly wrapper with new records and the pinned historical arithmetic."""
from collections import Counter
from datetime import date
import gzip
import json
import os
from pathlib import Path

import year_oracle as y

historical = y.load(y.HIST, '_c116_test_hist')
_, _, cards, _, _, _, specs = historical.scope()
modules = historical.modules()
schedule = json.loads(y.read(y.SAMPLE, y.PUBLIC[y.SAMPLE]))
control = json.loads(y.read(y.PROD_PLAN, y.PUBLIC[y.PROD_PLAN]))
scopes = y.month_specs(schedule, cards, y.FIRST_MONTHS)
y.check_production(scopes, control)
january = y.month_specs(schedule, cards, ('201001',))['201001']
jan_descriptor = y.check_january(january, json.loads(y.read(y.JAN_READY, y.PUBLIC[y.JAN_READY])))

# Reuse just the C109 synthetic fixture constructor; its observations and outputs are generated here.
fixture = y.HIST.parent / 'artificial_test.py'
fixture_sha = '617062cba484db2b3308e8d95b3bd3762d3ca6bbbce046af4c796d5d242264ad'
source = y.read(fixture, fixture_sha).decode()
start = source.index('def report(')
stop = source.index('\npast=[]')
p, t, _, _, mixed, _ = modules
sid = sorted(set.intersection(*(set(x['natives']) for x in scopes.values())))[0]
native = int(sid.split(':')[1])
calendar = []
ordinal = date(1997, 1, 1).toordinal()
for i in range(5300):
    current = date.fromordinal(ordinal + i)
    if current.weekday() < 5:
        day = current.isoformat()
        evening = '20' if day == '2010-04-01' else '21'
        calendar.append((day, f'{day}T{evening}:00:00+00:00'))
reference = dict(calendar=calendar, notices=[])
fixture_ns = dict(P=p, T=t, sid=sid, ref=t.Reference(reference), date=date,
                  monthrange=__import__('calendar').monthrange,
                  timedelta=__import__('datetime').timedelta)
exec(source[start:stop].replace('native_security_id=910001', f'native_security_id={native}'), fixture_ns)
make = fixture_ns['report']
reports = []
for year in range(1998, 2010):
    reports.append(make(len(reports) + 1, 'ARY', year, 12))
    for month in (3, 6, 9, 12):
        reports.append(make(len(reports) + 1, 'ARQ', year, month))
late = make(801, 'ARQ', 2009, 9, date(2010, 3, 12), sales=4300)
future = make(802, 'ARQ', 2009, 9, date(2010, 5, 3), sales=99999)


class ArtificialCarrier:
    def __init__(self):
        self.reference = reference
        self.calls = Counter()

    def records(self, who):
        self.calls[who] += 1
        return reports + [late, future] if who == sid else []


checks = []


def check(label, passed):
    assert passed, label
    checks.append(label)


def rejected(label, func):
    try:
        func()
    except (ValueError, KeyError):
        checks.append(label)
    else:
        raise AssertionError(label)


check('five_group_source_axis', Counter(c['group'] for c in cards) == historical.GROUP_COUNTS)
check('D111_separate_month_absolute_scores', all(
    scopes[m]['cutoff'] == control['months'][m]['decision_at'] for m in scopes))
check('C109_January_control_only_reference', Path(jan_descriptor['path']).name == 'expected_rows.ndjson.gz')
check('canonical_JSON_and_C110_tab_hash_are_distinct', all(
    y.key_digest(s['keys']) != s['c110_tab_key_sha256'] for s in scopes.values()))
rejected('duplicate_period_rejected', lambda: y.month_specs(schedule, cards, ('201002','201002')))
rejected('cross_year_slice_rejected', lambda: y.month_specs(schedule, cards, ('201002','201102')))
rejected('competing_January_scope_fails', lambda: y.check_january(scopes['201002'], json.loads(
    y.read(y.JAN_READY, y.PUBLIC[y.JAN_READY]))))
cross = y.month_specs(schedule, cards, ('201004', '201005', '201006'))
check('further_periods_use_same_year_entry', len(cross)==3 and all(len(m['keys'])==2916 for m in cross.values()))

carrier = ArtificialCarrier()
output = y.HERE / 'artificial_run_v1'
result = y.calculate(output, carrier, scopes, historical, cards, modules, specs, 'ARTIFICIAL',
                     dict(fixture='constructed monetary histories, fictional values'))
check('shared_native_fetched_once', set(carrier.calls) == set.union(*(set(x['natives']) for x in scopes.values()))
      and set(carrier.calls.values()) == {1})
check('full_ready_is_artificial_and_both_months_present', result['origin'] == 'ARTIFICIAL' and result['effects'] is False
      and set(result['months']) == set(y.FIRST_MONTHS) and result['prepared_709_opens'] == 0)
check('late_version_appears_only_at_next_cutoff',
      result['months']['201002']['asof_candidate_counts'][sid]['later_version_count'] ==
      result['months']['201003']['asof_candidate_counts'][sid]['later_version_count'] + 1)
check('both_months_match_D111_key_digest', all(
    result['months'][m]['expected_key_sha256'] == control['months'][m]['sample_key_sha256'] for m in scopes))
reference_a, reference_b = t.Reference(reference), mixed.O.Reference(reference)
oracle = historical.AtDate(modules, cards, specs)
for period, scope in scopes.items():
    with gzip.open(output / f'{period}.ndjson.gz', 'rt', encoding='utf8') as handle:
        rows = [json.loads(line) for line in handle]
    check(f'{period}_2916_full_unique_wire_keys',
          {tuple(r[k] for k in ('security_id','source_id','period_id','component_id')) for r in rows}
          == scope['keys'] and len(rows)==2916)
    check(f'{period}_empty_native_keeps_all_keys_and_no_fake_numeric',
          sum(r['security_id']!=sid and r['raw_exact'] is None and r['state'] in ('HELD','SOURCE_NULL')
              for r in rows)==17*162)
    score = t.instant(scope['cutoff'])
    visible = reports + ([late] if period == '201003' else [])
    context = oracle.prepare(sid, period, score, visible, reference_a, reference_b)
    expected = {c['source_id']: json.loads(json.dumps(
        oracle.answer(context, c) | {'origin':'ARTIFICIAL'}, default=str)) for c in cards}
    check(f'{period}_full_162_route_rows_equal_explicit_visible_vintage',
          {r['source_id']: r for r in rows if r['security_id']==sid} == expected)
    check(f'{period}_all_five_groups_and_more_than_one_state',
          {c['group'] for c in cards} == set(historical.GROUP_COUNTS) and
          len({r['state'] for r in expected.values()}) > 1 and
          sum(r['state']=='FINITE' for r in expected.values())>100)
    check(f'{period}_finite_clocks_are_no_later_than_cutoff',
          all(r['latest_input_available_at'] is None or t.instant(r['latest_input_available_at'])<=score
              for r in rows if r['state']=='FINITE'))

r = dict(status='C116_ARTIFICIAL_PASS', checks=checks, pid=os.getpid(), physical_prepared_reads=0,
         owned_real_carrier_reads=0, old_expected_body_reads=0, production_answer_reads=0,
         synthetic_keys=sum(m['keys'] for m in result['months'].values()), states={
             period: info['states'] for period, info in result['months'].items()},
         peak_rss=modules[0].rss())
with (y.HERE/'artificial_result.json').open('x', encoding='utf-8') as file:
    json.dump(r, file, ensure_ascii=False, indent=2)
print(f'C116_PUBLIC_DONE pid={os.getpid()} checks={len(checks)} keys={r["synthetic_keys"]}', flush=True)
