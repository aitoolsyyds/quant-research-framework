"""Read the original 02/03/04 frozen May–July strategy run and exact unresolved pool."""
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
LANES = SELECTION.parent
sys.path[:0] = [str(SELECTION / 'increment_and_cost_next_candidate'), str(SELECTION / 'wave20'),
               str(SELECTION / 'wave21'), str(LANES / 'portal')]
import verify as prior
from performance import benchmark_result, timestamp

native, pool = prior.native, prior.pool
SCOPE = ('202105', '202106', '202107')
FACTOR = ('Mom12m', 'AssetGrowth')
BENCH = 'eligible_universe_equal_weight'
MATRIX_PIN = pool.PINS['window_matrix'][1]
MAY = SELECTION/'increment_and_cost_next_candidate/run_002/MOTHER_POOL_UNKNOWN.json'
CENSUS = SELECTION/'wave21/coverage_census.json'


def guard(event, args):
    if event.startswith('socket.') or event in {'fcntl.lockf', 'fcntl.flock'}:
        raise PermissionError('NO_NETWORK_OR_PRODUCTION_LEASE')
    if event == 'sqlite3.connect':
        if not str(args[0]).endswith('?mode=ro'):
            raise PermissionError('ORIGINAL_LEDGER_READ_ONLY')
    if event == 'open' and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.suffix == '.lock' or (args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC)
                                     and not path.is_relative_to(HERE)):
            raise PermissionError('NO_SHARED_SCOPE_WRITES')


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def originals(run, out, candidate, timeline, missing):
    market = pool.load_json(run['market_input'])['benchmark_04_input']
    factors = {}
    for name in FACTOR:
        original = run['strategies'][name]
        inputs = original['files']
        ledger_ref = pool.check_ref(inputs['ledger.sqlite3'])
        book = native.load_book(ledger_ref, original['run_id'])
        original_book = pool.load_json(inputs['03_book.json'])
        old_input = pool.load_json(inputs['04_input.json'])
        old_report = pool.load_json(inputs['04_report.json'])
        available = old_input['valuations'][0]['available_at']
        ledger = native.report_inputs(book, available)
        need(book == original_book and ledger == old_input and native.build_report(ledger, market) == old_report
             and old_report['report_id'] == original['report_id'], 'EXACT_ORIGINAL_03_04_REOPEN_CHANGED:' + name)
        current = native.build_report(ledger, market | {BENCH: candidate})
        first = current['benchmarks'][BENCH]
        need(first['reason'] == 'ELIGIBLE_MEMBER_RETURN_MISSING' and first['missing_members'] == sorted(missing[SCOPE[0]])
             and current['benchmarks']['market'] == old_report['benchmarks']['market']
             and current['valuations'] == old_report['valuations'], 'ORIGINAL_FULL_RANGE_GATE_OR_MARKS_CHANGED')
        periods = {}
        for index, month in enumerate(SCOPE):
            points = old_report['valuations'][index:index + 2]
            period = candidate['periods'][index]
            expected = [timestamp(t.isoformat()) for t in timeline[month][2:]]
            need([t['at'] for t in points] == expected, 'EXACT_NATIVE_VALUATION_CHECKPOINTS')
            verdict = benchmark_result(BENCH, candidate | {'periods': [period]}, ledger, points)
            need(verdict['reason'] == 'ELIGIBLE_MEMBER_RETURN_MISSING'
                 and verdict['missing_members'] == sorted(missing[month]), 'ORIGINAL_PERIOD_GATE_CHANGED:' + month)
            periods[month] = {'gate': verdict, 'real_original_simulation_points': points,
                              'net_model_strategy_period_pct': points[-1]['period_net_return_pct'],
                              'SPY_net_period_pct': old_report['benchmarks']['market']['periods'][index]['net_return_pct']}
        packet = pool.load_json(inputs['03_packet.json'])
        target = {}
        for month, row in zip(SCOPE, packet['periods'], strict=True):
            positions = {p['security_id'] for p in row['target']['target']['positions']}
            need(row['target']['target']['period_id'] == month and positions, 'EXACT_ORIGINAL_TARGET_MONTH_CHANGED')
            target[month] = {'target_id': row['target']['target_id'], 'target_unknown_intersection': sorted(positions & missing[month]),
                             'modeled_target_positions': len(positions)}
        factors[name] = {'original_sources': inputs, 'original_market_and_reports_equal': True,
                         'whole_window_gate': first, 'new_report': prior.write(out/(name+'_04_candidate.json'), current),
                         'per_period': periods, 'positions_from_original_02_targets': target,
                         'net_window_return_pct': old_report['net_return_pct'],
                         'market_window_return_pct': old_report['benchmarks']['market']['cumulative_net_return_pct'],
                         'fees_usd': old_report['fees'], 'source_ledger_id': old_report['source_ledger_id']}
        need(all(native.bind(Path(r['path'])) == r for r in inputs.values()), 'SHARED_LEDGER_PIN_CHANGED')
    return factors


def run(out):
    sampled = datetime.now(timezone.utc).isoformat()
    _, label_refs, refs, _, _ = pool.load_inputs()
    matrix_ref = native.bind(pool.PINS['window_matrix'][0], MATRIX_PIN)
    matrix = pool.load_json(matrix_ref)
    original, = [r for r in matrix if r['score_months'] == list(SCOPE)]
    need(original['order'] == 41 and original['state'] == 'VERIFIED_FROZEN_COMPLETE'
         and original['research_policy'] == 'frozen_labels_only', 'EXACT_FIRST_FULLY_FROZEN_MAY_JUNE_OVERLAP_EXPECTED')
    census_ref = native.bind(CENSUS)
    expected = pool.load_json(census_ref)['periods']
    timeline = pool.schedule([{'score_months': list(SCOPE)}], refs)
    members = pool.read_membership(timeline, refs)
    quote_grid = pool.read_quotes(timeline, members, refs['quotes'])
    outcomes, gaps, cases = {}, {}, {}
    for month in SCOPE:
        stats, seats = pool.census_one(month, timeline[month], members[month], label_refs[month], quote_grid, details=True)
        need(stats == expected[month], 'ORIGINAL_FROZEN_COMPLETE_POPULATION_CHANGED:' + month)
        rows = [pool.flatten(month, timeline[month], members[month], row) for row in seats]
        outcomes[month] = rows
        gaps[month] = {r['security_id'] for r in rows if r['outcome'] == 'UNKNOWN_SLOT'}
        cases[month] = {'counts': stats, 'unresolved': [r for r in rows if r['security_id'] in gaps[month]],
                        'unknown_reasons': dict(Counter(r['exit_valuation_status'] for r in rows if r['security_id'] in gaps[month])),
                        'label_statuses_of_unknown': dict(Counter(r['frozen_label_status'] for r in rows if r['security_id'] in gaps[month]))}
    may_ref = native.bind(MAY)
    previous = pool.load_json(may_ref)['202105']['unknown']
    reconstructed = {r['security_id']: {'entry': r['entry_model_status'], 'exit': r['exit_valuation_status'],
                     'label': r['frozen_label_status']} for r in cases['202105']['unresolved']}
    need(reconstructed == previous and list(map(len, gaps.values())) == [62, 73, 80], 'EXACT_MAY_62_OR_ADJACENT_COUNTS_CHANGED')
    left, right = ({r['security_id']: r for r in cases[month]['unresolved']} for month in SCOPE[:2])
    common = {}
    for sid in sorted(left.keys() & right.keys()):
        a, b = left[sid], right[sid]
        need(a['exit_at'] == b['entry_at'] and a['exit_proof'] == b['entry_proof']
             and a['exit_open'] == b['entry_open'] and a['exit_daily_volume'] == b['entry_daily_volume'],
             'EXACT_COMMON_SEAT_AND_JULY_1_OPEN_JOIN')
        common[sid] = {'ticker': a['membership_ticker'], 'observed_shared_day': a['exit_at'],
                       'observed_modeled_open_status': a['exit_proof'], 'daily_open': a['exit_open'],
                       'daily_volume': a['exit_daily_volume'], '202105_exit_or_label_failure': a['exit_valuation_status'],
                       '202106_entry_failure': b['entry_model_status'], '202106_exit_or_label_failure': b['exit_valuation_status']}
    packet = prior.pool_packet(SCOPE, timeline, outcomes, sampled, expected, refs)
    itemized = prior.write(out/'UNRESOLVED_SEATS.json', cases)
    benchmark = prior.write(out/'ORIGINAL_STRICT_POOL_INPUT_CANDIDATE.json', packet)
    accepted = originals(original, out, packet, timeline, gaps)
    return {'status': 'ORIGINAL_04_STRICT_POOL_EXACT_MAY_JUNE_JULY_REFUSALS_REPLAYED',
            'readback_at_utc': sampled, 'window_order': original['order'], 'original_window': [original['from'], original['to']],
            'scope': list(SCOPE), 'exact_unknown_before_after': {m: [len(gaps[m]), len(gaps[m])] for m in SCOPE},
            'total_member_months': sum(len(v) for v in members.values()), 'new_accepted_seats': 0,
            'new_altered_labels': 0, 'supported_complete_same_pool_return': None,
            'volume_and_open_boundaries': 'Frozen day opening and day total volume remain modeled evidence. Historical actual project receipt and sub-day opening evidence are unchanged.',
            'shared_2021_07_01_open_both_unresolved': common,
            'comparison': accepted, 'unresolved_by_period': itemized, 'candidate_benchmark': benchmark,
            'original_pins': {'window': matrix_ref, 'frozen_may_unknown': may_ref, 'frozen_census': census_ref,
                              'rights': refs['source_rights'], 'eligibility': refs['eligibility'], 'quotes': refs['quotes'],
                              'calendar': refs['calendar'], 'labels': {m: label_refs[m] for m in SCOPE}},
            'network_calls': 0, 'production_lock': False, 'canonical_writes': False}


if __name__ == '__main__':
    name, = sys.argv[1:]
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and re.fullmatch(r'audit_[a-zA-Z0-9_]+', name),
         'NEW_PRIVATE_REPLAY_LABEL_REQUIRED')
    sys.addaudithook(guard)
    out = HERE/name
    out.mkdir()
    terminal = prior.write(out/'RESULT.json', run(out))
    print(json.dumps(terminal, ensure_ascii=False))
