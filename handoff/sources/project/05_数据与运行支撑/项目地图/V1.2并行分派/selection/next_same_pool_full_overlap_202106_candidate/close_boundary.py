"""Prioritize the exact shared 7/1 gap without filling any of its originally unknown slots."""
from collections import Counter
import json
import re
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import replay as R

AUDIT = R.HERE/'audit_002/RESULT.json'
PRIOR = R.SELECTION/'increment_and_cost_next_candidate/price_gaps_202105_candidate/run_001/RESULT.json'
LSXMB = 'SHARADAR:119224'


def main():
    sys.addaudithook(R.guard)
    pinned = R.native.bind(AUDIT, '46a36b04be0c9f29a97e218c8f01f568506fa3aa1db6cc56929435b26005a265')
    audit = R.pool.load_json(pinned)
    cases = R.pool.load_json(audit['unresolved_by_period'])
    may, june = ({t['security_id']: t for t in cases[m]['unresolved']} for m in ('202105', '202106'))
    same_missing = {sid for sid, row in audit['shared_2021_07_01_open_both_unresolved'].items()
                    if row['observed_modeled_open_status'] != 'POSITIVE_FROZEN_DAILY_OPEN'}
    ready_except_common = {sid for sid in same_missing if may[sid]['frozen_label_status'] == june[sid]['frozen_label_status'] == 'valid'
                           and may[sid]['entry_model_status'] == 'MODELED_ENTRY_PASSES'
                           and june[sid]['exit_proof'] == 'POSITIVE_FROZEN_DAILY_OPEN'}
    scope_ref = R.native.bind(PRIOR)
    local = R.pool.load_json(scope_ref)['local_search']['scope']
    R.need(len(same_missing) == 20 and len(ready_except_common) == 10 and ready_except_common <= local.keys(),
           'EXACT_DUAL_BOUNDARY_PRIORITY_DRIFT')
    preserved = {}
    for sid in sorted(ready_except_common):
        source = local[sid]
        R.need(source['past_due_dates'] == ['2021-07-01'] and source['historical_approved_market_event_and_project_receipt'] is None,
               'EXISTING_APPROVED_RECEIPT_OR_NEW_DATE_REQUIRES_REVIEW:' + sid)
        preserved[sid] = {'canonical_ticker': source['ticker_in_frozen_pool'], 'old_two_immutable_model_labels': 'valid',
                          'frozen_category_estimate': may[sid]['category_snapshot'],
                          'old_anchor': may[sid]['entry_at'], 'next_anchor': june[sid]['exit_at'],
                          'common_required_at': may[sid]['exit_at'],
                          'actual_approved_qualifying_event_or_receipt': None,
                          'prior_scope_gate': source['original_03_execution_open_gate']['2021-07-01']}
    _, _, refs, _, _ = R.pool.load_inputs()
    timeline = R.pool.schedule([{'score_months': ['202105','202106']}], refs)
    members = {'202105': {LSXMB: {'permaticker': 119224}}, '202106': {LSXMB: {'permaticker': 119224}}}
    observations = R.pool.read_quotes(timeline, members, refs['quotes'])
    grid = {(LSXMB, d.isoformat()): row for (_, d), row in observations.items()}
    gates = []
    for at in (may[LSXMB]['entry_at'], may[LSXMB]['exit_at'], june[LSXMB]['exit_at']):
        row = grid[(LSXMB, at[:10])]
        try:
            verdict = {'modeled_open': str(R.native.source.checked_price(grid, LSXMB, at))}
        except ValueError as error:
            verdict = {'refusal': str(error)}
        gates.append({'time': at, 'frozen_daily_open': str(row['open']), 'frozen_daily_volume': str(row['volume'])} | verdict)
    R.need([list(s)[-1] for s in gates] == ['modeled_open','refusal','modeled_open']
           and 'OPEN_MISSING_OR_ZERO_VOLUME' in gates[1]['refusal'], 'EXACT_SHARED_LSXMB_ORIGINAL_OPEN_REJECTION')
    target = local[LSXMB]
    result = {'status': 'SHARED_BOUNDARY_PRIORITIZED_ACTUAL_ORIGINAL_03_OPEN_REFUSED_NO_NEW_SEATS',
              'readback_pinned': pinned, 'prior_immutable_local_price_evidence': scope_ref,
              'exact_frozen_quotes': refs['quotes'], 'shared_date': '2021-07-01T13:30:00+00:00',
              'two_month_common_unresolved_securities': 26,
              'common_quote_required_count': len(same_missing), 'only_shared_model_open_gate_count': len(ready_except_common),
              'other_gap_still_required_for_common_quote_securities': len(same_missing - ready_except_common),
              'ten_identified_by_coverage_only': preserved,
              'lsxmb_actual_original_open_gate_replay': gates,
              'lsxmb_static_vendor_CUSIPs_effective_date_unproved': target['exact_vendor_master_matches'][0]['cusips'].split(),
              'lsxmb_next_input_exact': 'Same historical Nasdaq series-B issue and CUSIP on 2021-07-01, allowed opening-event type with event clock, price and positive quantity, plus original timestamped historical receipt or approved equivalent. Cross-check both frozen decision times, value each unchanged slot separately.',
              'formal_202105_202106_202107_unknown': [62,73,80], 'added_formal_returns': 0}
    name = sys.argv[1] if len(sys.argv) == 2 else 'SHARED_BOUNDARY_EVIDENCE'
    R.need(re.fullmatch(r'[A-Z0-9_]+', name) is not None, 'NEW_PRIVATE_BOUNDARY_OUTPUT_REQUIRED')
    path = R.HERE/(name + '.json')
    print(json.dumps(R.prior.write(path, result), ensure_ascii=False))


if __name__ == '__main__':
    main()
