"""Read historical status/routes only: trace data exclusions, never calculate factor effects."""
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
import json
import pandas as pd

HERE = Path(__file__).resolve().parent
CONTROLLER = HERE.parent
MANIFEST = CONTROLLER.parents[1] / '研究推进_2026-12-01/C_程序规则/status_schema_repair_v1/status_input_manifest.json'
UNIT = 'single_snapshot_split_adjusted_share_units'
META = 'USD_MILLIONS_MARKET_CAP_NOT_CASH_CONSIDERATION'

def main():
    manifest = json.loads(MANIFEST.read_text())
    assert manifest['status'] == 'COMPLETE_STATUS_SCHEMA_REPAIR'
    source_run = Path(manifest['source_C_run'])
    reasons = Counter()
    statuses = Counter()
    traces, windows, coverage = [], [], []
    all_rows = 0
    mismatch_count = 0
    columns = ['period_id','security_id','horizon_id','entry_date','exit_date',
               'valuation_status','missing_reason','unit_error']
    for period, ref in sorted(manifest['months'].items()):
        path = Path(ref['path'])
        assert path.stat().st_size == ref['bytes']
        frame = pd.read_csv(path, usecols=columns, dtype=str).fillna('')
        assert frame.period_id.eq(period).all()
        assert not frame.duplicated(['period_id','security_id','horizon_id']).any()
        all_rows += len(frame)
        reasons.update(frame.missing_reason.replace('', 'NO_MISSING_REASON'))
        statuses.update(frame.valuation_status)
        route_path = source_run / period / 'unit_routes.csv'
        routes = pd.read_csv(route_path, dtype=str).fillna('')
        routes['security_id'] = 'SHARADAR:' + pd.to_numeric(routes.permaticker, errors='raise').astype('int64').astype(str)
        typed_relationship = (routes.action.isin(['acquisitionby','acquisitionof']) & routes.source_unit_mode.eq(META)
                        & routes.economic_role.eq('RELATIONSHIP_OR_FINAL_MARKETCAP_NOT_PAYOUT')
                        & routes.allowed_route.eq('METADATA_ONLY_NEVER_SHAREHOLDER_DISTRIBUTION')
                        & routes.official_unittype.eq('USD millions'))
        # Buyer relationship is removed before wealth guard; target relationship passes typed gate.
        accepted = routes.source_unit_mode.eq(UNIT) | typed_relationship
        bad = routes.loc[~accepted, ['security_id','date','action','source_unit_mode','unit_route']]
        joined = frame.merge(bad, on='security_id', how='inner')
        joined = joined.loc[joined.date.ge(joined.entry_date) & joined.date.le(joined.exit_date)].copy()
        key = ['period_id','security_id','horizon_id']
        matched_keys = set(map(tuple, joined[key].itertuples(index=False, name=None)))
        actual_keys = set(map(tuple, frame.loc[frame.unit_error.eq('True'),key].itertuples(index=False, name=None)))
        # Other bound-right/global-unit errors are independently visible as unmatched; never assume equal.
        mismatch_count += len(matched_keys ^ actual_keys)
        affected = frame.loc[frame.unit_error.eq('True') | frame.missing_reason.eq('unit_mismatch_or_unverified')].copy()
        windows.append(affected)
        traces.append(joined)
        coverage.append({'period_id': period, 'label_rows': len(frame),
                         'unit_error_rows': len(actual_keys), 'route_explained_unit_error_rows': len(matched_keys),
                         'mismatched_gate_keys': len(matched_keys ^ actual_keys),
                         'bad_action_window_links': len(joined),
                         'status_path': str(path), 'route_path': str(route_path)})
    trace = pd.concat(traces, ignore_index=True)
    affected = pd.concat(windows, ignore_index=True)
    trace.to_csv(HERE / '隔离区间行动关联.csv', index=False)
    affected.to_csv(HERE / '单位隔离区间.csv', index=False)
    pd.DataFrame(coverage).to_csv(HERE / '逐期单位隔离覆盖.csv', index=False)
    actions = []
    for action, group in trace.groupby('action'):
        actions.append({'action': action, 'window_links': len(group),
                        'unique_label_windows': len(group.drop_duplicates(['period_id','security_id','horizon_id'])),
                        'unique_securities': group.security_id.nunique(),
                        'unique_security_events': len(group.drop_duplicates(['security_id','date','action'])),
                        'first_event': group.date.min(), 'last_event': group.date.max()})
    result = {'status': 'HISTORICAL_EXCLUSION_TRACE_NOT_STAGE5_ACCEPTANCE',
              'created_at_utc': datetime.now(timezone.utc).isoformat(),
              'source_manifest': str(MANIFEST), 'months': len(coverage), 'label_rows': all_rows,
              'valuation_status_counts': dict(statuses), 'missing_reason_counts': dict(reasons),
              'unit_error_windows': len(affected), 'unit_error_securities': affected.security_id.nunique(),
              'action_gate_symmetric_difference': mismatch_count,
              'by_action': sorted(actions, key=lambda x: -x['window_links']),
              'count_overlap_warning': 'One label can contain several action types/events; action counts overlap.',
              'limits': ['Historical windows only, not all possible future factor clocks/universes.',
                         'Route-based isolation reproduced, not proof the isolation is necessary or harmless.',
                         'No outcome values, scores, IC, group performance or backtest calculated.'],
              'factor_calculations_run': False, 'effect_tests_run': False}
    (HERE / '行动隔离影响统计.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False))

if __name__ == '__main__':
    main()
