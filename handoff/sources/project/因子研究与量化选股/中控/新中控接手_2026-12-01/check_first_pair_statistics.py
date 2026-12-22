"""Controller check of completed real outputs; independent NumPy HAC and Holm."""
from pathlib import Path
import hashlib
import json
import math
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
BOARD = HERE.parents[1]
D = BOARD / '研究推进_2026-12-01/D_首批指标计算/statistical_report_v2'
OUT = D / 'runs/first_pair_statistics_v2'
C = BOARD / '研究推进_2026-12-01/C_程序规则/implementation_v2/runs/first_pair_native_2010_2025_v1'


def run():
    state = json.loads((OUT / 'state.json').read_text())
    if state['status'] != 'DRAFT_COMPLETE_PENDING_CONTROLLER_ACCEPTANCE':
        raise RuntimeError('WAIT: report not terminal successful')
    accepted = json.loads((HERE / 'D_统计入口适配代码中控验收.json').read_text())
    for name, digest in accepted['hashes'].items():
        assert hashlib.sha256((D / name).read_bytes()).hexdigest() == digest
    plan = json.loads((OUT / 'frozen_report_plan.json').read_text())
    panel = pd.read_parquet(OUT / 'per_period.parquet')
    groups = pd.read_parquet(OUT / 'groups.parquet')
    summary = pd.read_csv(OUT / 'summary.csv')
    months = plan['expected_windows']['all']
    assert len(months) == 192
    keys = ['view', 'period_id', 'factor_id', 'horizon_id']
    assert not panel.duplicated(keys).any()
    assert not groups.duplicated(keys + ['group']).any()
    assert len(panel) == 192 * 3 * 15 and len(groups) == len(panel) * 5
    assert panel.groupby(['view', 'factor_id', 'horizon_id']).period_id.nunique().eq(192).all()
    base = pd.read_csv(C / 'per_period.csv', dtype={'period_id': str})
    single = panel.loc[panel.view.eq('single')]
    compare = single.merge(base, on=keys[1:], suffixes=('_report', '_C'), validate='one_to_one')
    assert len(compare) == 1152
    for field in ['rank_ic', 'gross_spread', 'n_scored', 'n_paired', 'eligible_total', 'label_coverage']:
        assert np.allclose(compare[field + '_report'], compare[field + '_C'], equal_nan=True)
    for field in ['ic_status', 'spread_status']:
        assert compare[field + '_report'].eq(compare[field + '_C']).all()
    increments = pd.read_csv(OUT / 'common_increments.csv', dtype={'period_id': str})
    purged = pd.read_parquet(OUT / 'purged_summary_metrics.parquet')
    independent = []
    for row in summary.itertuples():
        # Real final/all/year rows directly reconstructible from the saved panel.
        # Development/validation summaries use separately saved purged metrics.
        if row.window in ['development', 'validation']:
            continue
        expected = plan['expected_windows'][row.window]
        if row.metric.startswith('delta_'):
            block = increments.loc[increments.view.eq(row.view)
                                   & increments.single_factor.eq(row.factor_id.removeprefix('blend-minus-'))
                                   & increments.horizon_id.eq(row.horizon_id)]
            series = block.set_index('period_id')[row.metric]
        else:
            block = panel.loc[panel.view.eq(row.view) & panel.factor_id.eq(row.factor_id)
                              & panel.horizon_id.eq(row.horizon_id)]
            status = 'ic_status' if row.metric == 'rank_ic' else 'spread_status'
            series = block.set_index('period_id')[row.metric].where(block.set_index('period_id')[status].eq('computed'))
        values = series.reindex(expected).to_numpy(float)
        valid = values[np.isfinite(values)]
        assert row.expected_periods == len(values) and row.defined_periods == len(valid)
        assert row.missing_periods == len(values) - len(valid)
        if len(valid):
            assert math.isclose(row.observed_mean, float(valid.mean()), rel_tol=1e-10, abs_tol=1e-12)
        if len(valid) != len(values):
            assert row.hac_status == 'WAIT_missing_metric_periods'
            continue
        if len(values) < 36:
            assert row.hac_status == 'insufficient_periods'
            continue
        assert row.hac_status == 'computed'
        residual = values - values.mean()
        lag = int(row.lag)
        long_variance = float(residual @ residual)
        for k in range(1, lag + 1):
            long_variance += 2 * (1 - k / (lag + 1)) * float(residual[k:] @ residual[:-k])
        se = math.sqrt(max(0.0, long_variance)) / len(values)
        assert math.isclose(row.hac_standard_error, se, rel_tol=1e-9, abs_tol=1e-12)
        if se > 0:
            p = math.erfc(abs(float(values.mean()) / se) / math.sqrt(2))
            assert math.isclose(row.hac_p_value, p, rel_tol=1e-8, abs_tol=1e-12)
        independent.append(row.id)
    families = json.loads((OUT / 'families.json').read_text())
    for family in families.values():
        pvalues = family['pvalues']
        assert len(pvalues) == 4
        if any(p is None for p in pvalues.values()):
            assert family['status'] == 'WAIT_undefined_family_member' and family['adjusted_p'] is None
            continue
        ordered = sorted(pvalues, key=pvalues.get)
        maximum = 0.0
        for rank, test in enumerate(ordered):
            maximum = min(1.0, max(maximum, (4 - rank) * pvalues[test]))
            assert math.isclose(family['adjusted_p'][test], maximum, rel_tol=1e-10, abs_tol=1e-12)
    receipt = dict(status='PASS_REPORT_ARITHMETIC_AND_BINDING_SCOPE',
                   report_state=state, code_hashes=accepted['hashes'],
                   real_HAC_summaries_independently_recomputed=len(independent),
                   full_single_panel_reconciled_rows=len(compare),
                   fixed_four_member_families_checked=list(families),
                   purged_metric_rows=len(purged),
                   limits='Arithmetic and binding check; detailed common-cohort, purge, missingness and scientific conclusions require controller review. No cost/tradability acceptance.')
    (HERE / 'D_统计结果算术中控验收.json').write_text(json.dumps(receipt, ensure_ascii=False, indent=2))
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == '__main__':
    run()
