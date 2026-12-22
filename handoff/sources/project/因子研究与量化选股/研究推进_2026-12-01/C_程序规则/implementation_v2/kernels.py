"""Pinned arithmetic only; no old I/O or admission routines."""
from __future__ import annotations
import numpy as np
import pandas as pd
from types import SimpleNamespace
def information_coefficient(
    factor_df: pd.DataFrame,
    fwd_ret_df: pd.DataFrame,
    method: str = "spearman",
) -> pd.Series:
    """Per-date IC: cross-sectional corr(factor_t, fwd_ret_t).

    method='spearman' (default) -> rank IC; 'pearson' -> linear IC. For each date
    the correlation is taken over assets present in BOTH frames with non-NaN
    values. Dates with <2 paired names yield NaN. The result is a Series indexed
    by date — the time series of daily cross-sectional skill.

    Sign convention: positive IC means high factor today -> high return next; a
    factor whose IC is reliably NEGATIVE is still a signal (flip it).
    """
    if method not in ("spearman", "pearson"):
        raise ValueError("method must be 'spearman' or 'pearson'")

    fr = fwd_ret_df.reindex_like(factor_df)
    ic = pd.Series(np.nan, index=factor_df.index, dtype=float)

    for t in factor_df.index:
        pair = pd.concat([factor_df.loc[t], fr.loc[t]], axis=1).dropna()
        if len(pair) < 2:
            continue
        a = pair.iloc[:, 0]
        b = pair.iloc[:, 1]
        if method == "spearman":
            a = a.rank()
            b = b.rank()
        # constant input -> correlation undefined; leave as NaN
        if a.std(ddof=1) == 0 or b.std(ddof=1) == 0:
            continue
        ic.loc[t] = np.corrcoef(a.to_numpy(float), b.to_numpy(float))[0, 1]

    return ic
_kernels=SimpleNamespace(information_coefficient=information_coefficient)
KEY = ['period_id', 'security_id']

SCORE_COLUMNS = KEY + ['factor_id', 'score']

LABEL_COLUMNS = KEY + ['horizon_id', 'forward_return', 'label_status', 'return_unit',
                      'signal_available_at', 'entry_at', 'exit_at',
                      'expected_entry_at', 'expected_exit_at', 'label_as_of']

def _scores(scores):
    if set(scores.columns) != set(SCORE_COLUMNS) or scores[KEY + ['factor_id']].isna().any().any():
        raise ValueError('score schema must contain only period/security/factor/score, never future labels')
    if scores.duplicated(KEY + ['factor_id']).any():
        raise ValueError('duplicate score key')
    values = pd.to_numeric(scores['score'], errors='raise')
    if (~np.isfinite(values) & values.notna()).any() or not values.dropna().between(0, 1, inclusive='right').all():
        raise ValueError('scores must be finite percentiles in (0,1] or explicit missing')
    out = scores.copy().reset_index(drop=True)
    out['score'] = values.to_numpy()
    return out

def form_groups(scores, group_count, tie_policy):
    """Form all groups BEFORE any outcome join; preserve missing-score records."""
    if type(group_count) is not int or group_count < 2 or tie_policy not in ['block_spread', 'disclose_split']:
        raise ValueError('explicit supported grouping policy required')
    rows = _scores(scores)
    rows['group'] = pd.Series(pd.NA, index=rows.index, dtype='Int64')
    rows['tie_split'] = False
    rows['constant_score'] = False
    for _, block in rows.groupby(['period_id', 'factor_id'], sort=True):
        valid = block.loc[block.score.notna()].sort_values(['score', 'security_id'], kind='stable')
        n = len(valid)
        if n < group_count:
            continue
        groups = (np.arange(n) * group_count // n) + 1
        split = bool(np.any((np.diff(groups) != 0) & (np.diff(valid.score.to_numpy()) == 0)))
        rows.loc[valid.index, 'group'] = groups
        rows.loc[block.index, 'tie_split'] = split
        rows.loc[block.index, 'constant_score'] = valid.score.nunique() == 1
    return rows

def validate_labels(labels, expected_horizons):
    if set(labels.columns) != set(LABEL_COLUMNS) or labels[KEY + ['horizon_id', 'label_status']].isna().any().any():
        raise ValueError('independent label schema missing')
    if labels.duplicated(KEY + ['horizon_id']).any() or set(labels.horizon_id) - set(expected_horizons):
        raise ValueError('duplicate label key or undeclared horizon')
    if not labels.return_unit.eq('decimal').all():
        raise ValueError('labels must use explicitly verified decimal return units')
    allowed = ['valid', 'not_matured', 'matured_missing', 'delisted_unresolved', 'action_unresolved', 'missing_quote', 'suspended']
    if not labels.label_status.isin(allowed).all():
        raise ValueError('unknown label status')
    out = labels.copy()
    time_cols = ['signal_available_at', 'entry_at', 'exit_at', 'expected_entry_at', 'expected_exit_at', 'label_as_of']
    for col in time_cols:
        for value in out[col].dropna():
            if pd.Timestamp(value).tzinfo is None:
                raise ValueError('timezone-naive label timestamp: ' + col)
        out[col] = pd.to_datetime(out[col], utc=True)
    if out[['signal_available_at', 'expected_entry_at', 'expected_exit_at', 'label_as_of']].isna().any().any():
        raise ValueError('every label needs planned interval, signal and as-of timestamps')
    if not (out.signal_available_at.lt(out.expected_entry_at) & out.expected_entry_at.lt(out.expected_exit_at)).all():
        raise ValueError('planned label interval violates signal-before-entry or entry-before-exit')
    valid = out.label_status.eq('valid')
    values = pd.to_numeric(out.forward_return, errors='raise')
    out['forward_return'] = values
    if not np.isfinite(values.loc[valid]).all() or values.loc[valid].lt(-1).any() or values.loc[~valid].notna().any():
        raise ValueError('invalid labels cannot supply returns; valid labels need finite returns')
    if not (out.loc[valid, 'entry_at'].eq(out.loc[valid, 'expected_entry_at']) & out.loc[valid, 'exit_at'].eq(out.loc[valid, 'expected_exit_at'])).all():
        raise ValueError('actual label interval shortened or moved')
    if not out.loc[valid, 'label_as_of'].ge(out.loc[valid, 'expected_exit_at']).all():
        raise ValueError('valid label not matured')
    future = out.label_status.eq('not_matured')
    if not out.loc[future, 'label_as_of'].lt(out.loc[future, 'expected_exit_at']).all():
        raise ValueError('already due but missing label cannot be called not_matured')
    if out.loc[~future, 'label_as_of'].lt(out.loc[~future, 'expected_exit_at']).any():
        raise ValueError('not-yet-due label needs not_matured status')
    return out

def _rank_ic(scores, returns):
    x = pd.DataFrame([scores.to_numpy()], index=[0])
    y = pd.DataFrame([returns.to_numpy()], index=[0])
    return float(_kernels.information_coefficient(x, y, method='spearman').iloc[0])

def evaluate_arithmetic(scores, labels, eligible, rules, contract_path, schedule):
    """Formal entry requires explicit contract and applicable accepted data batches."""
    if set(eligible.columns) != set(KEY) or eligible.isna().any().any() or eligible.duplicated(KEY).any():
        raise ValueError('eligible input must be a unique historical eligible-key set')
    scores = _scores(scores)
    scored_keys = scores[KEY].drop_duplicates()
    if len(scored_keys.merge(eligible, on=KEY, how='inner')) != len(scored_keys):
        raise ValueError('scores contain securities outside historical eligibility')
    labels = validate_labels(labels, rules['horizon_ids'])
    if (set(schedule.columns) != {'period_id','factor_id'} or schedule.isna().any().any()
            or schedule.duplicated(['period_id','factor_id']).any()):
        raise ValueError('an explicit unique expected score-batch schedule is required')
    observed = scores[['period_id','factor_id']].drop_duplicates()
    if len(observed.merge(schedule, on=['period_id','factor_id'], how='inner')) != len(observed):
        raise ValueError('score batch outside declared schedule')
    grouped = form_groups(scores, rules['group_count'], rules['tie_policy'])
    records, group_records = [], []
    previous = {}
    for batch in schedule.sort_values(['period_id','factor_id']).itertuples(index=False):
        period, factor = batch.period_id, batch.factor_id
        block = grouped.loc[grouped.period_id.eq(period) & grouped.factor_id.eq(factor)]
        active = block.loc[block.score.notna()]
        pool = eligible.loc[eligible.period_id.eq(period)]
        top = set(active.loc[active.group.eq(rules['group_count']), 'security_id'])
        old = previous.get(factor)
        turnover = np.nan if old is None or not top else len(top - old) / len(top)
        if not len(active):
            previous.pop(factor, None)
        else:
            previous[factor] = top
        for horizon in rules['horizon_ids']:
            answers = labels.loc[labels.horizon_id.eq(horizon)]
            # Keep eligible names without factor scores for the first baseline.
            universe = pool.merge(answers, on=KEY, how='left', validate='one_to_one')
            pair = active.merge(answers, on=KEY, how='left', validate='one_to_one')
            valid_universe = universe.loc[universe.label_status.eq('valid')]
            paired = pair.loc[pair.label_status.eq('valid')]
            n, n_pair = len(active), len(paired)
            coverage = n_pair / n if n else np.nan
            sample_status = 'computed'
            if n < rules['min_scores'] or n_pair < rules['min_pairs'] or not n or coverage < rules['min_coverage']:
                sample_status = 'insufficient_coverage'
            ic_status = sample_status
            if sample_status == 'computed' and (paired.score.nunique() < 2 or paired.forward_return.nunique() < 2):
                ic_status = 'constant_input'
            ic = _rank_ic(paired.score, paired.forward_return) if ic_status == 'computed' else np.nan
            group_means, group_counts = {}, {}
            for q in range(1, rules['group_count'] + 1):
                formed = active.loc[active.group.eq(q)]
                observed = paired.loc[paired.group.eq(q)]
                group_counts[q] = len(observed)
                group_means[q] = observed.forward_return.mean() if len(observed) >= rules['min_group_labels'] else np.nan
                group_records.append({'period_id':period, 'factor_id':factor, 'horizon_id':horizon,
                                      'group':q, 'formed_count':len(formed), 'labeled_count':len(observed),
                                      'gross_return':group_means[q]})
            spread_status = sample_status
            if any(count < rules['min_group_labels'] for count in group_counts.values()):
                spread_status = 'undersized_group'
            if bool(block.tie_split.any()) and rules['tie_policy'] == 'block_spread':
                spread_status = 'tie_split'
            if bool(block.constant_score.any()):
                spread_status = 'constant_input'
            spread = group_means[rules['group_count']] - group_means[1] if spread_status == 'computed' else np.nan
            baseline_all = valid_universe.forward_return.mean()
            baseline_paired = paired.forward_return.mean()
            records.append({'period_id':period, 'factor_id':factor, 'horizon_id':horizon,
                            'eligible_total':len(pool), 'n_scored':n, 'eligible_labeled':len(valid_universe),
                            'n_paired':n_pair, 'label_coverage':coverage, 'rank_ic':ic, 'ic_status':ic_status,
                            'gross_spread':spread, 'spread_status':spread_status,
                            'eligible_baseline':baseline_all, 'paired_baseline':baseline_paired,
                            'baseline_difference':baseline_paired-baseline_all,
                            'membership_change':turnover,
                            'score_batch_status':('missing_batch_record' if block.empty else 'no_valid_scores' if not n else 'scores_present'),
                            'score_rows_without_label_record':int(pair.label_status.isna().sum()),
                            'not_matured':int(pair.label_status.eq('not_matured').sum()),
                            'matured_unresolved':int(pair.label_status.isin(['matured_missing','delisted_unresolved','action_unresolved','missing_quote','suspended']).sum())})
    return pd.DataFrame(records), pd.DataFrame(group_records)
PLAN_COLUMNS = KEY + ['horizon_id','signal_available_at','expected_entry_at','expected_exit_at']

WEALTH_COLUMNS = KEY + ['horizon_id','entry_at','exit_at','entry_wealth','exit_wealth',
                        'currency','valuation_status','valuation_policy_id','source_evidence_ref']

def build_labels_from_wealth(plans, valuations, *, as_of, accepted_policy_id, expected_horizons):
    """Produce one status-bearing label per planned key, without dropping missing wealth.
    Accepted valuations must already reconcile all dividends/splits/stock/CVR rights.
    Nominal research wealth and actual ledger cash availability remain separate.
    """
    if set(plans.columns) != set(PLAN_COLUMNS) or set(valuations.columns) != set(WEALTH_COLUMNS):
        raise ValueError('explicit plan and separate economic-wealth schemas required')
    keys=KEY+['horizon_id']
    if plans[keys].isna().any().any() or valuations[keys].isna().any().any() or plans.duplicated(keys).any() or valuations.duplicated(keys).any():
        raise ValueError('missing or duplicate label/wealth keys')
    if set(map(tuple,valuations[keys].itertuples(index=False,name=None))) - set(map(tuple,plans[keys].itertuples(index=False,name=None))):
        raise ValueError('wealth record outside declared label plans')
    statuses=['accepted_economic_wealth','delisted_unresolved','action_unresolved','missing_quote','suspended','matured_missing']
    if not valuations.valuation_status.dropna().isin(statuses).all():
        raise ValueError('unknown economic-wealth status')
    if not accepted_policy_id:
        raise ValueError('event/dividend/cash valuation policy must be explicitly accepted')
    clock=pd.Timestamp(as_of)
    if clock.tzinfo is None:
        raise ValueError('label as-of must be timezone-aware')
    rows=plans.merge(valuations,on=keys,how='left',validate='one_to_one')
    for col in ['signal_available_at','expected_entry_at','expected_exit_at','entry_at','exit_at']:
        for value in rows[col].dropna():
            if pd.Timestamp(value).tzinfo is None:raise ValueError('naive label interval timestamp')
        rows[col]=pd.to_datetime(rows[col],utc=True)
    rows['label_as_of']=clock
    rows['return_unit']='decimal'
    rows['forward_return']=np.nan
    rows['label_status']='matured_missing'
    not_due=rows.expected_exit_at.gt(clock)
    rows.loc[not_due,'label_status']='not_matured'
    unresolved=['delisted_unresolved','action_unresolved','missing_quote','suspended']
    for status in unresolved:
        rows.loc[~not_due & rows.valuation_status.eq(status),'label_status']=status
    observed=~not_due & rows.valuation_status.eq('accepted_economic_wealth')
    if (rows.loc[observed,'valuation_policy_id'].ne(accepted_policy_id).any()
            or rows.loc[observed,'source_evidence_ref'].isna().any()
            or rows.loc[observed,'currency'].isna().any()):
        raise ValueError('observed wealth lacks accepted policy, currency or actual evidence reference')
    start=pd.to_numeric(rows.entry_wealth,errors='raise')
    end=pd.to_numeric(rows.exit_wealth,errors='raise')
    if (not np.isfinite(start.loc[observed]).all() or not np.isfinite(end.loc[observed]).all()
            or start.loc[observed].le(0).any() or end.loc[observed].lt(0).any()):
        raise ValueError('wealth units/values invalid; do not impute terminal wealth')
    if not (rows.loc[observed,'entry_at'].eq(rows.loc[observed,'expected_entry_at'])
            & rows.loc[observed,'exit_at'].eq(rows.loc[observed,'expected_exit_at'])).all():
        raise ValueError('wealth interval shortened or changed from the declared plan')
    rows.loc[observed,'forward_return']=end.loc[observed]/start.loc[observed]-1
    rows.loc[observed,'label_status']='valid'
    labels=validate_labels(rows[LABEL_COLUMNS],expected_horizons)
    audit=rows[keys+['valuation_status','valuation_policy_id','source_evidence_ref','currency']].copy()
    return labels,audit
