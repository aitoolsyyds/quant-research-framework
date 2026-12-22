"""Reusable research kernels. Scores and labels are separate inputs; no source downloads."""
from __future__ import annotations

import argparse
import importlib.util
import json
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd

from readiness import ROOT, bound_file, digest

TEMPLATE = ROOT.parents[1] / '.agents/skills/claude-quant/templates/factor_research.py'
_spec = importlib.util.spec_from_file_location('project_factor_research_kernels', TEMPLATE)
_kernels = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_kernels)  # Imports definitions only, never template __main__/synthetic tests.
KEY = ['period_id', 'security_id']
SCORE_COLUMNS = KEY + ['factor_id', 'score']
LABEL_COLUMNS = KEY + ['horizon_id', 'forward_return', 'label_status', 'return_unit',
                      'signal_available_at', 'entry_at', 'exit_at',
                      'expected_entry_at', 'expected_exit_at', 'label_as_of']


def inspect_contract(path, stage='evaluation'):
    contract = json.loads(path.read_text())
    if contract['schema_version'] != 3 or contract['target_scope']['listing_market'] != 'Nasdaq':
        raise ValueError('unsupported research execution contract')
    for ref in contract['immutable_references'].values():
        bound_file(ref)
    reasons = []
    if stage not in ['evaluation','label_build']:
        raise ValueError('unsupported contract execution stage')
    accepted_status = 'approved_for_research' if stage=='evaluation' else 'approved_for_label_build'
    if contract['status'] != accepted_status:
        reasons.append('exact_input_bound_execution_contract_not_frozen' if contract['status']=='authorized_parameters_waiting_data' else 'execution_contract_not_approved')
    for name, item in contract['decisions'].items():
        if item['status'] != 'confirmed' or item['value'] is None:
            reasons.append('unconfirmed_parameter:' + name)
    data_purposes = contract['required_data_purposes'] if stage=='evaluation' else contract.get('label_build_required_data_purposes',contract['required_data_purposes'])
    for purpose in data_purposes:
        ref = contract['applicable_data_batches'].get(purpose)
        if ref is None:
            reasons.append('no_accepted_applicable_data_batch:' + purpose)
        else:
            evidence = json.loads(bound_file(ref).read_text())
            if (evidence.get('status') != 'PASS' or evidence.get('purpose') != purpose
                    or evidence.get('target_scope') != contract['target_scope']):
                reasons.append('batch_not_accepted_for_contract_scope:' + purpose)
    roles = ['scores','labels','eligibility','schedule'] if stage=='evaluation' else ['scores','eligibility','schedule']
    for role in roles:
        if contract.get('input_snapshots', {}).get(role) is None:
            reasons.append('no_bound_input_snapshot:' + role)
    if stage=='label_build':
        for role in ['label_plans','economic_wealth']:
            if contract.get('label_build_inputs',{}).get(role) is None:
                reasons.append('no_bound_label_build_input:' + role)
        if contract.get('valuation_policy') is None:
            reasons.append('no_accepted_economic_valuation_policy')
    approval = contract.get('controller_contract_acceptance')
    if approval is None:
        reasons.append('no_controller_acceptance_for_exact_contract')
    else:
        accepted = json.loads(bound_file(approval).read_text())
        # The approval is a sidecar: changing parameters invalidates its parameter hash.
        parameter_hash = hashlib.sha256(json.dumps(
            contract['decisions'], sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        payload = {key:value for key,value in contract.items() if key != 'controller_contract_acceptance'}
        payload_hash = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        owner = bound_file(approval).resolve()
        if (not owner.is_relative_to((ROOT.parent/'中控').resolve()) or accepted.get('status') != 'PASS'
                or accepted.get('decision_sha256') != parameter_hash
                or accepted.get('contract_payload_sha256') != payload_hash):
            reasons.append('controller_acceptance_not_for_current_decisions')
    return {'status': 'READY' if not reasons else 'WAIT', 'reasons': reasons,
            'contract_sha256': digest(path), 'formal_research_allowed': not reasons,
            'production_export_allowed': False}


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


def blend_complete(scores, factor_ids, weights):
    """Complete-case blend uses factor availability only, never outcome availability."""
    rows = _scores(scores)
    if len(factor_ids) < 2 or len(set(factor_ids)) != len(factor_ids) or set(weights) != set(factor_ids):
        raise ValueError('explicit unique factors and weights required')
    if any(not np.isfinite(w) or w < 0 for w in weights.values()) or not np.isclose(sum(weights.values()), 1):
        raise ValueError('blend weights must be finite, nonnegative and sum to one')
    wide = rows.loc[rows.factor_id.isin(factor_ids)].pivot(index=KEY, columns='factor_id', values='score').reindex(columns=factor_ids)
    complete = wide.notna().all(axis=1)
    coverage = wide.notna().add_prefix('has_').reset_index()
    coverage['all_factors_present'] = complete.to_numpy()
    common = wide.loc[complete]
    name = 'blend:' + '+'.join(factor_ids)
    if name in set(rows.factor_id):
        raise ValueError('blend identifier collides with an input factor')
    blended = common.mul(pd.Series(weights)).sum(axis=1).rename('score').reset_index()
    blended['factor_id'] = name
    originals = rows.loc[rows.factor_id.isin(factor_ids)].merge(common.reset_index()[KEY], on=KEY, how='inner', validate='many_to_one')
    return pd.concat([originals[SCORE_COLUMNS], blended[SCORE_COLUMNS]], ignore_index=True), coverage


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


def _evaluate_verified_frames(scores, labels, eligible, rules, contract_path, schedule):
    """Formal entry requires explicit contract and applicable accepted data batches."""
    admission = inspect_contract(contract_path)
    if not admission['formal_research_allowed']:
        raise ValueError('formal research blocked: ' + '; '.join(admission['reasons']))
    if set(eligible.columns) != set(KEY) or eligible.isna().any().any() or eligible.duplicated(KEY).any():
        raise ValueError('eligible input must be a unique historical eligible-key set')
    approved = json.loads(Path(contract_path).read_text())['decisions']['evaluation_rules']['value']
    if rules != approved:
        raise ValueError('evaluation rules differ from approved contract')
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


def _common_verified_frames(scores, labels, eligible, factor_ids, weights, rules, contract_path, schedule):
    admission = inspect_contract(contract_path)
    if not admission['formal_research_allowed']:
        raise ValueError('formal common-sample research blocked: ' + '; '.join(admission['reasons']))
    setup = json.loads(Path(contract_path).read_text())['decisions']['multi_factor_setup']['value']
    if factor_ids != setup['factor_ids'] or weights != setup['weights']:
        raise ValueError('blend differs from approved factor or weight specification')
    comparable, availability = blend_complete(scores, factor_ids, weights)
    blend_name = 'blend:' + '+'.join(factor_ids)
    selected_schedule = schedule.loc[schedule.factor_id.isin(factor_ids)].copy()
    blend_schedule = selected_schedule[['period_id']].drop_duplicates().assign(factor_id=blend_name)
    comparison_schedule = pd.concat([selected_schedule, blend_schedule], ignore_index=True)
    metrics, groups = _evaluate_verified_frames(comparable, labels, eligible, rules, contract_path, comparison_schedule)
    deltas = []
    for (period, horizon), block in metrics.groupby(['period_id', 'horizon_id']):
        combined = block.loc[block.factor_id.eq(blend_name)]
        if combined.empty:
            continue
        for row in block.loc[~block.factor_id.eq(blend_name)].itertuples():
            deltas.append({'period_id':period, 'horizon_id':horizon, 'single_factor':row.factor_id,
                           'common_n':row.n_scored, 'delta_rank_ic':combined.rank_ic.iloc[0]-row.rank_ic,
                           'delta_gross_spread':combined.gross_spread.iloc[0]-row.gross_spread})
    return metrics, groups, pd.DataFrame(deltas), availability



def key_fingerprint(frame, columns):
    keys = [tuple(str(v) for v in row) for row in frame[columns].itertuples(index=False, name=None)]
    return hashlib.sha256(json.dumps(sorted(keys), ensure_ascii=False).encode()).hexdigest()


def require_declared_factors(frame, allowed_factors):
    if set(frame.factor_id) - set(allowed_factors):
        raise ValueError('input contains undeclared factor')


def factor_correlations(scores, factor_ids):
    """Same-period complete-input score redundancy, never future-return information."""
    rows = _scores(scores)
    wide = rows.loc[rows.factor_id.isin(factor_ids)].pivot(index=KEY, columns='factor_id', values='score').reindex(columns=factor_ids)
    common = wide.loc[wide.notna().all(axis=1)]
    records = []
    for period, block in common.groupby(level='period_id'):
        matrix = block.corr(method='spearman')
        for a in factor_ids:
            for b in factor_ids:
                records.append({'period_id':period,'factor_a':a,'factor_b':b,
                                'common_n':len(block),'spearman':matrix.at[a,b]})
    return pd.DataFrame(records)


def read_bound_table(ref, columns, key_columns):
    """Load exact approved CSV bytes, schema and row keys. No arbitrary frame admission."""
    path = bound_file(ref)
    frame = pd.read_csv(path, dtype=str)
    if frame.columns.tolist() != columns or len(frame) != ref['row_count']:
        raise ValueError('bound input schema or row count differs')
    if frame[key_columns].isna().any().any() or frame.duplicated(key_columns).any():
        raise ValueError('bound input has missing or duplicate keys')
    if key_fingerprint(frame, key_columns) != ref['key_sha256']:
        raise ValueError('bound input row-key fingerprint differs')
    return frame


def load_bound_signal_inputs(contract):
    refs = contract['input_snapshots']
    schedule = read_bound_table(refs['schedule'], ['period_id','factor_id','signal_available_at'], ['period_id','factor_id'])
    scores = read_bound_table(refs['scores'], SCORE_COLUMNS+['signal_available_at'], KEY+['factor_id'])
    eligible = read_bound_table(refs['eligibility'], KEY, KEY)
    setup = contract['decisions']['primary_and_reuse_factor']['value']
    allowed_factors = {setup['primary'], setup['reuse']}
    require_declared_factors(scores, allowed_factors)
    require_declared_factors(schedule, allowed_factors)
    allowed_periods = set(schedule.period_id)
    if set(scores.period_id)-allowed_periods or set(eligible.period_id)-allowed_periods:
        raise ValueError('input period outside bound score schedule')
    dates = contract['decisions']['evaluation_dates']['value']
    if contract['decisions']['lookback_and_updates']['value']['score_frequency'] != 'monthly':
        raise ValueError('bound monthly runner cannot reinterpret another scoring frequency')
    periods = pd.PeriodIndex(schedule.period_id, freq='M')
    if (periods < pd.Period(dates['start'],freq='M')).any() or (periods > pd.Period(dates['end'],freq='M')).any():
        raise ValueError('schedule lies outside approved evaluation dates')
    for frame in [schedule, scores]:
        for value in frame.signal_available_at:
            if pd.Timestamp(value).tzinfo is None:
                raise ValueError('actual scoring clock must be timezone-aware')
        frame['signal_available_at'] = pd.to_datetime(frame.signal_available_at, utc=True)
    if schedule.groupby('period_id').signal_available_at.nunique().gt(1).any():
        raise ValueError('shared labels require an approved common period scoring clock')
    joined = scores.merge(schedule,on=['period_id','factor_id'],how='left',suffixes=('_actual','_scheduled'),validate='many_to_one')
    if not joined.signal_available_at_actual.eq(joined.signal_available_at_scheduled).all():
        raise ValueError('score time differs from bound actual schedule')
    if len(scores[KEY].drop_duplicates().merge(eligible,on=KEY,how='inner')) != len(scores[KEY].drop_duplicates()):
        raise ValueError('score security is outside the bound historical eligible universe')
    _scores(scores[SCORE_COLUMNS])
    return scores, eligible, schedule


def require_actual_signal_clock(frame, schedule):
    if set(frame.period_id)-set(schedule.period_id):
        raise ValueError('label/plan period outside bound schedule')
    for value in frame.signal_available_at:
        if pd.Timestamp(value).tzinfo is None:
            raise ValueError('label/plan signal clock must be timezone-aware')
    frame = frame.copy()
    frame['signal_available_at'] = pd.to_datetime(frame.signal_available_at,utc=True)
    clocks = schedule[['period_id','signal_available_at']].drop_duplicates()
    aligned = frame.merge(clocks,on='period_id',how='left',suffixes=('_label','_actual'),validate='many_to_one')
    if not aligned.signal_available_at_label.eq(aligned.signal_available_at_actual).all():
        raise ValueError('label self-declared signal time differs from actual score clock')
    return frame


def load_bound_inputs(contract_path):
    admission = inspect_contract(contract_path)
    if not admission['formal_research_allowed']:
        raise ValueError('formal research blocked: ' + '; '.join(admission['reasons']))
    contract = json.loads(Path(contract_path).read_text())
    scores,eligible,schedule = load_bound_signal_inputs(contract)
    labels = read_bound_table(contract['input_snapshots']['labels'],LABEL_COLUMNS,KEY+['horizon_id'])
    labels = require_actual_signal_clock(labels,schedule)
    horizon_ids=contract['decisions']['evaluation_rules']['value']['horizon_ids']
    expected=eligible.merge(pd.DataFrame({'horizon_id':horizon_ids}),how='cross')
    if set(map(tuple,labels[KEY+['horizon_id']].itertuples(index=False,name=None))) != set(map(tuple,expected.itertuples(index=False,name=None))):
        raise ValueError('label rows must cover every eligible key/horizon, including missing and immature states')
    labels = validate_labels(labels,horizon_ids)
    return contract,scores[SCORE_COLUMNS],labels,eligible,schedule[['period_id','factor_id']]


def evaluate_horizons(contract_path):
    """Formal public entry: accepts a bound contract path, never caller-supplied tables."""
    contract, scores, labels, eligible, schedule = load_bound_inputs(contract_path)
    return _evaluate_verified_frames(scores, labels, eligible,
                                    contract['decisions']['evaluation_rules']['value'], contract_path, schedule)


def common_sample_increment(contract_path):
    contract, scores, labels, eligible, schedule = load_bound_inputs(contract_path)
    blend = contract['decisions']['multi_factor_setup']['value']
    return _common_verified_frames(scores, labels, eligible, blend['factor_ids'], blend['weights'],
                                   contract['decisions']['evaluation_rules']['value'], contract_path, schedule)


def purge_before(labels, next_entry_at):
    """Only earlier training candidates may be supplied; remove crossing intervals."""
    boundary = pd.Timestamp(next_entry_at)
    if boundary.tzinfo is None:
        raise ValueError('boundary must be timezone-aware')
    return labels.loc[labels['expected_exit_at'].lt(boundary)].copy()


def summarize_hac(values, expected_periods, *, lag, minimum_periods, horizon_months=1):
    """OLS/HAC backend in existing board .venv; never compress missing metric dates."""
    if values.index.has_duplicates or type(lag) is not int or lag < 0:
        raise ValueError('invalid series index or HAC lag')
    if type(horizon_months) is not int or horizon_months < 1 or lag < horizon_months-1:
        raise ValueError('HAC lag must cover at least horizon months minus one')
    if (type(minimum_periods) is not int or minimum_periods < 2 or not len(expected_periods)
            or len(set(expected_periods)) != len(expected_periods) or list(expected_periods) != sorted(expected_periods)):
        raise ValueError('expected calendar periods must be unique, ordered and explicit')
    aligned = values.reindex(expected_periods)
    if aligned.isna().any() or not np.isfinite(aligned).all():
        return {'status':'WAIT_missing_metric_periods', 'mean':None, 'standard_error':None}
    if len(aligned) < minimum_periods or lag >= len(aligned)-1:
        return {'status':'insufficient_periods', 'mean':None, 'standard_error':None}
    import statsmodels.api as sm
    fit = sm.OLS(aligned.to_numpy(float), np.ones((len(aligned), 1))).fit(cov_type='HAC', cov_kwds={'maxlags':lag})
    low, high = fit.conf_int(alpha=.05)[0]
    return {'status':'computed', 'n':len(aligned), 'mean':float(fit.params[0]),
            'standard_error':float(fit.bse[0]), 'p_value':float(fit.pvalues[0]), 't_stat':float(fit.tvalues[0]), 'ci_low':float(low), 'ci_high':float(high), 'lag':lag}




def append_trial(log_path, record):
    """Append-only trial metadata, including failures; never rewrite a prior trial ID."""
    if not Path(log_path).resolve().is_relative_to(ROOT.resolve()):
        raise ValueError('trial log must remain in research framework directory')
    required = {'trial_id','trial_type','timestamp','hypothesis','config_sha256','data_version',
                'code_sha256','prior_exposure','changed_fields','result_paths','decision','failure_reason'}
    if set(record) != required or record['trial_type'] not in ['research','program_check']:
        raise ValueError('explicit complete trial metadata required')
    if pd.Timestamp(record['timestamp']).tzinfo is None:
        raise ValueError('trial timestamp must be timezone-aware')
    if log_path.exists():
        for line in log_path.read_text().splitlines():
            if json.loads(line)['trial_id'] == record['trial_id']:
                raise ValueError('trial ID already recorded; append a new version')
    with log_path.open('a') as stream:
        stream.write(json.dumps(record,ensure_ascii=False,allow_nan=False)+'\n')


def holm_family(results, expected_test_ids):
    """Correct one predeclared family only; missing tests never shrink the family."""
    if not expected_test_ids or len(set(expected_test_ids)) != len(expected_test_ids):
        raise ValueError('duplicate planned hypothesis identifier')
    if set(results) != set(expected_test_ids):
        raise ValueError('observed tests do not match predeclared family')
    if any(value is None or not np.isfinite(value) for value in results.values()):
        return {'status':'WAIT_undefined_family_member','adjusted_p':None}
    if any(not 0 <= value <= 1 for value in results.values()):
        raise ValueError('invalid p value')
    from statsmodels.stats.multitest import multipletests
    ordered=[results[key] for key in expected_test_ids]
    adjusted=multipletests(ordered,method='holm')[1]
    return {'status':'computed','adjusted_p':dict(zip(expected_test_ids,map(float,adjusted)))}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inspect-contract', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(inspect_contract(args.inspect_contract), ensure_ascii=False, indent=2))

