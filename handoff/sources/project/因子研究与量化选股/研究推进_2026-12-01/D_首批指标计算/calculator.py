"""Two native Sharadar features, one registry and score contract; no outcomes."""
from pathlib import Path
import importlib.util
import json
import re
import sys

sys.dont_write_bytecode = True
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]
FRAMEWORK = PROJECT / '因子研究与量化选股/研究框架'
sys.path.insert(0, str(FRAMEWORK))
from sharadar_adapter import available_after, mom12m, asset_growth
from sharadar_assets import asset_at_score
from sharadar_batch import native_score

_spec = importlib.util.spec_from_file_location('d_bound_input_adapter', HERE.parent / 'B_数据适配/adapter.py')
inputs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(inputs)
REGISTRY = json.loads((HERE / 'factor_specs.json').read_text())['factors']
FORBIDDEN = {'label', 'forward_return', 'entry_wealth', 'exit_wealth', 'label_status', 'label_as_of', 'expected_exit_at'}
INTERFACE_VERSION = 'D_native_features_interface_v1.1'


def canonical_period(value):
    """Only exact six-digit YYYYMM strings or integers, never numeric coercion."""
    if not isinstance(value, (str, int, np.integer)) or isinstance(value, (bool, np.bool_)):
        raise ValueError('period_id requires canonical six-digit YYYYMM')
    period = str(value)
    if not re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])', period) or period[:4] == '0000':
        raise ValueError('period_id requires valid six-digit YYYYMM')
    return period


def guard(frame):
    if any(c.lower() in FORBIDDEN or 'label' in c.lower() for c in frame.columns):
        raise ValueError('outcome fields are not feature inputs')
    out = inputs.bind(frame, 'in_memory_explicit_input')
    if out.security_id.isna().any() or out.security_id.nunique() != 1:
        raise ValueError('one exact native security required')
    return out


def calculate_one(factor_id, frame, period_id, signal_at, sessions, *, notices=None, overlay=None, exceptions=()):
    """Input rows for exactly one class; availability is independently gated at signal_at."""
    period_id = canonical_period(period_id)
    spec = REGISTRY[factor_id]
    p = guard(frame)
    clock = pd.Timestamp(signal_at)
    if clock.tzinfo is None:
        raise ValueError('timezone-aware signal required')
    sid = p.security_id.iloc[0]
    if factor_id == 'Mom12m':
        # Native class key controls identity; aliases must never splice another class.
        p['ticker'] = sid
        p['date'] = pd.to_datetime(p.date).dt.strftime('%Y-%m-%d')
        result = mom12m(p, clock, str(period_id), sessions)
        if result['raw_value'] is not None:
            reasons = inputs.window_constraints(sid, result['input_dates'][0], result['input_dates'][-1], exceptions)
            if reasons:
                result = dict(result, raw_value=None, status='unresolved_dependent_CVR_window')
    else:
        if notices is None or overlay is None:
            raise ValueError('explicit reliability inputs required')
        # Keep excluded rows: a reliability hold must not silently fall back to older facts.
        clean = inputs.clean_facts(p, sessions, 'explicit_ARY', clock, notices, overlay)
        clean['issuer_key'] = clean.security_id
        clean['currency'] = clean.currency_metadata_at_snapshot
        for col in ['date', 'reportperiod']:
            clean[col] = pd.to_datetime(clean[col]).dt.strftime('%Y-%m-%d')
        clean['ticker'] = sid
        n = notices.copy()
        n['available_at'] = available_after(n.filing_date, sessions)
        result = asset_at_score(clean, clock, sessions, n, overlay)
    raw = result.get('raw_value')
    finite = raw is not None and np.isfinite(raw)
    latest = result.get('latest_available_at')
    dates = result.get('input_dates', result.get('filing_dates', []))
    return {
        'period_id': str(period_id), 'security_id': sid, 'permaticker': int(p.permaticker.iloc[0]),
        'factor_id': factor_id, 'definition_version': spec['definition_version'],
        'raw_value': float(raw) if finite else np.nan,
        'oriented_value': float(raw) * spec['direction'] if finite else np.nan,
        'direction': spec['direction'], 'source_representation': 'raw',
        'signal_available_at': clock.isoformat(), 'latest_input_available_at': latest,
        'input_cutoff_date': max(dates) if dates else None,
        'quality_status': 'valid' if finite else 'excluded',
        'exclusion_reason': '' if finite else result['status'],
        'input_evidence': result,
    }


def score_features(features):
    """Common once-only orientation and average-tie same-month percentile scoring."""
    guard_columns = [c for c in features if 'label' in c.lower() or c.lower() in FORBIDDEN]
    if guard_columns:
        raise ValueError('outcome fields in feature batch')
    required = {'period_id', 'security_id', 'permaticker', 'factor_id', 'raw_value',
        'eligible', 'signal_available_at', 'latest_input_available_at'}
    if not required.issubset(features):
        raise ValueError('missing feature key/value/timing fields')
    features = features.copy()
    # Normalize and validate the complete batch before any groupby can drop null keys.
    features['period_id'] = features.period_id.map(canonical_period)
    ids = features.permaticker.map(inputs.native_id)
    if ids.isna().any() or features.security_id.isna().any() or not ids.eq(features.security_id).all():
        raise ValueError('native ID mismatch')
    features['permaticker'] = ids.str.removeprefix('SHARADAR:').map(int)
    if features.factor_id.isna().any() or not features.factor_id.isin(REGISTRY).all():
        raise ValueError('unknown or missing factor_id')
    for value in features.signal_available_at:
        if pd.isna(value) or pd.Timestamp(value).tzinfo is None:
            raise ValueError('timezone-aware signal required')
    signal = features.signal_available_at.map(lambda value: pd.Timestamp(value).tz_convert('UTC'))
    if signal.groupby(features.period_id).nunique().gt(1).any():
        raise ValueError('one research decision clock per period_id required across factors')
    features['signal_available_at'] = signal.map(lambda value: value.isoformat())
    if features.duplicated(['security_id', 'period_id', 'factor_id']).any():
        raise ValueError('duplicate feature key')
    if features.empty:
        return features.assign(oriented_value=pd.Series(dtype=float), score=pd.Series(dtype=float))
    frames = []
    for factor_id, rows in features.groupby('factor_id', sort=False):
        spec = REGISTRY[factor_id]
        r = rows.copy()
        ids = r.permaticker.map(inputs.native_id)
        if ids.isna().any() or not ids.eq(r.security_id).all():
            raise ValueError('native ID mismatch')
        if 'source_representation' in r and not r.source_representation.eq('raw').all():
            raise ValueError('only raw feature representation accepted')
        if 'definition_version' in r and not r.definition_version.eq(spec['definition_version']).all():
            raise ValueError('factor version mismatch')
        if 'direction' in r and not r.direction.eq(spec['direction']).all():
            raise ValueError('factor direction mismatch')
        if 'eligible' not in r or r.eligible.isna().any() or not r.eligible.isin([True, False]).all():
            raise ValueError('explicit historical eligibility required')
        if not {'signal_available_at', 'latest_input_available_at'}.issubset(r):
            raise ValueError('feature timing contract required')
        # utc=True alone would silently interpret naive clocks as UTC.
        for value in r.signal_available_at:
            if pd.isna(value) or pd.Timestamp(value).tzinfo is None:
                raise ValueError('timezone-aware signal required')
        for value in r.latest_input_available_at.dropna():
            if pd.Timestamp(value).tzinfo is None:
                raise ValueError('timezone-aware input availability required')
        signal = pd.to_datetime(r.signal_available_at, utc=True)
        latest = pd.to_datetime(r.latest_input_available_at, utc=True)
        finite = np.isfinite(pd.to_numeric(r.raw_value, errors='raise'))
        if (finite & (latest.isna() | latest.gt(signal))).any():
            raise ValueError('finite feature has missing or future input availability')
        if 'quality_status' in r and (finite & r.quality_status.ne('valid')).any():
            raise ValueError('excluded feature must not carry a finite raw value')
        if 'eligible' in r:
            r.loc[~r.eligible, 'raw_value'] = np.nan
        r['score_month'] = r.period_id.map(int)
        ranked = native_score(r, factor_id, spec['direction'])
        r = r.drop(columns=['oriented_value', 'score'], errors='ignore').merge(
            ranked[['security_id', 'score_month', 'oriented_value', 'score']],
            on=['security_id', 'score_month'], how='left', validate='one_to_one')
        frames.append(r.drop(columns='score_month'))
    result = pd.concat(frames, ignore_index=True)
    keys = ['period_id', 'security_id', 'factor_id']
    if len(result) != len(features) or set(map(tuple, result[keys].to_numpy())) != set(map(tuple, features[keys].to_numpy())):
        raise ValueError('scoring changed feature keys or row count')
    return result


def bound_features(factor_id, periods=None):
    """Read-only projection of validated old full result; never reads any outcome directory."""
    spec = REGISTRY[factor_id]
    path = FRAMEWORK / spec['retained_quality']
    filters = None if periods is None else [('score_month', 'in', [int(canonical_period(x)) for x in periods])]
    q = pd.read_parquet(path, filters=filters)
    q = q.rename(columns={'score_month': 'period_id', 'factor_input_reason': 'exclusion_reason'})
    q['period_id'] = q.period_id.astype(str)
    q['definition_version'] = spec['definition_version']
    q['direction'] = spec['direction']
    q['source_representation'] = 'raw'
    q['quality_status'] = np.where(q.score.notna(), 'valid', 'excluded')
    q['eligibility_status'] = np.where(q.eligible, 'eligible', 'ineligible')
    observed = (q.exclusion_reason.ne('missing_or_invalid_exact_endpoint') if factor_id == 'Mom12m'
        else q.date.notna() & q.date_prior.notna())
    q['input_pair_observed'] = observed & q.eligible
    q['input_status'] = np.where(q.input_pair_observed, 'observed_requires_quality_gate', 'missing_or_ineligible')
    q['score_status'] = np.where(q.score.notna(), 'scored', 'not_scored')
    entry = json.loads((PROJECT / '因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json').read_text())
    sessions = pd.read_csv(entry['calendar']['path']).rename(columns={'close': 'close_at'})
    sessions['session_date'] = pd.to_datetime(sessions.session_date).dt.strftime('%Y-%m-%d')
    dates = q.input_end_date if factor_id == 'Mom12m' else q.date
    # Cache per distinct date; available_after is date -> calendar search, not a forward join.
    unique = pd.Series(dates.dropna().unique())
    mapping = dict(zip(unique, available_after(unique, sessions)))
    q['latest_input_available_at'] = dates.map(mapping)
    q['input_cutoff_date'] = dates
    if factor_id == 'AssetGrowth':
        prior_dates = pd.Series(q.date_prior.dropna().unique())
        pmapping = dict(zip(prior_dates, available_after(prior_dates, sessions)))
        prior_at = q.date_prior.map(pmapping)
        q['latest_input_available_at'] = pd.concat([q.latest_input_available_at, prior_at], axis=1).max(axis=1)
        overlay = json.loads(Path(entry['datasets']['KHC_asset_version_overlay']).read_text())
        affected = q.security_id.eq(overlay['security_id']) & (q.reportperiod.eq(overlay['reportperiod']) | q.reportperiod_prior.eq(overlay['reportperiod']))
        corrected = available_after(pd.Series([overlay['corrected_10K_acceptance_utc'][:10]]), sessions).iloc[0]
        use = affected & pd.to_datetime(q.signal_available_at, utc=True).ge(corrected)
        q.loc[use, 'latest_input_available_at'] = q.loc[use, 'latest_input_available_at'].clip(lower=corrected)
        q.loc[use, 'input_cutoff_date'] = q.loc[use, 'input_cutoff_date'].clip(lower=overlay['corrected_10K_acceptance_utc'][:10])
    q['snapshot_id'] = 'sharadar-purpose-batch-v2.1-metadata-correction'
    columns = ['period_id','security_id','permaticker','factor_id','definition_version','eligible',
        'raw_value','direction','source_representation','oriented_value','score','quality_status',
        'exclusion_reason','signal_available_at','input_cutoff_date','latest_input_available_at',
        'snapshot_id','venue_evidence_basis','venue_has_paired_history_events',
        'eligibility_status','input_pair_observed','input_status','score_status']
    return q[columns]
