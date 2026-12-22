"""Sharadar split-adjusted-unit research kernels; no universe acceptance or evaluation."""
from __future__ import annotations

import numpy as np
import pandas as pd

UNIT_MODE = 'single_snapshot_split_adjusted_share_units'
METADATA_ACTIONS = frozenset(['namechangeto', 'namechangefrom', 'tickerchangeto', 'tickerchangefrom',
    'relation', 'sicchangeto', 'sicchangefrom', 'exchangefrom', 'exchangeto', 'listed', 'initiated'])


def available_after(dates, sessions, extra_sessions=0):
    """Assumption: close of first exchange session strictly after date, plus delay."""
    if extra_sessions not in (0, 1, 2):
        raise ValueError('undeclared delay view')
    schedule = sessions.sort_values('session_date')
    days = pd.to_datetime(schedule.session_date).dt.normalize().to_numpy()
    closes = pd.to_datetime(schedule.close_at, utc=True).reset_index(drop=True)
    if pd.Index(days).has_duplicates or not closes.is_monotonic_increasing:
        raise ValueError('invalid session schedule')
    result = []
    for date in pd.to_datetime(dates):
        position = days.searchsorted(date.normalize().to_datetime64(), side='right') + extra_sessions
        result.append(closes.iloc[position] if position < len(closes) else pd.NaT)
    return pd.Series(result, index=dates.index, dtype='datetime64[ns, UTC]')


def mom12m(prices, score_at, period_id, sessions, extra_sessions=0):
    """One security only; 11 complete calendar returns, excluding score month."""
    p = prices.copy()
    if p.ticker.nunique() != 1 or p.duplicated(['ticker', 'date']).any():
        raise ValueError('mixed classes or duplicate daily prices')
    clock = pd.Timestamp(score_at)
    if clock.tzinfo is None:
        raise ValueError('score clock must have timezone')
    p['available_at'] = available_after(p.date, sessions, extra_sessions)
    p['month'] = pd.to_datetime(p.date).dt.to_period('M')
    p['value'] = pd.to_numeric(p.closeadj, errors='coerce')
    months = pd.period_range(pd.Period(str(period_id), freq='M') - 12, periods=12, freq='M')
    # Choose actual calendar endpoint first. Never replace an unavailable endpoint with an older day.
    calendar = sessions.copy()
    calendar['month'] = pd.to_datetime(calendar.session_date).dt.to_period('M')
    expected = calendar.groupby('month').session_date.max().reindex(months)
    endpoints = p.set_index('date').reindex(expected.tolist())
    endpoints['date'] = expected.tolist()
    if expected.isna().any():
        return {'status': 'missing_calendar_month_endpoint', 'raw_value': None}
    if endpoints.available_at.isna().any() or (endpoints.available_at > clock).any():
        return {'status': 'missing_or_unavailable_month_endpoint', 'raw_value': None}
    values = endpoints.value.to_numpy(dtype=float)
    if not (np.isfinite(values) & (values > 0)).all():
        return {'status': 'invalid_month_endpoint', 'raw_value': None}
    returns = values[1:] / values[:-1] - 1
    return {'status': 'computed_engineering', 'raw_value': float(np.prod(1 + returns) - 1),
            'direction': 1, 'input_dates': endpoints.date.tolist(),
            'latest_available_at': endpoints.available_at.max().isoformat(),
            'price_basis': 'vendor_snapshot_closeadj', 'period_id': str(period_id)}


def asset_growth(facts, score_at, sessions, extra_sessions=0, *, prepared_availability=False):
    """ARY only; consecutive fiscal years, same issuer/currency; ambiguous vintages rejected."""
    required = {'issuer_key', 'currency', 'ticker', 'dimension', 'date', 'reportperiod', 'fiscalperiod', 'assets'}
    if not required.issubset(facts):
        raise ValueError('missing ARY identity/period contract')
    p = facts.loc[facts.dimension.eq('ARY')].copy()
    if prepared_availability:
        if extra_sessions != 0 or 'available_at' not in p:
            raise ValueError('prepared primary availability required')
        p['available_at'] = pd.to_datetime(p.available_at, utc=True)
    else:
        p['available_at'] = available_after(p.date, sessions, extra_sessions)
    clock = pd.Timestamp(score_at)
    if clock.tzinfo is None:
        raise ValueError('score clock must have timezone')
    p = p.loc[p.available_at.notna() & p.available_at.le(clock)].copy()
    if p.empty:
        return {'status': 'no_available_ARY', 'raw_value': None}
    if p.issuer_key.nunique(dropna=False) != 1 or p.issuer_key.isna().any():
        raise ValueError('explicit single issuer lineage required')
    p['year'] = p.fiscalperiod.str.extract(r'^(\d{4})-FY$')[0].astype('Int64')
    if p.year.isna().any():
        return {'status': 'unverified_annual_fiscal_period', 'raw_value': None}
    p = p.sort_values('reportperiod')
    current = p.iloc[-1]
    selected = p.loc[p.year.isin([current.year, current.year - 1])]
    if selected.duplicated(['issuer_key', 'fiscalperiod']).any():
        return {'status': 'ambiguous_available_annual_vintages', 'raw_value': None}
    prior = selected.loc[selected.year.eq(current.year - 1)]
    if len(prior) != 1:
        return {'status': 'nonconsecutive_annual_periods', 'raw_value': None}
    prior = prior.iloc[0]
    gap = (pd.Timestamp(current.reportperiod) - pd.Timestamp(prior.reportperiod)).days
    if not 350 <= gap <= 380 or current.currency != prior.currency or not current.currency:
        return {'status': 'annual_period_or_currency_mismatch', 'raw_value': None}
    a, b = pd.to_numeric(pd.Series([current.assets, prior.assets]), errors='coerce')
    if not np.isfinite([a, b]).all() or b <= 0 or a < 0:
        return {'status': 'invalid_assets', 'raw_value': None}
    return {'status': 'computed_engineering', 'raw_value': float(a / b - 1), 'direction': -1,
            'filing_dates': [prior.date, current.date], 'reportperiods': [prior.reportperiod, current.reportperiod],
            'latest_available_at': max(prior.available_at, current.available_at).isoformat(),
            'vintage_acceptance': 'requires_independent_AR_source_batch', 'issuer_key': str(current.issuer_key)}


def split_adjusted_wealth(entry, exit, actions, *, unit_mode, snapshot_id):
    """One normalized share. Split events never change quantity in this unit mode."""
    if unit_mode != UNIT_MODE or not snapshot_id:
        raise ValueError('fixed snapshot adjusted unit mode required')
    for quote in [entry, exit]:
        if (not quote.get('security_id') or quote.get('snapshot_id') != snapshot_id
                or quote.get('unit_mode') != unit_mode):
            raise ValueError('quote stable ID/snapshot/basis binding missing or mismatched')
    if actions.attrs.get('snapshot_id') != snapshot_id or actions.attrs.get('unit_mode') != unit_mode:
        raise ValueError('action snapshot/basis binding missing or mismatched')
    if entry['security_id'] != exit['security_id']:
        raise ValueError('different stable security classes')
    if entry['ticker'] != exit['ticker']:
        raise ValueError('cannot join class price histories')
    if entry['date'] >= exit['date']:
        raise ValueError('invalid wealth interval')
    prices = np.array([entry['open'], exit['open']], dtype=float)
    if not (np.isfinite(prices) & (prices > 0)).all():
        raise ValueError('invalid research opening quotes')
    events = actions.loc[actions.ticker.eq(entry['ticker']) & actions.date.gt(entry['date']) & actions.date.le(exit['date'])]
    if not events.empty and ('security_id' not in events or not events.security_id.eq(entry['security_id']).all()):
        raise ValueError('action stable security binding mismatch')
    unsupported = events.loc[~events.action.isin(['split', 'dividend', *METADATA_ACTIONS])]
    if not unsupported.empty:
        return {'status': 'unresolved_action', 'action_types': sorted(unsupported.action.unique()), 'forward_return': None}
    dividends = pd.to_numeric(events.loc[events.action.eq('dividend'), 'value'], errors='coerce')
    if not (np.isfinite(dividends) & dividends.ge(0)).all():
        raise ValueError('invalid same-basis dividend')
    cash = float(dividends.sum())
    return {'status': 'computed_engineering', 'entry_wealth': float(prices[0]), 'exit_wealth': float(prices[1] + cash),
            'cash_per_normalized_share': cash, 'normalized_shares': 1, 'split_quantity_multiplier': 1,
            'split_events_observed': int(events.action.eq('split').sum()), 'forward_return': float((prices[1] + cash) / prices[0] - 1),
            'unit_mode': unit_mode, 'snapshot_id': snapshot_id, 'formal_research': False}
