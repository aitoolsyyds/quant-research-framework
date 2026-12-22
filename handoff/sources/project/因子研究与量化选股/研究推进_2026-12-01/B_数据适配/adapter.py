"""Purpose-specific preparation over existing Sharadar inputs; no factors or labels."""
from pathlib import Path
from decimal import Decimal, InvalidOperation
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / '因子研究与量化选股/研究框架'))
from sharadar_adapter import available_after

VERSION = 'purpose-cleaning-v1'


def native_id(value):
    """Preserve exact vendor integer identity; never coerce through binary float."""
    try:
        n = Decimal(str(value))
        if not n.is_finite() or n <= 0 or n != n.to_integral_value():
            return None
        return 'SHARADAR:' + str(int(n))
    except (InvalidOperation, ValueError):
        return None


def bind(frame, source):
    out = frame.copy()
    ids = out.permaticker.map(native_id)
    if 'security_id' in out and (out.security_id.notna() & out.security_id.ne(ids)).any():
        raise ValueError('security_id disagrees with native permaticker')
    out['security_id'] = ids
    out['source_path'] = str(Path(source).resolve())
    out['adapter_version'] = VERSION
    return out


def positive(frame, column, zero=False):
    x = pd.to_numeric(frame[column], errors='coerce')
    return np.isfinite(x) & (x.ge(0) if zero else x.gt(0))


def reasons(out, checks):
    result = pd.Series('', index=out.index)
    for name, mask in checks:
        result.loc[mask] += name + ';'
    return result.str.rstrip(';')


def clean_prices(frame, sessions, source, signal_at=None):
    out = bind(frame, source)
    out['date'] = pd.to_datetime(out.date)
    out['available_at'] = available_after(out.date, sessions)
    out['available_plus1_at'] = available_after(out.date, sessions, 1)
    out['available_plus2_at'] = available_after(out.date, sessions, 2)
    out['bar_close_at'] = out.date.map(sessions.set_index('session_date').close_at)
    bad_key = out.security_id.isna() | out.duplicated(['security_id', 'date'], keep=False)
    bad_session = ~out.date.isin(sessions.session_date)
    base = bad_key | bad_session
    close_ok = positive(out, 'close')
    tr_ok = positive(out, 'closeadj')
    ohlc_ok = pd.concat([positive(out, c) for c in ['open', 'high', 'low', 'close']], axis=1).all(axis=1)
    ohlc_ok &= out.low.le(out.open) & out.low.le(out.close) & out.high.ge(out.open) & out.high.ge(out.close) & out.low.le(out.high)
    volume_ok = positive(out, 'volume', zero=True)
    out['zero_volume'] = pd.to_numeric(out.volume, errors='coerce').eq(0)
    out['close_ready'] = ~base & close_ok
    out['vendor_adjusted_close_ready'] = ~base & tr_ok
    out['ohlcv_ready'] = ~base & ohlc_ok & volume_ok
    out['liquidity_observation_ready'] = out.ohlcv_ready & ~out.zero_volume
    out['raw_close_ready'] = ~base & positive(out, 'closeunadj')
    out['execution_ready'] = False
    if signal_at is None:
        out['signal_at'] = pd.NaT
        out['available_by_signal'] = False
        out['availability_reason'] = 'SIGNAL_CLOCK_NOT_SUPPLIED'
    else:
        clock = pd.Timestamp(signal_at)
        if clock.tzinfo is None:
            raise ValueError('signal_at requires timezone')
        out['signal_at'] = clock
        out['available_by_signal'] = out.available_at.notna() & out.available_at.le(clock)
        out['availability_reason'] = np.where(out.available_by_signal, '', 'MISSING_OR_FUTURE_AVAILABILITY')
    for field in ['close', 'vendor_adjusted_close', 'ohlcv', 'liquidity_observation', 'raw_close']:
        out[field + '_usable_at_signal'] = out[field + '_ready'] & out.available_by_signal
    out['exclusion_reason'] = reasons(out, [('INVALID_OR_DUPLICATE_NATIVE_KEY', bad_key), ('NON_SESSION', bad_session),
        ('INVALID_CLOSE', ~close_ok), ('INVALID_ADJUSTED_CLOSE', ~tr_ok), ('INVALID_OHLC', ~ohlc_ok), ('INVALID_VOLUME', ~volume_ok)])
    out['use_warning'] = np.where(out.zero_volume, 'ZERO_VOLUME_NOT_FILLABLE', '')
    out['price_unit'] = 'USD/snapshot_split_adjusted_share'
    out['volume_unit'] = 'snapshot_split_adjusted_shares'
    out['raw_close_unit'] = 'USD/event_date_share'
    out['adjustment_policy'] = 'KEEP_SOURCE_VALUES_NO_SECOND_SPLIT_NO_FILL'
    return out.sort_values(['security_id', 'date'], na_position='last').reset_index(drop=True)


def clean_membership(frame, source):
    if '/review_batch_v2/' not in str(source):
        raise ValueError('v2 membership required; old v1 is forbidden')
    out = bind(frame, source)
    if out.duplicated(['security_id', 'score_month']).any():
        raise ValueError('duplicate security-month')
    if not out.last_trade_session_inclusive.all() or out.label_availability_filters_membership.any():
        raise ValueError('membership timing contract mismatch')
    out['paired_subset_eligible'] = out.eligible & out.venue_has_paired_history_events
    out['exclusion_reason'] = np.where(out.eligible, '', out.eligibility_reason)
    out['historical_assumption'] = out.venue_evidence_basis
    out['unit'] = 'security-month'
    return out


def clean_facts(frame, sessions, source, as_of, notices, overlay):
    out = bind(frame, source)
    clock = pd.Timestamp(as_of)
    if clock.tzinfo is None:
        raise ValueError('as_of requires timezone')
    for c in ['date', 'reportperiod']:
        out[c] = pd.to_datetime(out[c])
    ar = out.dimension.isin(['ARQ', 'ARY', 'ART'])
    out['available_at'] = available_after(out.date, sessions)
    out.loc[~ar, 'available_at'] = pd.NaT
    out['available_plus1_at'] = available_after(out.date, sessions, 1).where(ar)
    out['available_plus2_at'] = available_after(out.date, sessions, 2).where(ar)
    affected = out.security_id.eq(overlay['security_id']) & out.reportperiod.eq(pd.Timestamp(overlay['reportperiod'])) & ar
    out['assets_source'] = out.assets
    out['version_rule'] = 'VENDOR_AR_NO_MR_BACKFILL'
    out['version_overlay_source'] = ''
    out.loc[affected, 'version_overlay_source'] = str(SOURCE_OVERLAY)
    hold = pd.Series(False, index=out.index)
    correction_at = available_after(pd.Series([overlay['corrected_10K_acceptance_utc'][:10]]), sessions).iloc[0]
    if clock < pd.Timestamp(overlay['nonreliance_at_utc']):
        out.loc[affected, 'assets'] = overlay['original_assets']
        out.loc[affected, 'version_rule'] = 'EXACT_PRIMARY_ORIGINAL'
    elif pd.isna(correction_at) or clock < correction_at:
        hold = affected
        out.loc[affected, 'version_rule'] = 'KNOWN_NONRELIANCE_HOLD'
    else:
        out.loc[affected, 'assets'] = overlay['corrected_assets']
        out.loc[affected, 'available_at'] = correction_at
        corrected_day = pd.Series([overlay['corrected_10K_acceptance_utc'][:10]])
        for delay in (1, 2):
            out.loc[affected, f'available_plus{delay}_at'] = available_after(corrected_day, sessions, delay).iloc[0]
        out.loc[affected, 'version_rule'] = 'EXACT_PRIMARY_CORRECTION_AFTER_DELAY'
    n = notices.copy()
    n['available_at'] = available_after(n.filing_date, sessions)
    active = n.loc[n.available_at.le(clock)].groupby('permaticker').filing_date.max()
    notice_date = out.permaticker.map(active)
    out['financial_notice_scope_warning'] = notice_date.notna() & out.date.lt(pd.to_datetime(notice_date))
    bad_key = out.security_id.isna() | out.duplicated(['security_id', 'dimension', 'date', 'reportperiod'], keep=False)
    future = out.available_at.isna() | out.available_at.gt(clock)
    bad_assets = ~positive(out, 'assets', zero=True)
    missing_currency = out.currency_metadata_at_snapshot.isna() | out.currency_metadata_at_snapshot.eq('')
    out['exclusion_reason'] = reasons(out, [('INVALID_OR_DUPLICATE_KEY', bad_key), ('MR_NOT_PIT', ~ar),
        ('NOT_YET_AVAILABLE', future & ar), ('INVALID_ASSETS', bad_assets), ('MISSING_CURRENCY', missing_currency), ('KNOWN_NONRELIANCE_HOLD', hold)])
    out['assets_ready'] = out.exclusion_reason.eq('')
    out['assets_denominator_ready'] = out.assets_ready & positive(out, 'assets')
    out['assets_unit'] = 'reporting_currency_units_not_millions'
    out['historical_currency_warning'] = 'snapshot currency; pair currency/lineage must be checked before computation'
    out['as_of'] = clock
    return out


SOURCE_OVERLAY = ROOT / '因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/KHC_Assets_original_correction_overlay.json'


def window_constraints(security_id, start, end, exceptions):
    """Only dependent windows are held; no missing right is assigned a zero value."""
    a, b = pd.Timestamp(start).date(), pd.Timestamp(end).date()
    if a >= b:
        raise ValueError('invalid window')
    return [x['exception'] for x in exceptions if x['security_id'] == security_id
        and a <= pd.Timestamp(x['event_date']).date() <= b]


def clean_actions(frame, source):
    if not str(source).endswith('rights_support_v1/actions_native_inputs_units_v2.parquet'):
        raise ValueError('corrected action units v2 required')
    out = bind(frame, source)
    out['unit'] = out.official_unittype
    out['date'] = pd.to_datetime(out.date)
    out['contra_security_id'] = out.contra_permaticker.map(native_id)
    if out.missing_contra_is_zero_receipt.any():
        raise ValueError('missing rights must not become zero')
    out['automatic_cash_component'] = (out.allowed_route.eq('TYPED_CASH_DIVIDEND_NOT_SECOND_SPLIT_ADJUSTMENT')
        & out.security_id.notna() & positive(out, 'value_numeric', zero=True))
    # This adapter supplies typed events only; terminal values require horizon and route policy.
    out['label_ready'] = False
    out['exclusion_reason'] = np.where(out.security_id.isna(), 'UNMAPPED_NATIVE_ID', '')
    out['quantity_policy'] = 'NO_SECOND_SPLIT_MULTIPLICATION'
    out['event_role'] = out.action.map({'acquisitionof':'BUYER_RELATIONSHIP_METADATA',
        'acquisitionby':'TARGET_EXIT_RELATIONSHIP_METADATA'}).fillna('USE_TYPED_ACTION_CONTRACT')
    out['event_route_hint'] = out.allowed_route
    out.loc[out.action.eq('acquisitionof'), 'event_route_hint'] = 'THIS_BUYER_ROW_NO_PER_SHARE_TRANSFORMATION_OR_DISTRIBUTION'
    out.loc[out.action.eq('acquisitionby'), 'event_route_hint'] = 'TARGET_EXIT_REQUIRES_SEPARATE_TERMINAL_RIGHTS'
    return out
