"""Fixed-snapshot daily OHLCV aggregation; no indicators, returns or labels."""
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from adapter import native_id
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / '因子研究与量化选股/研究框架'))
from sharadar_adapter import available_after

VERSION = 'frequency-v1'
FREQS = {'daily':'D','weekly':'W-FRI','monthly':'M'}
FIELDS = ['open','high','low','close','volume']


def iter_stock_batches(path, master_path, security_ids, start, end, *, row_groups=None,
                       max_scan_groups=4, batch_size=32768):
    """Explicit bounded physical scan. Each yielded subset is incomplete until assembled."""
    master = pd.read_csv(master_path, dtype={'permaticker':str})
    master['security_id'] = master.permaticker.map(native_id)
    wanted = master.loc[master.security_id.isin(security_ids), ['security_id','ticker','permaticker']]
    if set(wanted.security_id) != set(security_ids) or wanted.ticker.duplicated().any() or wanted.security_id.duplicated().any():
        raise ValueError('requested native IDs not uniquely mapped by existing master')
    f = pq.ParquetFile(path)
    groups = list(range(f.num_row_groups)) if row_groups is None else list(row_groups)
    if len(groups) > max_scan_groups:
        raise ValueError('scan budget exceeded; explicitly plan row groups and budget')
    if len(set(groups)) != len(groups) or any(i < 0 or i >= f.num_row_groups for i in groups):
        raise ValueError('invalid or duplicate row group request')
    a, b = pd.Timestamp(start).strftime('%Y-%m-%d'), pd.Timestamp(end).strftime('%Y-%m-%d')
    if a > b:
        raise ValueError('invalid date range')
    mapping = wanted.set_index('ticker')
    columns = ['ticker','date',*FIELDS]
    for group in groups:
        for batch in f.iter_batches(row_groups=[group], columns=columns, batch_size=batch_size):
            mask = pc.and_(pc.is_in(batch.column('ticker'), value_set=__import__('pyarrow').array(wanted.ticker.tolist())),
                pc.and_(pc.greater_equal(batch.column('date'),a), pc.less_equal(batch.column('date'),b)))
            d = batch.filter(mask).to_pandas()
            if not d.empty:
                d['date'] = pd.to_datetime(d.date)
                for col in FIELDS:
                    d[col] = pd.to_numeric(d[col], errors='coerce')
                d['security_id'] = d.ticker.map(mapping.security_id)
                d['permaticker'] = d.ticker.map(mapping.permaticker).astype('int64')
            d.attrs.update(daily_source_complete=False, input_kind='daily', source_path=str(Path(path).resolve()))
            yield d, {'row_group':group,'scanned_batch_rows':batch.num_rows,'matched_rows':len(d),
                'source_row_groups':f.num_row_groups,'complete_scan':False,'input_kind':'daily',
                'note':'physical scan;wide min/max statistics do not establish selective IO'}


def read_stock_subset(path, master_path, security_ids, start, end, **scan_options):
    """Collect only selected securities; no full-market materialization. Reject budget overruns."""
    f = pq.ParquetFile(path)
    groups = scan_options.get('row_groups')
    groups = list(range(f.num_row_groups)) if groups is None else list(groups)
    scan_options['row_groups'] = groups
    frames, receipts = [], []
    for frame, receipt in iter_stock_batches(path,master_path,security_ids,start,end,**scan_options):
        receipts.append(receipt)
        if not frame.empty:
            frames.append(frame)
    result = pd.concat(frames,ignore_index=True) if frames else pd.DataFrame(columns=['ticker','date',*FIELDS,'security_id','permaticker'])
    complete = set(groups) == set(range(f.num_row_groups))
    result.attrs.update(daily_source_complete=complete,input_kind='daily',source_path=str(Path(path).resolve()))
    return result, {'complete_source_scan':complete,'scanned_groups':groups,'source_groups':f.num_row_groups,
        'physical_rows_read':sum(x['scanned_batch_rows'] for x in receipts),'matched_rows':len(result),
        'date_start':str(start),'date_end':str(end),'batch_receipts':receipts,
        'aggregation_permitted':complete,'warning':'partial source scans cannot certify session completeness'}


def aggregate_bars(frame, sessions, frequency, *, snapshot_id, data_through_session,
                   signal_at=None, partial='keep'):
    """Weekly ends Friday; holidays use actual sessions; complete bars only are usable."""
    if frequency not in FREQS or partial not in ['keep','drop'] or not snapshot_id:
        raise ValueError('invalid frequency/partial/snapshot contract')
    if frame.attrs.get('input_kind') != 'daily' or frame.attrs.get('daily_source_complete') is not True:
        raise ValueError('complete daily source declaration required;boundary/partial scans forbidden')
    if 'boundar' in str(frame.attrs.get('source_path','')).lower():
        raise ValueError('month-boundary quotes cannot supply daily aggregation')
    if 'snapshot_id' in frame and not frame.snapshot_id.eq(snapshot_id).all():
        raise ValueError('mixed snapshot input')
    clock = None if signal_at is None else pd.Timestamp(signal_at)
    if clock is not None and clock.tzinfo is None:
        raise ValueError('signal_at must have timezone')
    through = pd.Timestamp(data_through_session).normalize()
    if through.tzinfo is not None:
        raise ValueError('data_through_session is exchange-local session date,not instant')
    cal = sessions[['session_date','close_at']].copy().sort_values('session_date')
    cal['session_date'] = pd.to_datetime(cal.session_date)
    cal['close_at'] = pd.to_datetime(cal.close_at,utc=True)
    if cal.session_date.duplicated().any() or not cal.close_at.is_monotonic_increasing:
        raise ValueError('calendar keys must be unique and chronological')
    # A whole calendar month beyond the requested cutoff avoids false completion at calendar tail.
    if cal.session_date.max() < through + pd.offsets.MonthEnd(1):
        raise ValueError('calendar must extend beyond requested period;tail cannot certify closure')
    p = frame.copy()
    p['date'] = pd.to_datetime(p.date)
    p['security_id'] = p.permaticker.map(native_id)
    if p.security_id.isna().any():
        raise ValueError('unknown native class ID')
    if 'security_id' in frame and not p.security_id.eq(frame.security_id).all():
        raise ValueError('native ID mismatch')
    if p.duplicated(['security_id','date']).any():
        raise ValueError('duplicate native security-date;no silent deduplication')
    if not p.date.isin(cal.session_date).all():
        raise ValueError('non-session input rows require explicit source review')
    p = p.loc[p.date.le(through)].copy()
    for field in FIELDS:
        p[field] = pd.to_numeric(p[field], errors='coerce')
    p['available_at'] = available_after(p.date,cal)
    finite = np.isfinite(p[FIELDS]).all(axis=1)
    p['field_valid'] = finite & p[['open','high','low','close']].gt(0).all(axis=1) & p.volume.ge(0)
    p['field_valid'] &= p.low.le(p.open) & p.low.le(p.close) & p.high.ge(p.open) & p.high.ge(p.close) & p.high.ge(p.low)
    p['zero_volume'] = p.volume.eq(0)
    code = FREQS[frequency]
    cal['period'] = cal.session_date.dt.to_period(code)
    p['period'] = p.date.dt.to_period(code)
    expected = cal.groupby('period').agg(period_start=('session_date','min'),period_end=('session_date','max'),
        expected_session_count=('session_date','size'),period_close_at=('close_at','max'))
    expected_dates = {key:set(group.session_date) for key,group in cal.groupby('period')}
    result = []
    for sid, security in p.groupby('security_id',sort=True):
        security = security.sort_values('date')
        if security.permaticker.nunique() != 1 or security.ticker.nunique() != 1:
            raise ValueError('ambiguous ticker alias in source;explicit alias reconciliation required')
        bounds = (security.period.min(),security.period.max())
        ex = expected.loc[(expected.index >= bounds[0]) & (expected.index <= bounds[1])].copy()
        grouped = security.groupby('period',sort=True)
        got = grouped.agg(open=('open',lambda x:x.iloc[0]),high=('high','max'),low=('low','min'),
            close=('close',lambda x:x.iloc[-1]),volume=('volume',lambda x:x.sum(min_count=len(x))),
            observed_session_count=('date','size'),first_observed_session=('date','min'),last_observed_session=('date','max'),
            invalid_session_count=('field_valid',lambda x:(~x).sum()),zero_volume_sessions=('zero_volume','sum'),
            observed_available_at=('available_at','max'))
        bar = ex.join(got)
        for field in ['observed_session_count','invalid_session_count','zero_volume_sessions']:
            bar[field] = bar[field].fillna(0).astype('int64')
        bar['missing_session_count'] = bar.expected_session_count - bar.observed_session_count
        # Dates are diagnosis, never synthetic price/volume rows.
        by_period = {key:set(group.date) for key,group in grouped}
        bar['missing_sessions'] = ['|'.join(x.strftime('%Y-%m-%d') for x in sorted(expected_dates[key] - by_period.get(key,set()))) for key in bar.index]
        bar['missing_elapsed_session_count'] = [sum(x <= through for x in expected_dates[key] - by_period.get(key,set())) for key in bar.index]
        bar['pending_session_count'] = [sum(x > through for x in expected_dates[key]) for key in bar.index]
        bar['calendar_closed'] = bar.period_end.le(through)
        bar['coverage_complete'] = bar.missing_session_count.eq(0)
        bar['field_quality_ready'] = bar.invalid_session_count.eq(0) & bar.observed_session_count.gt(0)
        bar['complete'] = bar.calendar_closed & bar.coverage_complete & bar.field_quality_ready
        bar['available_at'] = bar.observed_available_at.where(bar.complete)
        bar['signal_usable'] = False if clock is None else bar.complete & bar.available_at.notna() & bar.available_at.le(clock)
        bar['status'] = np.select([~bar.calendar_closed,bar.missing_session_count.gt(0),~bar.field_quality_ready],
            ['PARTIAL_PERIOD','MISSING_SESSIONS','INVALID_FIELDS'],default='COMPLETE')
        bar['security_id'], bar['permaticker'], bar['ticker'] = sid, int(security.permaticker.iloc[0]),security.ticker.iloc[0]
        bar['snapshot_id'], bar['frequency'], bar['source_path'] = snapshot_id,frequency,frame.attrs.get('source_path','')
        bar['unit_mode'] = 'fixed_snapshot_split_adjusted_OHLC_and_volume'
        bar['data_through_session'], bar['signal_at'] = through,clock
        bar['execution_ready'] = False
        bar = bar.reset_index().rename(columns={'period':'period_id'})
        bar['period_id'] = bar.period_id.astype(str)
        if partial == 'drop':
            bar = bar.loc[bar.complete]
        result.append(bar)
    return pd.concat(result,ignore_index=True) if result else pd.DataFrame()
