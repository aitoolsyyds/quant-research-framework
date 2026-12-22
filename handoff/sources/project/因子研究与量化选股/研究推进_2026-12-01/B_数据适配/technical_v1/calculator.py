"""Pinned TA-Lib Wilder RSI, with explicit calendar-gap resets and no score/labels."""
import sys
from pathlib import Path
import numpy as np
import pandas as pd
sys.dont_write_bytecode=True
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from adapter import native_id

SOURCE_COMMIT='092329eef3c36a7d7894cede70d8c685e0673516'
VERSION='rsi14-pinned-wilder-reset-v1'
CODES={'daily':'D','weekly':'W-FRI','monthly':'M'}


def wilder_rsi(values,period=14):
    """One contiguous finite segment; first output at zero-based period (15th bar)."""
    if period != 14:
        raise ValueError('this version freezes period=14,unstable=0,Auto OFF')
    x=np.asarray(values,dtype=np.float64)
    if x.ndim != 1 or not np.isfinite(x).all():
        raise ValueError('pure kernel requires one finite contiguous input segment')
    result=np.full(len(x),np.nan)
    if len(x)<=period:return result
    gain=loss=0.0
    for i in range(1,period+1):
        delta=float(x[i]-x[i-1]);up=delta if delta>0.0 else 0.0
        gain+=up;loss+=up-delta
    inv=1.0/period
    gain*=inv;loss*=inv
    total=gain+loss
    result[period]=100.0*(gain/total) if total>0.0 else 50.0
    for i in range(period+1,len(x)):
        delta=float(x[i]-x[i-1]);up=delta if delta>0.0 else 0.0
        loss*=period-1;gain*=period-1
        gain+=up;loss+=up-delta
        loss*=inv;gain*=inv
        total=gain+loss
        result[i]=100.0*(gain/total) if total>0.0 else 50.0
    return result


def calculate_rsi(bars,sessions,frequency,*,scoring_at=None):
    """Reindex expected periods,reset on every missing/incomplete/bad bar,keep all rows."""
    if frequency not in CODES:raise ValueError('unsupported frequency')
    required={'permaticker','security_id','ticker','frequency','snapshot_id','period_id','period_end',
        'period_close_at','available_at','close','complete','status','source_path','unit_mode'}
    if not required.issubset(bars):raise ValueError('frequency contract fields missing')
    if bars.empty:return pd.DataFrame()
    if not bars.frequency.eq(frequency).all() or bars.snapshot_id.nunique(dropna=False)!=1 or bars.snapshot_id.isna().any():
        raise ValueError('one frequency and one identified snapshot required')
    if not bars.unit_mode.eq('fixed_snapshot_split_adjusted_OHLC_and_volume').all():
        raise ValueError('unsupported price-unit mode')
    if not bars.permaticker.map(native_id).eq(bars.security_id).all():raise ValueError('native identity mismatch')
    if bars.duplicated(['security_id','period_id']).any():raise ValueError('duplicate input bar')
    score=None if scoring_at is None else pd.Timestamp(scoring_at)
    if score is not None and score.tzinfo is None:raise ValueError('scoring_at requires timezone')
    cal=sessions[['session_date','close_at']].copy().sort_values('session_date')
    cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
    if cal.session_date.duplicated().any() or not cal.close_at.is_monotonic_increasing:raise ValueError('invalid calendar')
    cal['period_id']=cal.session_date.dt.to_period(CODES[frequency]).astype(str)
    expected=cal.groupby('period_id',sort=True).agg(expected_end=('session_date','max'),expected_observed_at=('close_at','max'))
    results=[]
    for sid,source in bars.groupby('security_id',sort=True):
        source=source.copy();source.period_end=pd.to_datetime(source.period_end)
        if source.ticker.nunique()!=1 or source.source_path.nunique()!=1:raise ValueError('ambiguous source alias/path')
        if not source.period_id.isin(expected.index).all():raise ValueError('input period absent from calendar')
        a,b=source.period_id.min(),source.period_id.max()
        frame=expected.loc[(expected.index>=a)&(expected.index<=b)].join(source.set_index('period_id'))
        present=frame.security_id.notna()
        if not pd.to_datetime(frame.loc[present,'period_end']).eq(frame.loc[present,'expected_end']).all():
            raise ValueError('period end/calendar mismatch')
        for col in ['security_id','permaticker','ticker','snapshot_id','source_path']:
            frame[col]=source[col].iloc[0]
        frame['input_present']=present
        frame['observation_at']=frame.expected_observed_at
        frame['bar_available_at']=pd.to_datetime(frame.available_at,utc=True)
        frame['input_close']=pd.to_numeric(frame.close,errors='coerce')
        valid=present & frame.complete.eq(True) & np.isfinite(frame.input_close) & frame.input_close.gt(0) & frame.bar_available_at.notna()
        valid &= frame.bar_available_at.gt(frame.observation_at)
        frame['raw_rsi']=np.nan
        frame['indicator_available_at']=pd.Series(pd.NaT,index=frame.index,dtype='datetime64[ns, UTC]')
        frame['missing_reason']=np.where(~present,'MISSING_BAR',np.where(~frame.complete.eq(True),'BAR_'+frame.status.fillna('INVALID').astype(str),'INVALID_CLOSE_OR_AVAILABILITY'))
        frame['continuous_valid_bars']=0
        frame['segment_id']=pd.Series(pd.NA,index=frame.index,dtype='Int64')
        frame['segment_reset_reason']=''
        # A missing calendar row remains in frame and separates adjacent valid runs.
        segments=(~valid).cumsum()
        for _,run in frame.loc[valid].groupby(segments[valid],sort=False):
            indices=run.index
            pos=frame.index.get_loc(indices[0])
            cause='SOURCE_START' if pos==0 else str(frame.missing_reason.iloc[pos-1])
            values=wilder_rsi(run.input_close.to_numpy())
            frame.loc[indices,'raw_rsi']=values
            frame.loc[indices,'continuous_valid_bars']=np.arange(1,len(run)+1)
            frame.loc[indices,'segment_id']=int(segments.loc[indices[0]])
            frame.loc[indices,'segment_reset_reason']=cause
            availability=run.bar_available_at.cummax()
            frame.loc[indices,'indicator_available_at']=availability.where(np.isfinite(values))
            frame.loc[indices,'missing_reason']=np.where(np.isfinite(values),'','WARMUP_INITIAL' if cause=='SOURCE_START' else 'WARMUP_AFTER_GAP')
        frame['scoring_at']=pd.NaT if score is None else score
        frame['usable_at_scoring']=False if score is None else frame.raw_rsi.notna() & frame.indicator_available_at.notna() & frame.indicator_available_at.le(score)
        frame['source_id']='TALIB::RSI';frame['implementation_version']=VERSION;frame['source_commit']=SOURCE_COMMIT
        frame['input_frequency']=frequency;frame['window_units']=frequency+'_bars';frame['timeperiod']=14
        frame['input_price_field']='close_split_adjusted';frame['input_period_id']=frame.index
        frame['input_period_end']=frame.expected_end
        columns=['source_id','implementation_version','source_commit','security_id','permaticker','ticker','snapshot_id','source_path',
            'input_frequency','window_units','timeperiod','input_price_field','input_period_id','input_period_end','input_present','input_close',
            'observation_at','bar_available_at','indicator_available_at','scoring_at','usable_at_scoring','raw_rsi',
            'continuous_valid_bars','segment_id','segment_reset_reason','missing_reason']
        results.append(frame[columns].reset_index(drop=True))
    return pd.concat(results,ignore_index=True)
