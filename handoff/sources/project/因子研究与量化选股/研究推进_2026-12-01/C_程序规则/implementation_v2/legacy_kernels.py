"""Pinned unchanged pure legacy definitions. No source readers or old entrypoints."""
import numpy as np
import pandas as pd

KEYS = ['permno', 'yyyymm']

SOURCE_FILES = {
    'raw': '公开数据/Firm Level Characteristics/Predictors.parquet',
    'signed': '公开数据/Firm Level Characteristics/signed_predictors_dl_wide.parquet',
}

class ContractError(ValueError):
    pass

def validate_months(months):
    if not months or len(set(months)) != len(months):
        raise ContractError('months must be nonempty and unique')
    for m in months:
        if type(m) is not int or not (190001 <= m <= 210012) or not 1 <= m % 100 <= 12:
            raise ContractError(f'invalid yyyymm: {m}')

def score_factor(frame: pd.DataFrame, definition: dict, months: list[int]):
    validate_months(months)
    field = definition['source_field']
    if set(frame.columns) != set(KEYS + [field]):
        raise ContractError('input must contain only keys and the declared factor')
    if frame[KEYS].isna().any().any():
        raise ContractError('null source key')
    for key in KEYS:
        values = pd.to_numeric(frame[key], errors='raise')
        if not np.isfinite(values).all() or not values.eq(np.floor(values)).all():
            raise ContractError('nonintegral or infinite source key')
    if frame['permno'].le(0).any() or not frame['yyyymm'].isin(months).all():
        raise ContractError('invalid security id or unexpected month')
    if frame.duplicated(KEYS).any():
        raise ContractError('duplicate permno-month')
    representation = definition['source_representation']
    if representation not in SOURCE_FILES or definition['source_sign_applied'] is not (representation == 'signed'):
        raise ContractError('ambiguous source direction')
    if definition['direction'] not in (-1, 1):
        raise ContractError('invalid direction')
    values = pd.to_numeric(frame[field], errors='raise').astype(float)
    rows = frame[KEYS].copy()
    rows['permno'] = rows['permno'].astype('int64')
    rows['yyyymm'] = rows['yyyymm'].astype('int64')
    rows['security_id'] = 'CRSP:PERMNO:' + rows['permno'].astype(str)
    rows['source_value'] = values
    rows['raw_value'] = values if representation == 'raw' else values * definition['direction']
    rows['oriented_value'] = values * definition['direction'] if representation == 'raw' else values
    rows['exclusion_reason'] = np.select([values.isna(), ~np.isfinite(values)],
                                         ['missing_factor', 'nonfinite_factor'], default='')
    rows['quality_valid'] = rows['exclusion_reason'].eq('')
    rows['score'] = rows['oriented_value'].where(rows['quality_valid']).groupby(rows['yyyymm']).rank(
        method='average', pct=True)
    # Quality validity is not historical eligibility or point-in-time availability.
    rows['eligibility_status'] = 'unverified'
    rows['availability_status'] = 'unverified'
    rows['history_status'] = 'unverified'
    return rows.sort_values(['yyyymm', 'permno']).reset_index(drop=True)

SIMPLE_METADATA={'namechangefrom','namechangeto','tickerchangefrom','tickerchangeto','sicchangefrom','sicchangeto',
                 'exchangefrom','exchangeto','listed','initiated','relation','split','adrratiosplit','delisted'}

POLICY='sharadar_simple_same_snapshot_dividend_v1_candidate'

def wealth_candidates(plans,quotes,actions,exceptions,source_ref):
    keys=['period_id','security_id','horizon_id']
    out=plans.copy();out['permaticker']=out.security_id.str.split(':').str[-1].astype('int64')
    for c in ['expected_entry_at','expected_exit_at']:
        out[c]=pd.to_datetime(out[c],utc=True)
    out['entry_date']=out.expected_entry_at.dt.strftime('%Y-%m-%d');out['exit_date']=out.expected_exit_at.dt.strftime('%Y-%m-%d')
    q=quotes[['permaticker','date','open','zero_volume']].copy();q['date']=pd.to_datetime(q.date).dt.strftime('%Y-%m-%d')
    if q.duplicated(['permaticker','date']).any():raise ValueError('duplicate exact quote key')
    out=out.merge(q.rename(columns={'date':'entry_date','open':'entry_price','zero_volume':'entry_zero_volume'}),on=['permaticker','entry_date'],how='left',validate='many_to_one')
    out=out.merge(q.rename(columns={'date':'exit_date','open':'exit_price','zero_volume':'exit_zero_volume'}),on=['permaticker','exit_date'],how='left',validate='many_to_one')
    out['cash_per_normalized_share']=0.0;out['unknown_economic_event']=False;out['rights_exception']=False
    out['dividend_value_invalid']=False
    by_id={int(k):v for k,v in actions.loc[actions.permaticker.notna()].groupby('permaticker')}
    for identity,positions in out.groupby('permaticker').groups.items():
        events=by_id.get(int(identity))
        if events is None:continue
        block=out.loc[positions];entry=block.entry_date.to_numpy(dtype='datetime64[D]');exit=block.exit_date.to_numpy(dtype='datetime64[D]')
        dividends=events.loc[events.action.eq('dividend')].sort_values('date')
        dates=dividends.date.to_numpy(dtype='datetime64[D]');values=pd.to_numeric(dividends.value_numeric,errors='coerce').to_numpy(dtype=float)
        finite=np.isfinite(values)&(values>=0);cumulative=np.r_[0.,np.cumsum(np.where(finite,values,0))]
        start=np.searchsorted(dates,entry,side='right');end=np.searchsorted(dates,exit,side='right')
        out.loc[positions,'cash_per_normalized_share']=cumulative[end]-cumulative[start]
        invalid=np.r_[0,np.cumsum(~finite)]
        out.loc[positions,'dividend_value_invalid']=(invalid[end]-invalid[start])>0
        unknown=events.loc[~events.action.isin(SIMPLE_METADATA|{'dividend'})]
        event_dates=np.sort(unknown.date.to_numpy(dtype='datetime64[D]'))
        out.loc[positions,'unknown_economic_event']=np.searchsorted(event_dates,exit,side='right')>np.searchsorted(event_dates,entry,side='left')
    for exception in exceptions:
        cross=out.security_id.eq(exception['security_id'])&out.entry_date.lt(exception['event_date'])&out.exit_date.ge(exception['event_date'])
        out.loc[cross,'rights_exception']=True
    out['valuation_status']='accepted_economic_wealth' # Candidate acceptance only within the engineering policy below.
    out['missing_reason']=''
    unsupported=out.unknown_economic_event|out.rights_exception|out.dividend_value_invalid
    out.loc[unsupported,'valuation_status']='action_unresolved';out.loc[unsupported,'missing_reason']='unsupported_economic_rights_or_invalid_dividend'
    a=pd.to_numeric(out.entry_price,errors='coerce');b=pd.to_numeric(out.exit_price,errors='coerce')
    missing_entry=~np.isfinite(a)|(a<=0);missing_exit=~np.isfinite(b)|(b<=0)
    out.loc[missing_entry|missing_exit,'valuation_status']='missing_quote'
    out.loc[missing_entry,'missing_reason']='missing_exact_entry_quote'
    out.loc[~missing_entry&missing_exit,'missing_reason']='missing_exact_exit_quote_no_horizon_shortening'
    out['entry_at']=out.expected_entry_at;out['exit_at']=out.expected_exit_at
    out['entry_wealth']=a;out['exit_wealth']=b+out.cash_per_normalized_share
    rejected=out.valuation_status.ne('accepted_economic_wealth')
    out.loc[rejected,['entry_wealth','exit_wealth']]=np.nan
    out['currency']='USD';out['valuation_policy_id']=POLICY;out['source_evidence_ref']=source_ref
    out['normalized_shares']=1;out['split_quantity_multiplier']=1
    columns=keys+['entry_at','exit_at','entry_wealth','exit_wealth','currency','valuation_status','valuation_policy_id','source_evidence_ref']
    return out[columns],out

def apply_verified_cash_rights(values,status,actions,rights):
    """Uninvested nominal cash entitlement at actual completion, fixed horizon unchanged.
    Same-day entry at an event remains unresolved; target share not held before completion.
    """
    for right in rights:
        if right['right_components']['type']!='cash_right':continue
        sid=right['security_id'];event=right['economic_event_date']
        rows=status.loc[status.security_id.eq(sid)&status.entry_date.lt(event)&status.exit_date.ge(event)]
        events=actions.loc[actions.permaticker.eq(int(sid.split(':')[-1]))]
        cash=float(right['cash_USD_per_snapshot_target_unit'])
        if not np.isfinite(cash) or cash<0:raise ValueError('invalid verified economic cash right')
        for idx,row in rows.iterrows():
            window=events.loc[events.date.ge(row.entry_date)&events.date.le(row.exit_date)]
            other=window.loc[~window.action.isin(SIMPLE_METADATA|{'dividend','acquisitionby','acquisitioncash','acquisitioncashusd'})]
            after_dividend=window.action.eq('dividend')&window.date.gt(event)
            if not other.empty or after_dividend.any() or not np.isfinite(row.entry_price) or row.entry_price<=0:continue
            status.loc[idx,'valuation_status']='accepted_economic_wealth'
            status.loc[idx,'missing_reason']=''
            status.loc[idx,'exit_wealth']=cash+row.cash_per_normalized_share
            status.loc[idx,'entry_wealth']=row.entry_price
            status.loc[idx,'route']='verified_cash_right_held_to_fixed_horizon'
    columns=values.columns
    return status[columns],status
