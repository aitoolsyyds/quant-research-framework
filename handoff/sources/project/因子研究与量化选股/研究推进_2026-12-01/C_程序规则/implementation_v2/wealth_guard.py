"""Audited v1 wealth guard; no dataset-size cap, called on v2 work units."""
from pathlib import Path
import hashlib,json
import pandas as pd
import numpy as np
from legacy_kernels import wealth_candidates,apply_verified_cash_rights,score_factor
HERE=Path(__file__).resolve().parent

OLD=HERE.parents[2]/'研究框架'

MAX_BYTES=2_000_000

UNIT='single_snapshot_split_adjusted_share_units'

FEATURE_COLUMNS=['period_id','security_id','factor_id','raw_value','direction','source_representation','latest_input_available_at','signal_available_at']

PLAN_COLUMNS=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at']

QUOTE_COLUMNS=['permaticker','date','open','zero_volume']

ACTION_COLUMNS=['permaticker','date','action','value_numeric']

TYPED_COLUMNS=['source_unit_mode','economic_role','allowed_route','official_unittype']

MARKETCAP='USD_MILLIONS_MARKET_CAP_NOT_CASH_CONSIDERATION'

def unit_contract(snapshot_id):
    """Explicit normalized-unit contract; caller must bind it to an applicable input receipt."""
    return {'snapshot_id':snapshot_id,'quotes_unit_mode':UNIT,'actions_unit_mode':UNIT,'cash_rights_unit_mode':UNIT}

def clock(series):
    if series.isna().any() or any(pd.Timestamp(x).tzinfo is None for x in series):
        raise ValueError('timestamps must be present and timezone-aware')
    return pd.to_datetime(series,utc=True)

def score_features(frame):
    if set(frame)!=set(FEATURE_COLUMNS) or frame.empty:
        raise ValueError('bounded feature whitelist required; future labels forbidden')
    if frame[['period_id','security_id','factor_id']].isna().any().any() or frame.duplicated(['period_id','security_id','factor_id']).any():
        raise ValueError('missing/duplicate feature key')
    if not frame.security_id.str.fullmatch(r'SHARADAR:[1-9][0-9]*').all():
        raise ValueError('explicit native SHARADAR class ID required')
    validate_month_keys(frame.period_id)
    available=clock(frame.latest_input_available_at);signal=clock(frame.signal_available_at)
    if not available.le(signal).all():raise ValueError('future feature unavailable at scoring time')
    if frame.groupby('period_id').signal_available_at.nunique().gt(1).any():
        raise ValueError('common scoring clock required per period')
    results=[]
    for (factor,direction,representation),block in frame.groupby(['factor_id','direction','source_representation'],dropna=False):
        if frame.loc[frame.factor_id.eq(factor),['direction','source_representation']].drop_duplicates().shape[0]!=1:
            raise ValueError('factor has inconsistent orientation')
        monthly=block[['security_id','period_id','raw_value']].copy()
        monthly['permno']=monthly.security_id.str.split(':').str[-1].astype('int64')
        monthly['yyyymm']=pd.to_numeric(monthly.period_id,errors='raise')
        if not monthly.yyyymm.eq(monthly.yyyymm.astype('int64')).all():raise ValueError('invalid month')
        monthly['yyyymm']=monthly.yyyymm.astype('int64')
        definition={'source_field':'raw_value','source_representation':representation,'source_sign_applied':representation=='signed','direction':direction}
        scored=score_factor(monthly[['permno','yyyymm','raw_value']],definition,sorted(monthly.yyyymm.unique().tolist()))
        scored['security_id']='SHARADAR:'+scored.permno.astype(str)
        scored['period_id']=scored.yyyymm.astype(str);scored['factor_id']=factor
        timing=block.assign(period_id=block.period_id.astype(str))[['period_id','security_id','signal_available_at']]
        results.append(scored[['period_id','security_id','factor_id','score']].merge(timing,on=['period_id','security_id'],validate='one_to_one'))
    result=pd.concat(results,ignore_index=True)
    key=['period_id','security_id','factor_id']
    if len(result)!=len(frame) or set(map(tuple,result[key].itertuples(index=False,name=None)))!=set(map(tuple,frame[key].itertuples(index=False,name=None))):
        raise ValueError('score output keys/rows not preserved')
    return result

def typed_relationships(actions,policy):
    """Bound B evidence supports exact buyer/target metadata types, never a prefix match."""
    empty=pd.Series(False,index=actions.index)
    if policy is None:return empty,empty
    if set(policy)!={'evidence','acceptance'}:raise ValueError('bound B role evidence and controller acceptance required')
    expected=HERE.parent.parent/'B_数据适配/acquisitionof_role_evidence.json'
    accepted=HERE.parents[2]/'中控/新中控接手_2026-12-01/B_数据适配中控验收.json'
    if Path(policy['evidence']['path']).resolve()!=expected.resolve() or Path(policy['acceptance']['path']).resolve()!=accepted.resolve():
        raise ValueError('unexpected role evidence owner/path')
    evidence=read_reference(policy['evidence']);receipt=read_reference(policy['acceptance'])
    if evidence.get('status')!='PASS_SAME_SOURCE_ROLE_AND_UNIT' or receipt.get('decision')!='PASS_PURPOSE_SPECIFIC_INPUT_COMPUTATION_REVIEW' or Path(receipt['role_evidence']).resolve()!=expected.resolve():
        raise ValueError('B role evidence not accepted')
    if not all(receipt.get('checks',{}).get(k) is True for k in ['role_buyer_definition','role_target_definition','role_pair_reciprocal']):
        raise ValueError('buyer/target role checks missing')
    if not set(TYPED_COLUMNS)<=set(actions):return empty,empty
    typed=(actions.economic_role.eq('RELATIONSHIP_OR_FINAL_MARKETCAP_NOT_PAYOUT') & actions.source_unit_mode.eq(MARKETCAP)
           & actions.allowed_route.eq('METADATA_ONLY_NEVER_SHAREHOLDER_DISTRIBUTION') & actions.official_unittype.eq('USD millions'))
    return typed & actions.action.eq('acquisitionof'),typed & actions.action.eq('acquisitionby')

def safe_wealth(plans,quotes,actions,rights,exceptions,units,*,buyer_role_policy=None):
    """Local candidate wealth only. Isolation is sticky across legacy cash-right restoration."""
    if set(plans)!=set(PLAN_COLUMNS) or set(quotes)!=set(QUOTE_COLUMNS) or set(actions)-set(ACTION_COLUMNS+TYPED_COLUMNS) or not set(ACTION_COLUMNS)<=set(actions):
        raise ValueError('strict separate plan/quote/action schemas required')
    if not len(plans):
        raise ValueError('nonempty wealth work unit required')
    if plans.duplicated(['period_id','security_id','horizon_id']).any():raise ValueError('duplicate plan')
    if not plans.security_id.str.fullmatch(r'SHARADAR:[1-9][0-9]*').all():raise ValueError('native class ID required')
    for dates in [quotes.date,actions.date]:
        parsed=pd.to_datetime(dates,format='%Y-%m-%d',errors='raise')
        if not parsed.dt.strftime('%Y-%m-%d').eq(dates).all():raise ValueError('canonical event and quote dates required')
    rights_keys=[(r['security_id'],r['economic_event_date']) for r in rights]
    if len(set(rights_keys))!=len(rights_keys):raise ValueError('duplicate rights policy for security/event')
    signal=clock(plans.signal_available_at);entry=clock(plans.expected_entry_at);exit=clock(plans.expected_exit_at)
    if not (signal.lt(entry)&entry.lt(exit)).all():raise ValueError('signal must precede exact wealth interval')
    if not units.get('snapshot_id'):raise ValueError('snapshot binding required')
    buyer,target_metadata=typed_relationships(actions,buyer_role_policy)
    buyer_rows=actions.loc[buyer].copy()
    # Drop only this relationship row for wealth arithmetic; preserve all simultaneous actions.
    actions=actions.loc[~buyer].copy()
    target_metadata=target_metadata.loc[actions.index]
    values,status=wealth_candidates(plans,quotes,actions,exceptions,units['snapshot_id'])
    status['buyer_relationship_metadata_rows']=0
    for idx,row in status.iterrows():
        status.loc[idx,'buyer_relationship_metadata_rows']=int((buyer_rows.permaticker.eq(row.permaticker)&buyer_rows.date.ge(row.entry_date)&buyer_rows.date.le(row.exit_date)).sum())
    global_units_ok=all(units.get(k)==UNIT for k in ['quotes_unit_mode','actions_unit_mode','cash_rights_unit_mode'])
    status['unit_error']=not global_units_ok
    if 'source_unit_mode' in actions:
        for idx,row in status.iterrows():
            relevant=actions.loc[actions.permaticker.eq(row.permaticker)&actions.date.ge(row.entry_date)&actions.date.le(row.exit_date)]
            accepted_units=relevant.source_unit_mode.eq(UNIT)|target_metadata.reindex(relevant.index,fill_value=False)
            if not accepted_units.all():status.loc[idx,'unit_error']=True
    for right in rights:
        if 'source_unit_mode' in right and right['source_unit_mode']!=UNIT:
            affected=status.security_id.eq(right['security_id']) & status.entry_date.lt(right['economic_event_date']) & status.exit_date.ge(right['economic_event_date'])
            status.loc[affected,'unit_error']=True
    # Never allow restoration over a proven numeric/unit error or unresolved rights exception.
    sticky=status.dividend_value_invalid|status.unit_error|status.rights_exception
    status.loc[status.unit_error,'valuation_status']='action_unresolved'
    status.loc[status.unit_error,'missing_reason']='unit_mismatch_or_unverified'
    status.loc[sticky,['entry_wealth','exit_wealth']]=np.nan
    valid=status.loc[~sticky].copy()
    if not valid.empty:
        _,updated=apply_verified_cash_rights(values.loc[valid.index],valid,actions,rights)
        status.loc[updated.index,updated.columns]=updated
    return status[values.columns],status

def read_reference(ref):
    """Hash only explicit small local inputs. Large dataset hashes remain inherited metadata."""
    if set(ref)!= {'path','sha256','bytes'}:raise ValueError('explicit path/hash/size reference required')
    path=Path(ref['path'])
    if not path.is_absolute():raise ValueError('absolute input reference required')
    size=path.stat().st_size
    if size!=ref['bytes'] or size>MAX_BYTES:raise ValueError('input size mismatch or not a bounded small input')
    data=path.read_bytes()
    if hashlib.sha256(data).hexdigest()!=ref['sha256']:raise ValueError('small input hash mismatch')
    if path.suffix=='.json':return json.loads(data)
    if path.suffix=='.csv':
        frame=pd.read_csv(path,dtype={'period_id':str,'security_id':str,'factor_id':str})
        return frame
    raise ValueError('only bounded JSON and CSV inputs supported')


def validate_month_keys(values):
    if not values.map(lambda x:isinstance(x,str) and len(x)==6 and x.isascii() and x.isdigit()).all():
        raise ValueError("period_id must be exactly six ASCII digits YYYYMM")
    pd.PeriodIndex(values,freq="M")
