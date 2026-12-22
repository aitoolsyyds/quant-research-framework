"""Full-denominator simple economic-wealth candidates, no prediction evaluation.
Only documented split-adjusted ordinary dividends and unchanged-class quotes are numeric.
Acquisition consideration is deliberately not admitted by the old generic unit column.
"""
from pathlib import Path
import argparse
import json
import numpy as np
import pandas as pd

from sharadar_batch import ROOT,read_bound_source,digest
from label_builder import build_labels_from_wealth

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


def read_typed_rights():
    directory=ROOT.parent/'研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1'
    manifest=directory/'manifest.json'
    if digest(manifest)!='a0012a12d932101cacfd7d61f6f645ccf3fba83392a0fb24c4667e7285eed715':
        raise ValueError('typed rights manifest mismatch')
    for e in json.loads(manifest.read_text())['artifacts']:
        path=Path(e['path'])
        if path.stat().st_size!=e['bytes'] or digest(path)!=e['sha256']:raise ValueError('typed rights artifact mismatch')
    interface=json.loads((directory/'batch_interface.json').read_text())
    return interface, {'path':str(manifest),'sha256':digest(manifest)}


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


def run(score_run,output):
    score_run=Path(score_run);output=Path(output)
    if not output.resolve().is_relative_to(ROOT):raise ValueError('framework outputs only')
    interface,binding=read_bound_source();output.mkdir(parents=True,exist_ok=False)
    plans=pd.read_parquet(score_run/'research_labels/label_plans.parquet')
    source_manifest=json.loads((score_run/'manifest.json').read_text())
    if source_manifest['source']['sha256']!=binding['sha256']:raise ValueError('score/wealth snapshot mismatch')
    typed,typed_binding=read_typed_rights()
    quotes=pd.read_parquet(interface['datasets']['quotes']);actions=pd.read_parquet(typed['actions_units_corrected'])
    rights=json.loads(Path(typed['rights_components_and_factors']).read_text())
    exceptions=json.loads(Path(interface['datasets']['rights_use_exceptions']).read_text())
    evidence='v2.1:'+binding['sha256']
    values,status=wealth_candidates(plans,quotes,actions,exceptions,evidence)
    status['route']='same_class_quote_and_ordinary_dividends'
    values,status=apply_verified_cash_rights(values,status,actions,rights)
    # Produces candidate labels through the existing arithmetic/status kernel.
    # This policy has no controller label acceptance and cannot enter the formal runner.
    labels,audit=build_labels_from_wealth(plans,values,as_of='2026-11-27T23:59:59Z',accepted_policy_id=POLICY,expected_horizons=['1m','3m','6m'])
    values.to_parquet(output/'wealth_candidates.parquet',index=False)
    status.to_parquet(output/'wealth_status.parquet',index=False)
    labels.to_parquet(output/'candidate_labels.parquet',index=False)
    audit.to_parquet(output/'label_wealth_audit.parquet',index=False)
    counts=labels.groupby(['horizon_id','label_status']).size().rename('rows').reset_index();counts.to_csv(output/'label_coverage.csv',index=False)
    metadata={'scope':'economic_wealth_candidate_labels_pending_independent_numeric_acceptance','formal_evaluation':False,
        'policy_id':POLICY,'policy_status':'candidate_not_controller_accepted_labels','source':binding,'typed_rights':typed_binding,
        'source_score_manifest':{'path':str(score_run/'manifest.json'),'sha256':digest(score_run/'manifest.json')},
        'plans':len(plans),'labels':len(labels),'numeric_candidates':int(labels.label_status.eq('valid').sum()),
        'supported_routes':['same-class ordinary split-adjusted quote plus split-adjusted cash dividends; no second split multiplication','primary verified ATVI/SPLK/CTXS cash-right nominal/F_target; uninvested cash entitlement retained through fixed horizon'],
        'unsupported_routes':['stock/election/CVR acquisitions until route accepted','elections/spinoffs/CVR/terminal without resolved policy','missing exact OTC or other entry/exit prices'],
        'source_unit_column_not_used_for_acquisition_acceptance':True,'as_of':'2026-11-27T23:59:59Z',
        'files':{p.name:digest(p) for p in output.iterdir() if p.is_file()},'code_sha256':digest(Path(__file__))}
    (output/'manifest.json').write_text(json.dumps(metadata,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:metadata[k] for k in ['plans','labels','numeric_candidates','formal_evaluation']}))


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--score-run',required=True);p.add_argument('--output',required=True);a=p.parse_args();run(a.score_run,a.output)
