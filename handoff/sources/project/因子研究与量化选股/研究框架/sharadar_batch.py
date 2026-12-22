"""Bound source engineering pipeline: native Mom12m, scoring and isolated label plans."""
from pathlib import Path
import argparse
import hashlib
import json

import numpy as np
import pandas as pd

from framework import score_factor
from sharadar_adapter import available_after

ROOT=Path(__file__).resolve().parent
SOURCE=ROOT.parent/'研究数据/Sharadar研究适用性审查_2026-12-01'


def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(8*1024*1024),b''):h.update(block)
    return h.hexdigest()


def read_bound_source():
    ruling_path=ROOT.parent/'中控/Sharadar首批研究用途独立裁定_v2_1.json'
    ruling=json.loads(ruling_path.read_text())
    manifest=SOURCE/'review_batch_v2_1/manifest.json'
    interface_path=SOURCE/'review_batch_v2_1/batch_interface_v2_1.json'
    if ruling['status']!='PASS_CONDITIONAL_RESEARCH_INPUTS' or digest(interface_path)!=ruling['entrypoint_sha256'] or digest(manifest)!=ruling['manifest_sha256']:
        raise ValueError('exact v2.1 source ruling binding mismatch')
    interface=json.loads(interface_path.read_text())
    if interface['version']!='sharadar-purpose-batch-v2.1-metadata-correction':raise ValueError('v2.1 required')
    manifests=[manifest,SOURCE/'review_batch_v2/manifest.json',SOURCE/'review_batch_v1_manifest.json']
    files={}
    for path in manifests:
        data=json.loads(path.read_text())
        for e in data.get('artifacts',[])+data.get('bindings',[]):files[e['path']]=e
    for path in manifests[1:]:
        # v1 is inherited by v2's parent hash, not a new qualification source.
        if path==manifests[2]:
            if digest(path)!=json.loads(manifests[1].read_text())['parent_v1_sha256']:raise ValueError('parent binding mismatch')
        elif digest(path)!=files[str(path)]['sha256']:raise ValueError('membership manifest mismatch')
    if not Path(interface['datasets']['eligibility']).is_relative_to(SOURCE/'review_batch_v2'):
        raise ValueError('obsolete membership forbidden')
    consumed={str(interface_path),*interface['datasets'].values()}
    for name in consumed:
        e=files.get(name)
        if e is None:raise ValueError('unbound dataset dependency: '+name)
        path=Path(name)
        if path.stat().st_size!=e['bytes'] or digest(path)!=e['sha256']:raise ValueError('source artifact mismatch: '+name)
    return interface, {'path':str(manifest),'sha256':digest(manifest),'interface_path':str(interface_path),
        'interface_sha256':digest(interface_path),'ruling_path':str(ruling_path),'ruling_sha256':digest(ruling_path),
        'verified_consumed_artifacts':len(consumed),'membership_version':'v2.1'}


def native_score(rows, factor_id, direction):
    """Reuse unchanged numeric scoring core; discard its CRSP naming before any export.

    The temporary permno slot carries vendor numeric keys, never a CRSP identity claim.
    All persisted IDs come from authoritative SHARADAR keys and exact row alignment.
    """
    frame=rows[['permaticker','score_month','raw_value']].rename(columns={'permaticker':'permno','score_month':'yyyymm'})
    definition={'source_field':'raw_value','source_representation':'raw','source_sign_applied':False,'direction':direction}
    ranked=score_factor(frame,definition,sorted(frame.yyyymm.unique().tolist()))
    out=ranked[['permno','yyyymm','raw_value','oriented_value','score','quality_valid','exclusion_reason']].rename(columns={'permno':'permaticker','yyyymm':'score_month'})
    out['security_id']='SHARADAR:'+out.permaticker.astype(str)
    out['factor_id']=factor_id
    return out


def build_momentum(eligibility, quotes, schedule, sessions, exceptions):
    if quotes.duplicated(['permaticker','date']).any():raise ValueError('duplicate native price key')
    q=quotes.copy();q['date']=pd.to_datetime(q.date).dt.strftime('%Y-%m-%d')
    q['available_at']=available_after(q.date,sessions)
    endpoints=q.pivot(index='permaticker',columns='date',values='closeadj')
    q['available_ns']=q.available_at.astype('int64')
    available=q.pivot(index='permaticker',columns='date',values='available_ns')
    by_month={int(k):v for k,v in eligibility.groupby('score_month',sort=False)}
    cal=sessions.copy();cal['month']=pd.to_datetime(cal.session_date).dt.to_period('M')
    month_dates=cal.groupby('month').session_date.max()
    result=[]
    for s in schedule.itertuples():
        month=int(s.score_month);period=pd.Period(str(month),freq='M')
        clock=pd.Timestamp(s.last_month_session_close_utc)+pd.Timedelta(seconds=1)
        selected=by_month[month].copy()
        # Every vendor security-month retained, not just eventual scored/labelled rows.
        ids=selected.permaticker.tolist()
        required=month_dates.reindex(pd.period_range(period-12,period-1,freq='M')).tolist()
        prices=endpoints.reindex(index=ids,columns=required).to_numpy(dtype=float)
        times=available.reindex(index=ids,columns=required)
        good=np.isfinite(prices).all(axis=1)&(prices>0).all(axis=1)
        tv=times.to_numpy(dtype=float)
        timely=np.isfinite(tv).all(axis=1)&(tv>0).all(axis=1)&(tv<=clock.value).all(axis=1)
        selected['raw_value']=np.where(good&timely,prices[:,-1]/prices[:,0]-1,np.nan)
        selected['factor_input_reason']=np.where(~good,'missing_or_invalid_exact_endpoint',np.where(~timely,'endpoint_unavailable_at_score',''))
        for e in exceptions:
            event=pd.Timestamp(e['event_date'])
            if pd.Timestamp(required[0]) < event <= pd.Timestamp(required[-1]):
                hit=selected.security_id.eq(e['security_id']);selected.loc[hit,'raw_value']=np.nan
                selected.loc[hit,'factor_input_reason']='unresolved_dependent_CVR_window'
        selected.loc[~selected.eligible,'raw_value']=np.nan
        selected.loc[~selected.eligible,'factor_input_reason']=selected.loc[~selected.eligible,'eligibility_reason']
        selected['signal_available_at']=clock.isoformat()
        selected['factor_id']='Mom12m'
        selected['input_start_date']=required[0];selected['input_end_date']=required[-1]
        result.append(selected)
    return pd.concat(result,ignore_index=True)


def label_plans(eligible, schedule, sessions):
    """Plans have no outcomes; no subsequent eligibility filtering or price-based shortening."""
    cal=sessions.copy();cal['month']=pd.to_datetime(cal.session_date).dt.to_period('M')
    first=cal.sort_values('session_date').groupby('month').first()
    plans=[]
    by_month={int(k):v for k,v in eligible.loc[eligible.eligible].groupby('score_month',sort=False)}
    for row in schedule.itertuples():
        month=int(row.score_month);p=pd.Period(str(month),freq='M')
        base=by_month[month][['security_id','score_month']].copy()
        clock=pd.Timestamp(row.last_month_session_close_utc)+pd.Timedelta(seconds=1)
        entry=pd.Timestamp(row.first_following_session_open_utc)
        if entry<=clock:raise ValueError('entry not after actual fixed score clock')
        for horizon in [1,3,6]:
            target=p+1+horizon
            exit=first.loc[target,'open_at'] if target in first.index else pd.NaT
            part=base.copy();part['period_id']=str(month);part['horizon_id']=str(horizon)+'m'
            part['signal_available_at']=clock.isoformat();part['expected_entry_at']=entry.isoformat()
            part['expected_exit_at']=None if pd.isna(exit) else pd.Timestamp(exit).isoformat()
            part['plan_status']='planned_wait_wealth' if not pd.isna(exit) else 'missing_calendar_exit'
            plans.append(part)
    return pd.concat(plans,ignore_index=True)


def run(output, months=None):
    output=Path(output)
    if not output.resolve().is_relative_to(ROOT):raise ValueError('framework output only')
    interface,binding=read_bound_source();paths=interface['datasets']
    output.mkdir(parents=True,exist_ok=False)
    filters=[('score_month','in',months)] if months else None
    eligibility=pd.read_parquet(paths['eligibility'],columns=['score_month','permaticker','security_id','eligible','eligibility_reason','eligibility_unknown','venue_evidence_basis','venue_has_paired_history_events'],filters=filters)
    quotes=pd.read_parquet(paths['quotes'],columns=['permaticker','date','closeadj'])
    schedule=pd.read_csv(paths['schedule'])
    if months:
        schedule=schedule.loc[schedule.score_month.isin(months)]
        if set(schedule.score_month)!=set(months):raise ValueError('unexpected month selection')
    cal=pd.read_csv(interface['calendar']['path']).rename(columns={'close':'close_at','open':'open_at'})
    cal['session_date']=pd.to_datetime(cal.session_date).dt.strftime('%Y-%m-%d')
    cal['open_at']=pd.to_datetime(cal.open_at,utc=True)
    exceptions=json.loads(Path(paths['rights_use_exceptions']).read_text())
    raw=build_momentum(eligibility,quotes,schedule,cal,exceptions)
    ranked=native_score(raw.loc[raw.eligible],'Mom12m',1)
    quality=raw.merge(ranked[['security_id','score_month','oriented_value','score']],on=['security_id','score_month'],validate='one_to_one',how='left')
    quality.to_parquet(output/'Mom12m_quality.parquet',index=False)
    scores=quality.loc[quality.score.notna(),['security_id','score_month','factor_id','score','signal_available_at']].rename(columns={'score_month':'period_id'})
    scores.period_id=scores.period_id.astype(str)
    scores.to_csv(output/'scores.csv',index=False)
    (output/'research_labels').mkdir()
    plans=label_plans(eligibility,schedule,cal)
    plans.to_parquet(output/'research_labels/label_plan_status.parquet',index=False)
    plans[['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at']].to_parquet(output/'research_labels/label_plans.parquet',index=False)
    coverage=quality.groupby('score_month').agg(source_denominator=('security_id','size'),eligible=('eligible','sum'),valid_scores=('score','count'))
    coverage.to_csv(output/'coverage.csv')
    summary={'scope':'engineering_batch_wiring_not_formal_research','source':binding,'code_sha256':digest(Path(__file__)),
             'score_clock':'last month exchange session close UTC plus 1 second; next permitted open strictly later',
             'clock_status':'accepted v2.1 input ruling; formal labels/evaluation still pending',
             'source_security_months':len(raw),'eligible_security_months':int(raw.eligible.sum()),'score_rows':len(scores),'label_plan_rows':len(plans),
             'formal_evaluation_executed':False,'production_allowed':False,'no_future_prices_used_for_label_plans':True,
             'pending':['purpose acceptance and exact clock contract','ARY reliability scoped notices/overlay integration','issuer factor bridge acceptance','economic wealth/terminal/CVR/OTC path implementation','bound labels to evaluation/runner'],
             'files':{str(p.relative_to(output)):digest(p) for p in output.rglob('*') if p.is_file()}}
    (output/'manifest.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:summary[k] for k in ['source_security_months','eligible_security_months','score_rows','label_plan_rows','formal_evaluation_executed']},ensure_ascii=False))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',required=True);parser.add_argument('--months',nargs='+',type=int);args=parser.parse_args();run(args.output,args.months)
