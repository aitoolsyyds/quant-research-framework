"""Prepared execution entry. Real effects require an exact controller freeze receipt."""
from pathlib import Path
import argparse
import json
import subprocess
import sys
sys.dont_write_bytecode=True
import pandas as pd
from bindings import HERE,BACKEND,BACKEND_PYTHON,authorize,checked,read,ref,prepare,seal
from engine import C,KEY,LKEY,Membership,project_scores,evaluate_month,summary_request,require


def backend(request):
    proc=subprocess.run([str(BACKEND_PYTHON),'-B',str(BACKEND)],input=json.dumps(request,allow_nan=False),
                        text=True,capture_output=True)
    require(proc.returncode==0,'bound backend failed: '+proc.stderr[-1500:])
    return json.loads(proc.stdout)


def clean(x):
    if isinstance(x,dict):return {k:clean(v) for k,v in x.items()}
    if isinstance(x,list):return [clean(v) for v in x]
    if isinstance(x,float) and not pd.notna(x):return None
    return x


def load_month(period,plan,metadata,pool,schedule):
    files=[r for r in metadata['source_feature_files'] if r['period_id']==period]
    require(len(files)==1,'one bound feature partition per month')
    feature_ref=files[0];path=checked({'path':feature_ref['path'],'bytes':Path(feature_ref['path']).stat().st_size,'sha256':feature_ref['sha256']})
    features=pd.read_parquet(path)
    require(features.period_id.eq(period).all(),'feature month mismatch')
    require(features.snapshot_id.eq(read(metadata['features_config']['path'])['snapshot_id']).all(),'snapshot mismatch')
    pool=pool.loc[pool.period_id.eq(period)].copy()
    for unit in plan['unique_hypotheses']:
        for sid in unit['source_ids']:
            r=features.loc[features.source_id.eq(sid)]
            require(set(r.security_id)==set(pool.security_id) and len(r)==len(pool),'feature eligible keys mismatch')
            version=plan['source_specifications'][sid]['definition_version']
            require(r.definition_version.eq(version).all(),'source version mismatch')
    scores,provenance=project_scores(features,plan)
    # Explicitly form the unfiltered score groups before opening labels.
    C.form_groups(scores,plan['rules']['group_count'],plan['rules']['tie_policy'])
    source=metadata['months'][period]
    labels=pd.read_csv(checked(source['labels']),dtype={'period_id':str,'security_id':str})
    status=pd.read_csv(checked(source['status']),dtype={'period_id':str,'security_id':str})
    require(not labels.duplicated(LKEY).any() and not status.duplicated(LKEY).any(),'label/status duplicate')
    require(labels.period_id.eq(period).all() and status.period_id.eq(period).all(),'outcome source period mismatch')
    require(len(labels)==len(pool)*len(plan['rules']['horizon_ids']),'eligible horizon grid incomplete')
    for horizon in plan['rules']['horizon_ids']:
        ll=labels.loc[labels.horizon_id.eq(horizon)];ss=status.loc[status.horizon_id.eq(horizon)]
        require(len(ll)==len(pool) and set(ll.security_id)==set(pool.security_id),'label pool differs')
        require(len(ss)==len(ll) and set(ss.security_id)==set(ll.security_id),'status grid differs')
        expected=schedule.loc[(period,horizon)]
        for col in ['signal_available_at','expected_entry_at','expected_exit_at']:
            require(pd.to_datetime(ll[col],utc=True).eq(pd.Timestamp(expected[col])).all(),'label interval differs: '+col)
        require(pd.to_datetime(features.signal_available_at,utc=True).eq(pd.Timestamp(expected.signal_available_at)).all(),'feature clock differs')
    return scores,C.validate_labels(labels[C.LABEL_COLUMNS],plan['rules']['horizon_ids']),status,provenance


def execute(freeze_path,run_id):
    plan,metadata,receipt=authorize(freeze_path)  # no real tables opened before this
    require(run_id and Path(run_id).name==run_id,'simple new run ID required')
    out=HERE/'runs'/run_id;out.mkdir(parents=True,exist_ok=False)
    dump=lambda name,x:(out/name).write_text(json.dumps(clean(x),ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
    dump('state.json',{'status':'RUNNING_FROZEN_EFFECT_RESEARCH','trial_id':plan['trial_id'],'receipt':receipt})
    try:
        pool=pd.read_parquet(checked(metadata['feature_eligible_keys']))
        pool=pool.rename(columns={'score_month':'period_id'});pool['period_id']=pool.period_id.astype(str)
        schedule=pd.read_csv(checked(metadata['reuse_schedule']),dtype={'period_id':str}).set_index(['period_id','horizon_id'])
        for col in ['signal_available_at','expected_entry_at','expected_exit_at']:schedule[col]=pd.to_datetime(schedule[col],utc=True)
        boundaries={}
        for window,next_block in [('development','validation'),('validation','final_historical_review')]:
            later=plan['time_blocks'][next_block][0]
            entries=schedule.loc[later,'expected_entry_at'];require(entries.nunique()==1,'next block entry differs by horizon')
            boundaries[window]=entries.iloc[0]
        tracker=Membership();all_results={k:[] for k in ['metrics','groups','diagnostics','tail_assumptions','purged','purge_counts','view_counts']}
        provenance=[]
        for period in plan['expected_months']:
            scores,labels,status,source=load_month(period,plan,metadata,pool,schedule)
            current=pool.loc[pool.period_id.eq(period)]
            window=next((w for w in boundaries if plan['time_blocks'][w][0]<=period<=plan['time_blocks'][w][1]),None)
            result=evaluate_month(scores,labels,status,current,plan,tracker,period=period,
                                  boundary=boundaries.get(window),window=window)
            for k,v in result.items():
                if not v.empty:all_results[k].append(v)
            provenance.extend([{'period_id':period,**r} for r in source])
            dump('progress.json',{'status':'RUNNING','last_completed_period':period})
        combined={k:pd.concat(v,ignore_index=True) if v else pd.DataFrame() for k,v in all_results.items()}
        request,descriptions=summary_request(combined['metrics'],combined['purged'],plan)
        statistics=backend(request)
        for name,frame in combined.items():frame.to_parquet(out/(name+'.parquet'),index=False)
        pd.DataFrame(descriptions).to_csv(out/'summary_descriptions.csv',index=False)
        dump('statistics.json',statistics);dump('score_projection_provenance.json',provenance)
        dump('state.json',{'status':'COMPLETED_FROZEN_EFFECT_RESEARCH','trial_id':plan['trial_id'],'receipt':receipt,
                           'metric_rows':len(combined['metrics']),'primary_family_size':10,'new_wealth_or_labels_generated':False})
    except Exception as exc:
        dump('state.json',{'status':'FAILED_RETAINED','error':str(exc),'trial_id':plan['trial_id'],'receipt':receipt})
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=['prepare','seal','execute'])
    parser.add_argument('--freeze');parser.add_argument('--run-id')
    args=parser.parse_args()
    if args.action=='prepare':prepare()
    elif args.action=='seal':seal()
    else:execute(args.freeze,args.run_id)
