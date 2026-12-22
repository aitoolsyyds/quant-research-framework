"""Frozen first-pair statistics and comparison; outcomes opened only after C terminal success."""
from pathlib import Path
import argparse
import hashlib
import importlib.util
import io
import json
import subprocess
import sys
from datetime import datetime, timezone
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
from status_inputs import load_approved_statuses, verified_status_bytes

HERE=Path(__file__).resolve().parent
D=HERE.parent
P=D.parents[1]
PROJECT=P.parent
OWNER=P/'中控/新中控接手_2026-12-01'
CONTRACT=OWNER/'首批正式执行合同_v1.json'
C=P/'研究推进_2026-12-01/C_程序规则/implementation_v2'
C_RUN=C/'runs/first_pair_native_2010_2025_v1'
BACKEND=P/'.venv/bin/python'
FACTORS=['Mom12m','AssetGrowth']
BLEND='blend:Mom12m+AssetGrowth'
KEY=['period_id','security_id']
METRIC_KEY=['period_id','factor_id','horizon_id']
VIEWS=['single','common','paired_history_single','paired_history_common','exclude_zero_single','exclude_zero_common']


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def clean(v):
    if isinstance(v,dict):return {str(k):clean(x) for k,x in v.items()}
    if isinstance(v,(list,tuple)):return [clean(x) for x in v]
    if isinstance(v,np.generic):v=v.item()
    if isinstance(v,float) and not np.isfinite(v):return None
    return v


def dump(path,v):
    Path(path).write_text(json.dumps(clean(v),ensure_ascii=False,indent=2,allow_nan=False)+'\n')


def require(ok,message):
    if not bool(ok):raise ValueError(message)


def ref(path):
    p=Path(path);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))


def frozen_plan():
    contract=json.loads(CONTRACT.read_text());receipt=json.loads(Path(contract['controller_freeze']['path']).read_text())
    require(digest(contract['controller_freeze']['path'])==contract['controller_freeze']['sha256'],'freeze receipt binding')
    payload={k:v for k,v in contract.items() if k!='controller_freeze'}
    require(receipt['contract_sha256']==hashlib.sha256(json.dumps(payload,sort_keys=True,ensure_ascii=False).encode()).hexdigest(),'frozen contract payload')
    require(receipt['status']=='PASS_FROZEN_FOR_FORMAL_RESEARCH','formal freeze missing')
    rule_ref=contract['controller_rules'];require(digest(rule_ref['path'])==rule_ref['sha256'],'frozen statistical rules binding')
    rules=json.loads(Path(rule_ref['path']).read_text());explicit=rules['explicit_inference']
    require(explicit['primary_tests']==[f'{f}:1m:{m}' for f in FACTORS for m in ['rank_ic','gross_spread']],'fixed primary family')
    require(explicit['diagnostic_HAC_lags']=={'3m':6,'6m':12} and explicit['primary_HAC_lag']==3 and explicit['minimum_periods']==36,'HAC rule mismatch')
    require(rules['inherited_parameters']['blend']['weights']==dict(Mom12m=.5,AssetGrowth=.5),'fixed projection blend')
    require(contract['rules']==dict(horizon_ids=['1m','3m','6m'],group_count=5,tie_policy='block_spread',min_scores=100,min_pairs=80,min_group_labels=10,min_coverage=.8),'frozen sample gates')
    code={n:digest(C/n) for n in ['pipeline.py','kernels.py','wealth_guard.py','legacy_kernels.py']}
    bundle=hashlib.sha256(json.dumps(code,sort_keys=True).encode()).hexdigest()
    require(bundle==receipt['implementation_sha256'],'C frozen implementation mismatch')
    periods=contract['scope']['months']
    require(periods==pd.period_range('2010-01','2025-12',freq='M').strftime('%Y%m').tolist(),'frozen monthly calendar')
    windows={'all':periods}
    for name,bounds in contract['time_blocks'].items():windows[name]=[x for x in periods if bounds[0]<=x<=bounds[1]]
    for year in range(2010,2026):windows[f'year_{year}']=[x for x in periods if x.startswith(str(year))]
    plan={'version':'D_statistical_report_v1','status':'CODE_AND_MECHANISM_STAGE_NO_OUTCOME_ACCESS',
        'trial_id':contract['trial_id'],'contract':ref(CONTRACT),'freeze':ref(contract['controller_freeze']['path']),
        'rules':ref(rule_ref['path']),'C_code_bundle':bundle,'C_code':code,'C_expected_run':str(C_RUN),
        'score_input':contract['inputs']['scores'],'expected_windows':windows,'views':VIEWS,
        'inference':explicit,'rules_of_computation':contract['rules'],'common_sample':rules['common_sample_definition'],
        'robustness':{'paired_history':'restrict eligible/scored cohort to canonical eligible and venue_has_paired_history_events; original full-pool scores, regroup; singles plus same subset common blend',
            'exclude_zero':'retain score cohort/groups; in derived label view mask ONLY valid labels whose native entry OR exit quote zero_volume is True; keep other missing labels untouched; count unknown endpoint volume separately',
            'scope_source':'controller task instruction before report outcomes accessed plus frozen contract interpretation.zero_volume and canonical paired-history sensitivity; no new thresholds',
            'no_combined_or_optimized_views':True},
        'purge':'for development and validation summaries mask earlier labels with planned exit >= canonical first later entry; report raw and purged counts per horizon. Rolling review uses past-only labels with same exact-interval purge; no refit or post-final selection.',
        'tail_stress':'only missing action_unresolved/delisted_unresolved members of Q1/Q5 assigned -1 in separate descriptive scenario, no actual label mutation or inference; no guaranteed bound',
        'conclusion_policy':'draft only: evidence insufficient / reject fixed recipe / continue research; no p-only success gate; controller accepts before publication',
        'not_available':{'industry':'PIT industry attribution not verified','size':'PIT market-cap attribution not verified','costs_fills':'teammate scope; gross quote-based outcomes only'},
        'prior_exposure':'OSAP historical portfolio results previously read; 2022-2025 is final historical review, not wholly unseen OOS',
        'new_fit':False,'new_weights':False,'annualized_portfolio_metrics':False}
    return contract,rules,plan


def arithmetic_module():
    spec=importlib.util.spec_from_file_location('d_pinned_c_arithmetic',C/'kernels.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def common_scores(scores):
    """Availability intersection before any outcome join; never rerank component projections."""
    require(set(scores.columns)==set(KEY+['factor_id','score']),'strict score-only common input')
    require(not scores.duplicated(KEY+['factor_id']).any(),'duplicate common score key')
    require(not (set(scores.factor_id)-set(FACTORS)),'undeclared common factor')
    wide=scores.pivot(index=KEY,columns='factor_id',values='score').reindex(columns=FACTORS)
    complete=wide.loc[wide.notna().all(axis=1)].copy()
    parts=[complete[[factor]].rename(columns={factor:'score'}).reset_index().assign(factor_id=factor) for factor in FACTORS]
    blend=(.5*complete[FACTORS[0]]+.5*complete[FACTORS[1]]).rename('score').reset_index().assign(factor_id=BLEND)
    out=pd.concat(parts+[blend],ignore_index=True)[KEY+['factor_id','score']]
    scales=[]
    for (period,factor),block in out.groupby(['period_id','factor_id']):
        scales.append(dict(period_id=period,factor_id=factor,count=len(block),mean=block.score.mean(),std=block.score.std(ddof=1),min=block.score.min(),max=block.score.max()))
    return out,pd.DataFrame(scales)


def true_flag(series):
    allowed={'True':True,'False':False,'true':True,'false':False,'1':True,'0':False,'1.0':True,'0.0':False}
    values=series.map(lambda x:None if pd.isna(x) else allowed.get(str(x)))
    require(not (series.notna() & values.isna()).any(),'unknown endpoint zero-volume flag')
    return values.fillna(False).astype(bool),series.isna()


def zero_volume_labels(labels,status):
    """Do not filter scores using future exit activity; only change the diagnostic label view."""
    cols=KEY+['horizon_id','entry_zero_volume','exit_zero_volume']
    require(set(cols).issubset(status),'zero-volume status fields missing')
    require(not status.duplicated(KEY+['horizon_id']).any(),'duplicate zero-volume status')
    merged=labels.merge(status[cols],on=KEY+['horizon_id'],how='left',validate='one_to_one',indicator=True)
    require(merged['_merge'].eq('both').all(),'missing wealth status for label')
    entry,eu=true_flag(merged.entry_zero_volume);exit,xu=true_flag(merged.exit_zero_volume)
    remove=merged.label_status.eq('valid') & (entry|exit)
    result=labels.copy();result.loc[remove.to_numpy(),'label_status']='missing_quote';result.loc[remove.to_numpy(),'forward_return']=np.nan
    reasons=pd.DataFrame({**{k:merged[k] for k in KEY+['horizon_id']},'zero_volume_excluded':remove,'volume_flag_unknown':eu|xu})
    require(len(result)==len(labels),'zero-volume view lost labels')
    return result,reasons


def group_diagnostics(grouped,labels,status,rules):
    details=[];scenarios=[]
    for factor,formed in grouped.groupby('factor_id'):
        for horizon in rules['horizon_ids']:
            means={};affected=0;missing_rates={};terminal_counts={}
            for group in range(1,rules['group_count']+1):
                members=formed.loc[formed.group.eq(group)]
                joined=members.merge(labels.loc[labels.horizon_id.eq(horizon)],on=KEY,how='left',validate='one_to_one')
                reasons=status.loc[status.horizon_id.eq(horizon),KEY+['missing_reason']]
                joined=joined.merge(reasons,on=KEY,how='left',validate='one_to_one')
                state=joined.label_status.fillna('missing_label_record');valid=state.eq('valid')
                unresolved=state.isin(['action_unresolved','delisted_unresolved'])
                missing_rates[group]=1-valid.mean() if len(joined) else np.nan;terminal_counts[group]=int(unresolved.sum())
                details.append(dict(factor_id=factor,horizon_id=horizon,group=group,formed_count=len(members),labeled_count=int(valid.sum()),coverage=valid.mean() if len(members) else np.nan,
                    missing_status_counts=json.dumps(state.loc[~valid].value_counts().to_dict(),sort_keys=True),
                    missing_reason_counts=json.dumps(joined.loc[~valid,'missing_reason'].fillna('missing_status_record').replace('','unspecified').value_counts().to_dict(),sort_keys=True),terminal_action_missing=int(unresolved.sum())))
                if group in [1,rules['group_count']]:
                    affected+=int(unresolved.sum());values=joined.forward_return.copy();values.loc[unresolved]=-1
                    means[group]=values.mean() if values.notna().sum()>=rules['min_group_labels'] else np.nan
            row=dict(factor_id=factor,horizon_id=horizon,Q5_minus_Q1_missing_rate=missing_rates[5]-missing_rates[1],Q1_terminal_action_missing=terminal_counts[1],Q5_terminal_action_missing=terminal_counts[5])
            scenarios.append({**row,'scenario':'ASSUMPTION_ONLY_MINUS_ONE_UNRESOLVED_TAILS' if affected else 'NO_UNRESOLVED_TAIL_SCENARIO',
                'assigned_missing_rows':affected,'Q1_scenario_mean':means[1] if affected else np.nan,'Q5_scenario_mean':means[5] if affected else np.nan,
                'scenario_gross_spread':means[5]-means[1] if affected else np.nan,
                'boundary':'assumption only, not actual values or guaranteed bound; no IC/inference/decision; other missing outcomes remain missing',
                'tie_split':bool(formed.tie_split.any()),'constant_score':bool(formed.constant_score.any())})
    return pd.DataFrame(details),pd.DataFrame(scenarios)


def metrics_for(arithmetic,scores,labels,eligible,rules,*,period,factor_ids):
    schedule=pd.DataFrame([dict(period_id=period,factor_id=f) for f in factor_ids])
    metrics,groups=arithmetic.evaluate_arithmetic(scores,labels[arithmetic.LABEL_COLUMNS],eligible[KEY],rules,None,schedule)
    return metrics,groups,arithmetic.form_groups(scores,rules['group_count'],rules['tie_policy'])


def increment_panel(metrics):
    records=[]
    for (view,period,horizon),block in metrics.loc[metrics.view.str.endswith('common')].groupby(['view','period_id','horizon_id']):
        blend=block.loc[block.factor_id.eq(BLEND)]
        require(len(blend)==1,'common blend metric missing')
        for factor in FACTORS:
            single=block.loc[block.factor_id.eq(factor)];require(len(single)==1,'common single metric missing')
            a=single.iloc[0];b=blend.iloc[0]
            records.append(dict(view=view,period_id=period,horizon_id=horizon,single_factor=factor,common_n=a.n_scored,
                delta_rank_ic=b.rank_ic-a.rank_ic if a.ic_status==b.ic_status=='computed' else np.nan,
                delta_gross_spread=b.gross_spread-a.gross_spread if a.spread_status==b.spread_status=='computed' else np.nan))
    return pd.DataFrame(records)


def summary_jobs(metrics,increments,purged,plan):
    jobs=[];rows=[];lookup={}
    uncertainty=plan['inference']
    for (view,factor,horizon),block in metrics.groupby(['view','factor_id','horizon_id']):
        for window,expected in plan['expected_windows'].items():
            for metric in ['rank_ic','gross_spread']:
                status='ic_status' if metric=='rank_ic' else 'spread_status'
                values=block.set_index('period_id')[metric].where(block.set_index('period_id')[status].eq('computed'))
                if not purged.empty and window in ['development','validation']:
                    override=purged.loc[purged.view.eq(view)&purged.factor_id.eq(factor)&purged.horizon_id.eq(horizon)&purged.window.eq(window)]
                    if len(override):values.loc[override.period_id]=override.set_index('period_id')[metric].where(override.set_index('period_id')[status].eq('computed'))
                lags=[3,1,6] if horizon=='1m' else [uncertainty['diagnostic_HAC_lags'][horizon]]
                for lag in lags:
                    job_id='|'.join([view,factor,horizon,window,metric,str(lag)])
                    add_summary(jobs,rows,job_id,values,expected,lag,int(horizon[:-1]),dict(view=view,factor_id=factor,horizon_id=horizon,window=window,metric=metric,lag=lag))
                    lookup[(view,factor,horizon,window,metric,lag)]=job_id
    for (view,factor,horizon),block in increments.groupby(['view','single_factor','horizon_id']):
        for metric in ['delta_rank_ic','delta_gross_spread']:
            for window,expected in plan['expected_windows'].items():
                lags=[3,1,6] if horizon=='1m' else [uncertainty['diagnostic_HAC_lags'][horizon]]
                values=block.set_index('period_id')[metric]
                if not purged.empty and window in ['development','validation']:
                    purged_delta=increment_panel(purged.loc[purged.window.eq(window)])
                    override=purged_delta.loc[purged_delta.view.eq(view)&purged_delta.single_factor.eq(factor)&purged_delta.horizon_id.eq(horizon)]
                    if len(override):values.loc[override.period_id]=override.set_index('period_id')[metric]
                for lag in lags:
                    job_id='|'.join([view,'blend-minus-'+factor,horizon,window,metric,str(lag)])
                    add_summary(jobs,rows,job_id,values,expected,lag,int(horizon[:-1]),dict(view=view,factor_id='blend-minus-'+factor,horizon_id=horizon,window=window,metric=metric,lag=lag))
                    lookup[(view,'blend-minus-'+factor,horizon,window,metric,lag)]=job_id
    families=[]
    for name,view,ids in [('primary','single',uncertainty['primary_tests']),('secondary','common',uncertainty['secondary_tests'])]:
        mapping={}
        for test in ids:
            factor,horizon,metric=test.split(':');mapping[test]=lookup[(view,factor,horizon,'final_historical_review',metric,3)]
        families.append(dict(id=name,test_ids=ids,jobs=mapping))
    return dict(jobs=jobs,families=families),rows


def add_summary(jobs,rows,job_id,values,expected,lag,horizon,identity):
    require(not values.index.has_duplicates,'duplicate metric period')
    aligned=pd.to_numeric(values,errors='raise').reindex(expected);finite=aligned[np.isfinite(aligned)]
    rows.append(dict(id=job_id,**identity,expected_periods=len(expected),defined_periods=len(finite),missing_periods=len(expected)-len(finite),observed_mean=finite.mean(),observed_std=finite.std(ddof=1),
        descriptive_status='complete' if len(finite)==len(expected) else 'partial_observed_only',formal_family_member=(identity['view']=='single' or identity['view']=='common' and metric_is_delta(identity['metric'])) and identity['window']=='final_historical_review' and identity['horizon_id']=='1m' and lag==3))
    jobs.append(dict(id=job_id,values=clean(aligned.to_dict()),expected=expected,lag=lag,minimum_periods=36,horizon_months=horizon))


def backend(request):
    proc=subprocess.run([str(BACKEND),'-B',str(HERE/'statistics_backend.py')],input=json.dumps(clean(request),allow_nan=False),text=True,capture_output=True)
    require(proc.returncode==0,'statistics backend failed: '+proc.stderr[-2000:])
    return json.loads(proc.stdout)


def metric_is_delta(metric):
    return metric in ['delta_rank_ic','delta_gross_spread']


def require_completed_state(state,plan,contract_hash):
    require(state.get('status')=='COMPLETED_FROZEN_RESEARCH','WAIT_C_TERMINAL_SUCCESS_NO_RESULTS_OPENED')
    require(state['contract_sha256']==contract_hash and state['implementation_sha256']==plan['C_code_bundle'],'C completed run binding mismatch')


def purge_labels(labels,boundary):
    result=labels.copy();mask=pd.to_datetime(result.expected_exit_at,utc=True).ge(boundary)
    result.loc[mask,'label_status']='matured_missing';result.loc[mask,'forward_return']=np.nan
    return result,mask


def rolling_rows(month_meta,plan):
    rows=[];periods=plan['expected_windows']['all']
    for year in range(2010,2022):
        test=[p for p in periods if p.startswith(str(year))];past=[p for p in periods if p<test[0]]
        if len(past)<60:continue
        boundary=month_meta[test[0]]['entry_boundary']
        for horizon in ['1m','3m','6m']:
            before=sum(month_meta[p]['horizon_counts'][horizon]['rows'] for p in past)
            removed=sum(month_meta[p]['horizon_counts'][horizon]['rows'] for p in past if month_meta[p]['horizon_counts'][horizon]['exit_at']>=boundary)
            valid_after=sum(month_meta[p]['horizon_counts'][horizon]['valid_rows'] for p in past if month_meta[p]['horizon_counts'][horizon]['exit_at']<boundary)
            for factor in FACTORS:
                observed=sum(month_meta[p]['score_counts'].get(factor,0)>0 for p in past)
                rows.append(dict(factor_id=factor,horizon_id=horizon,test_year=year,expected_past_months=len(past),observed_past_score_months=observed,
                    prior_label_rows=before,removed_cross_boundary=removed,prior_rows_after_purge=before-removed,prior_valid_rows_after_purge=valid_after,test_entry_boundary=str(boundary),
                    status='fixed_recipe_past_only_review' if observed>=60 else 'WAIT_history',fit_performed=False,parameters_changed=False,final_block_used_for_selection=False))
    return pd.DataFrame(rows)


def write_draft(out,summary,families,diagnostics,plan):
    lines=['# 首对研究结论草案','', '状态：DRAFT_CONTROLLER_REVIEW_ONLY。主控独立验收前不作为已发布结论。','',
        '股票池为供应商条件重建的历史 Nasdaq 普通股。结果是报价及经济权利口径的毛预测证据，不是扣费可交易策略。已读过 OSAP 历史组合成绩，2022—2025 不能宣称完全未见样本外。','',
        '| 因子 | 暂定结论 | 2022—2025 1m RankIC 均值 | Q5−Q1 均值 |','| --- | --- | ---: | ---: |']
    for factor in FACTORS:
        rows=summary.loc[summary.view.eq('single')&summary.factor_id.eq(factor)&summary.horizon_id.eq('1m')&summary.window.eq('final_historical_review')&summary.lag.eq(3)].set_index('metric')
        if len(rows)!=2 or not rows.hac_status.eq('computed').all() or not rows[['hac_standard_error','hac_p_value']].notna().all().all() or not rows.hac_standard_error.gt(0).all():decision='证据不足'
        elif (rows.observed_mean<=0).any():decision='拒绝本固定方向版本，保留失败证据'
        else:decision='继续研究，尚未通过成本与可交易性验收'
        ic=rows.loc['rank_ic','observed_mean'] if 'rank_ic' in rows.index else np.nan
        spread=rows.loc['gross_spread','observed_mean'] if 'gross_spread' in rows.index else np.nan
        lines.append(f'| {factor} | {decision} | {ic:.8g} | {spread:.8g} |')
    lines+=['','以上只按缺失与既定方向生成可审阅草案，不能单凭 p 值决定采用。尾组非随机缺失、分时期稳定性和预声明敏感性须由主控结合明细审阅；正向均值不构成有效性承诺。','',
        '主检验为最终历史复核期的四项双侧 Holm 检验，混合增量另设四项次级 Holm。所有缺失家族成员保留，禁止缩小家族。1m HAC 主 lag=3，敏感 lag=1/6；3m/6m lag=6/12。完整月历不足或缺期只给观察到的描述值，不压缩缺期推断。','',
        '共同样本先由两因子评分存在确定，再连接标签。两个单因子保留全池原百分位，固定 0.5/0.5 组合并重新分组；不是等风险组合。因子共同样本均值和标准差见 common_score_scale.csv。','',
        'paired-history 和零量视图分别列报，不覆盖原评分或标签。零量退出是事后标签敏感性，不用于事前选股。未解终止或行动尾组的 -1 情景只是假设，不是真实终值、保证下界或采用依据。','',
        '行业与市值的历史点时归因未适配，本批未验。手续费、价差、滑点、容量和实际成交仍由队友管线验收。成员更替不是权重换手。没有训练模型、结果调权或根据最终期选优。','',
        '明细：summary.csv、families.json、per_period.parquet、groups.parquet、group_missing_diagnostics.parquet、tail_assumption_scenarios.parquet、purge_counts.csv、rolling_review.csv、source_manifest.json。']
    (out/'REPORT_DRAFT.md').write_text('\n'.join(lines)+'\n')


def run(run_id, status_approval_path):
    contract,rules,plan=frozen_plan()
    # Terminal gate precedes opening any C metric, group, label or wealth output.
    state=json.loads((C_RUN/'state.json').read_text()) if (C_RUN/'state.json').exists() else {}
    require_completed_state(state,plan,digest(CONTRACT))
    status_inputs=load_approved_statuses(status_approval_path, controller_dir=OWNER, source_run=C_RUN,
        source_state_path=C_RUN/'state.json', expected_months=contract['scope']['months'], code_dir=HERE, run_id=run_id)
    require(Path(run_id).name==run_id and run_id,'simple new report run ID required')
    out=HERE/'runs'/run_id;out.mkdir(parents=True,exist_ok=False)
    dump(out/'state.json',dict(status='RUNNING_DRAFT_ONLY',plan=plan['version']))
    dump(out/'status_input_binding.json',status_inputs['binding'])
    attempt=dict(timestamp=datetime.now(timezone.utc).isoformat(),trial_id=contract['trial_id'],report_run_id=run_id,type='fixed_predeclared_report_views',prior_exposure=plan['prior_exposure'],path=str(out),status='STARTED')
    with (HERE/'attempts.jsonl').open('a') as f:f.write(json.dumps(attempt,ensure_ascii=False)+'\n')
    try:
        scores=pd.read_parquet(contract['inputs']['scores']['path']);require(digest(contract['inputs']['scores']['path'])==contract['inputs']['scores']['sha256'],'score binding')
        arithmetic=arithmetic_module()
        require(scores.columns.tolist()==['period_id','security_id','factor_id','score','signal_available_at'],'score schema')
        elig_path=contract['inputs']['eligibility']['path']
        require(digest(elig_path)==contract['inputs']['eligibility']['sha256'],'canonical eligibility binding')
        eligibility=pd.read_parquet(elig_path,columns=['score_month','security_id','eligible','venue_has_paired_history_events'],filters=[('eligible','==',True)])
        eligibility=eligibility.rename(columns={'score_month':'period_id'});eligibility['period_id']=eligibility.period_id.astype(str)
        require(len(eligibility)==489882,'canonical eligible denominator')
        score_month={p:g for p,g in scores.groupby('period_id')};elig_month={p:g for p,g in eligibility.groupby('period_id')}
        formal_manifest=json.loads((D/'formal_input_v1/source_manifest.json').read_text());schedule_ref=formal_manifest['canonical_schedule']
        require(digest(schedule_ref['path'])==schedule_ref['sha256'],'canonical schedule binding')
        cal=pd.read_csv(schedule_ref['path'],dtype={'score_month':str}).set_index('score_month')
        later={'development':pd.Timestamp(cal.loc['201801','first_following_session_open_utc']), 'validation':pd.Timestamp(cal.loc['202201','first_following_session_open_utc'])}
        all_metrics=[];all_groups=[];all_diag=[];all_scenario=[];all_scales=[];purged_rows=[];purge_counts=[];zero_counts=[];month_meta={};source_receipts=[];old_top={}
        for month in contract['scope']['months']:
            folder=C_RUN/month
            paths={name:folder/name for name in ['per_period.csv','groups_gross.csv','labels.csv','wealth_status.csv']}
            status_reference=status_inputs['months'][month]
            paths['wealth_status.csv']=Path(status_reference['path'])
            status_bytes=verified_status_bytes(status_reference)
            source_receipts.extend(ref(path) for name,path in paths.items() if name!='wealth_status.csv')
            source_receipts.append({key:status_reference[key] for key in ['path','bytes','sha256']})
            labels=pd.read_csv(paths['labels.csv'],dtype={'period_id':str})
            status=pd.read_csv(io.BytesIO(status_bytes),dtype={'period_id':str})
            base_metrics=pd.read_csv(paths['per_period.csv'],dtype={'period_id':str});base_groups=pd.read_csv(paths['groups_gross.csv'],dtype={'period_id':str})
            require(labels.period_id.eq(month).all() and not labels.duplicated(KEY+['horizon_id']).any(),'monthly label keys')
            require(not status.duplicated(KEY+['horizon_id']).any() and len(status)==len(labels),'wealth status key count')
            pool=elig_month[month][KEY];source_scores=score_month[month]
            require(len(labels)==len(pool)*3 and set(labels.horizon_id)=={'1m','3m','6m'},'all eligible horizons retained')
            label_keys=labels[KEY].drop_duplicates()
            require(len(label_keys)==len(pool) and len(label_keys.merge(pool,on=KEY,validate='one_to_one'))==len(pool),'label denominator keys')
            clock=dict((x['period_id'],x['signal_available_at']) for x in contract['schedule'])[month]
            require(source_scores.signal_available_at.eq(clock).all() and pd.to_datetime(labels.signal_available_at,utc=True).eq(pd.Timestamp(clock)).all(),'monthly signal clock')
            require(len(base_metrics)==6 and not base_metrics.duplicated(METRIC_KEY).any() and set(base_metrics.factor_id)==set(FACTORS),'base metric panel')
            require(set(base_metrics.horizon_id)=={'1m','3m','6m'} and base_metrics.period_id.eq(month).all(),'base metric period/horizons')
            require(len(base_groups)==30 and base_groups.formed_count.sum()==len(source_scores)*3,'base group denominator')
            require(not base_groups.duplicated(METRIC_KEY+['group']).any() and set(base_groups.group)==set(range(1,6)),'base group keys')
            zero,zflags=zero_volume_labels(labels,status)
            zero_counts.append(dict(period_id=month,valid_labels_excluded=int(zflags.zero_volume_excluded.sum()),unknown_volume_endpoints=int(zflags.volume_flag_unknown.sum()),score_rows_preserved=len(source_scores)))
            single=source_scores[arithmetic.SCORE_COLUMNS]
            paired=elig_month[month].loc[elig_month[month].venue_has_paired_history_events,KEY]
            paired_scores=single.merge(paired,on=KEY,validate='many_to_one')
            paired_labels=labels.merge(paired,on=KEY,validate='many_to_one')
            common,scale=common_scores(single);paired_common,paired_scale=common_scores(paired_scores)
            scale['view']='common';paired_scale['view']='paired_history_common';all_scales.extend([scale,paired_scale,scale.assign(view='exclude_zero_common')])
            view_data={'single':(single,labels,pool),'common':(common,labels,pool),'paired_history_single':(paired_scores,paired_labels,paired),
                'paired_history_common':(paired_common,paired_labels,paired),'exclude_zero_single':(single,zero,pool),'exclude_zero_common':(common,zero,pool)}
            for view,(vs,vl,ve) in view_data.items():
                if view=='single':
                    m,g=base_metrics.copy(),base_groups.copy();formed=arithmetic.form_groups(vs,5,'block_spread')
                else:m,g,formed=metrics_for(arithmetic,vs,vl,ve,contract['rules'],period=month,factor_ids=FACTORS+[BLEND] if view.endswith('common') else FACTORS)
                diag_status=status.copy()
                if view.startswith('exclude_zero'):
                    excluded=zflags.loc[zflags.zero_volume_excluded,KEY+['horizon_id']]
                    marked=pd.MultiIndex.from_frame(diag_status[KEY+['horizon_id']]).isin(pd.MultiIndex.from_frame(excluded))
                    diag_status.loc[marked,'missing_reason']='predeclared_zero_volume_entry_or_exit_quote'
                diag,scenario=group_diagnostics(formed,vl,diag_status,contract['rules'])
                for table in [m,g,diag,scenario]:table['view']=view;table['period_id']=month
                for factor in m.factor_id.unique():
                    top=set(formed.loc[formed.factor_id.eq(factor)&formed.group.eq(5),'security_id']);previous=old_top.get((view,factor))
                    if view!='single':m.loc[m.factor_id.eq(factor),'membership_change']=np.nan if previous is None or not top else len(top-previous)/len(top)
                    old_top[(view,factor)]=top if top else None
                all_metrics.append(m);all_groups.append(g);all_diag.append(diag);all_scenario.append(scenario)
                for window,boundary in later.items():
                    bounds=contract['time_blocks'][window]
                    if not bounds[0]<=month<=bounds[1]:continue
                    changed,mask=purge_labels(vl,boundary)
                    if not mask.any():continue
                    pm,_,_=metrics_for(arithmetic,vs,changed,ve,contract['rules'],period=month,factor_ids=FACTORS+[BLEND] if view.endswith('common') else FACTORS);pm['view']=view;pm['window']=window;purged_rows.append(pm)
                    for horizon,block in vl.groupby('horizon_id'):
                        purge_counts.append(dict(view=view,window=window,period_id=month,horizon_id=horizon,label_rows=len(block),removed_cross_boundary=int(pd.to_datetime(block.expected_exit_at,utc=True).ge(boundary).sum()),next_entry_boundary=str(boundary)))
            horizon_meta={}
            for horizon,block in labels.groupby('horizon_id'):
                exits=pd.to_datetime(block.expected_exit_at,utc=True);require(exits.nunique()==1,'rolling purge needs common exact exit per horizon')
                horizon_meta[horizon]=dict(rows=len(block),valid_rows=int(block.label_status.eq('valid').sum()),exit_at=exits.iloc[0])
            entry_at=pd.to_datetime(labels.expected_entry_at,utc=True);require(entry_at.nunique()==1,'common monthly entry')
            month_meta[month]=dict(horizon_counts=horizon_meta,entry_boundary=entry_at.iloc[0],score_counts=source_scores.factor_id.value_counts().to_dict())
            dump(out/'progress.json',dict(last_completed_period=month,view_count=len(VIEWS),published=False))
        panel=pd.concat(all_metrics,ignore_index=True);groups=pd.concat(all_groups,ignore_index=True);diag=pd.concat(all_diag,ignore_index=True);scenario=pd.concat(all_scenario,ignore_index=True)
        purged=pd.concat(purged_rows,ignore_index=True) if purged_rows else pd.DataFrame()
        increments=increment_panel(panel)
        request,descriptions=summary_jobs(panel,increments,purged,plan)
        stats=backend(request);summary=pd.DataFrame([{**row,**{'hac_'+k:v for k,v in stats['results'][row['id']].items()}} for row in descriptions])
        panel.to_parquet(out/'per_period.parquet',index=False);groups.to_parquet(out/'groups.parquet',index=False);diag.to_parquet(out/'group_missing_diagnostics.parquet',index=False);scenario.to_parquet(out/'tail_assumption_scenarios.parquet',index=False)
        purged.to_parquet(out/'purged_summary_metrics.parquet',index=False);increments.to_csv(out/'common_increments.csv',index=False);summary.to_csv(out/'summary.csv',index=False)
        pd.concat(all_scales,ignore_index=True).to_csv(out/'common_score_scale.csv',index=False);pd.DataFrame(purge_counts).to_csv(out/'purge_counts.csv',index=False);rolling_rows(month_meta,plan).to_csv(out/'rolling_review.csv',index=False);pd.DataFrame(zero_counts).to_csv(out/'zero_volume_attrition.csv',index=False)
        dump(out/'families.json',stats['families']);dump(out/'frozen_report_plan.json',plan)
        write_draft(out,summary,stats['families'],diag,plan)
        dump(out/'source_manifest.json',dict(status='DRAFT_COMPLETE_PENDING_CONTROLLER_ACCEPTANCE',plan=plan,code={f.name:digest(f) for f in HERE.glob('*.py')},C_state=ref(C_RUN/'state.json'),C_consumed_outputs=source_receipts,
            status_input_binding=status_inputs['binding'],serialization_repair_not_new_trial=True,
            source_scores=contract['inputs']['scores'],source_eligibility=contract['inputs']['eligibility'],derived_views=VIEWS,labels_or_scores_overwritten=False,wealth_rerun=False,new_outcome_dependent_rules=False,
            outputs={f.name:ref(f) for f in out.iterdir() if f.is_file() and f.name not in ['state.json','source_manifest.json']}))
        dump(out/'state.json',dict(status='DRAFT_COMPLETE_PENDING_CONTROLLER_ACCEPTANCE',months=192,views=len(VIEWS),per_period_rows=len(panel),summary_rows=len(summary),published=False))
        attempt['status']='DRAFT_COMPLETE_PENDING_CONTROLLER_ACCEPTANCE'
    except Exception as exc:
        dump(out/'state.json',dict(status='FAILED_RETAINED',error=repr(exc),published=False));attempt['status']='FAILED_RETAINED';attempt['error']=repr(exc);raise
    finally:
        with (HERE/'attempts.jsonl').open('a') as f:f.write(json.dumps(attempt,ensure_ascii=False)+'\n')
    return out


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--prepare',action='store_true');parser.add_argument('--run-id');parser.add_argument('--status-approval',type=Path)
    args=parser.parse_args()
    if args.prepare:
        _,_,plan=frozen_plan();dump(HERE/'frozen_report_plan.json',plan);print('PREPARED_NO_C_OUTCOMES_READ')
    elif args.run_id:
        if args.status_approval is None:parser.error('--status-approval controller receipt required')
        print(run(args.run_id,args.status_approval))
    else:parser.error('--prepare or --run-id required')
