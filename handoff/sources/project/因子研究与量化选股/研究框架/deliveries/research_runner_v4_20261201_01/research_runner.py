"""Bound research orchestration/report layer; no market data acquisition or model fitting."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import traceback

import numpy as np
import pandas as pd

from readiness import ROOT, digest
from evaluation import (inspect_contract, load_bound_inputs, _evaluate_verified_frames,
                        _common_verified_frames, summarize_hac, holm_family, append_trial, purge_before)


def write_json(path, value):
    def clean(item):
        if isinstance(item,dict):return {str(k):clean(v) for k,v in item.items()}
        if isinstance(item,(list,tuple)):return [clean(v) for v in item]
        if isinstance(item,np.generic):item=item.item()
        if isinstance(item,float) and not np.isfinite(item):return None
        return item
    path.write_text(json.dumps(clean(value), ensure_ascii=False, indent=2, allow_nan=False)+'\n')


def calendar_periods(start, end):
    return pd.period_range(pd.Period(start, freq='M'), pd.Period(end, freq='M'), freq='M').strftime('%Y%m').tolist()


def expected_windows(contract):
    """Full calendar windows are set before reading outcomes, including absent score batches."""
    decision=contract['decisions']
    dates=decision['evaluation_dates']['value']
    result={'all':calendar_periods(dates['start'], dates['end'])}
    timing=decision['time_validation']['value']
    for name in ['development','validation','final_historical_review']:
        start,end=timing[name]
        result[name]=calendar_periods(start,end)
    for year in range(int(dates['start'][:4]), int(dates['end'][:4])+1):
        result['year_'+str(year)]=[p for p in result['all'] if p.startswith(str(year))]
    return result


def make_plan(contract):
    d=contract['decisions'];factors=d['multi_factor_setup']['value']['factor_ids']
    windows=expected_windows(contract)
    # Sensitivities/add-drop are derived views, not independent unseen trials.
    variants=[{'variant_id':'single_fixed_recipe','kind':'single','changes':{},'new_fit':False},
              {'variant_id':'common_equal_blend','kind':'common','changes':{'weights':d['multi_factor_setup']['value']['weights']},'new_fit':False}]
    for lag in d['uncertainty_and_trials']['value']['sensitivity_lags']:
        variants.append({'variant_id':'primary_HAC_lag_'+str(lag),'kind':'summary_view','changes':{'horizon':'1m','lag':lag},'new_fit':False})
    for factor in factors:
        variants.append({'variant_id':'add_'+factor,'kind':'derived_add_drop_view','changes':{'operation':'add','factor':factor,'cohort':'all selected factors available before labels'},'new_fit':False})
        variants.append({'variant_id':'drop_'+factor,'kind':'derived_add_drop_view','changes':{'operation':'drop','factor':factor,'cohort':'same fixed all-factor common sample; not enlarged'},'new_fit':False})
    secondary=[f'blend-minus-{factor}:1m:{metric}' for factor in factors for metric in ['delta_rank_ic','delta_gross_spread']]
    return {'schema_version':1,'fixed_before_outcomes':True,'expected_windows':windows,
            'horizons':d['evaluation_rules']['value']['horizon_ids'],
            'primary_family_window':'final_historical_review',
            'primary_test_ids':d['uncertainty_and_trials']['value']['primary_test_ids'],
            'secondary_blend_test_ids':secondary,'families_never_pooled':True,
            'variants':variants,'learned_weight_model':False,
            'rolling':'fixed-recipe past-only annual review, not new training; stop selection review before final block',
            'unsupported_diagnostics':{'industry':'WAIT_no_accepted_PIT_exposure_pipeline',
                                       'size':'WAIT_no_accepted_class_market_cap_pipeline',
                                       'net_tradability':'WAIT_cost_fill_capacity_and_risk_acceptance'},
            'selection_record_policy':'no tuning or selection from final outcomes; no newly fitted weights; prior eligible metadata retained',
            'trial_surface_note':'registered views are not executed trials; same add/drop comparison with sign reversed is not a new hypothesis'}


def summarize_series(values, expected, *, lag, minimum_periods, horizon_months):
    """Describe observed values, infer only on the entire explicit calendar without missing rows."""
    if values.index.has_duplicates:
        raise ValueError('duplicate metric period')
    values=pd.to_numeric(values,errors='raise').copy();values.index=values.index.astype(str)
    aligned=values.reindex(expected)
    finite=aligned.where(np.isfinite(aligned)).dropna()
    result={'expected_periods':len(expected),'defined_periods':len(finite),
            'missing_or_undefined_periods':len(expected)-len(finite),
            'observed_mean':float(finite.mean()) if len(finite) else None,
            'observed_std':float(finite.std(ddof=1)) if len(finite)>1 else None,
            'descriptive_status':'complete' if len(finite)==len(expected) else 'partial_observed_only',
            'lag':lag,'horizon_months':horizon_months}
    result.update({'hac_'+k:v for k,v in summarize_hac(aligned,expected,lag=lag,minimum_periods=minimum_periods,horizon_months=horizon_months).items()})
    return result


def calendar_metric_panel(metrics, contract, factor_ids):
    """Retain every declared factor/month/horizon even if input batch was absent."""
    full=expected_windows(contract)['all'];horizons=contract['decisions']['evaluation_rules']['value']['horizon_ids']
    grid=pd.MultiIndex.from_product([full,factor_ids,horizons],names=['period_id','factor_id','horizon_id']).to_frame(index=False)
    observed=metrics.copy()
    if observed.empty:
        observed=pd.DataFrame(columns=['period_id','factor_id','horizon_id','rank_ic','gross_spread','ic_status','spread_status','score_batch_status'])
    observed['period_id']=observed.period_id.astype(str)
    if observed.duplicated(['period_id','factor_id','horizon_id']).any():raise ValueError('duplicate per-period metric')
    out=grid.merge(observed,on=['period_id','factor_id','horizon_id'],how='left',validate='one_to_one',indicator=True)
    missing=out['_merge'].eq('left_only')
    for col in ['ic_status','spread_status','score_batch_status']:
        out.loc[missing,col]='missing_expected_batch'
    out['metric_record_present']=~missing
    return out.drop(columns='_merge')


def summarize_panel(panel, contract, *, metrics=('rank_ic','gross_spread'), sensitivity_lag=None):
    uncertainty=contract['decisions']['uncertainty_and_trials']['value']
    windows=expected_windows(contract);records=[]
    for (factor,horizon), block in panel.groupby(['factor_id','horizon_id'],sort=True):
        h=int(horizon[:-1]);lag=uncertainty['primary_1m_HAC_Bartlett_lag'] if h==1 else uncertainty['diagnostic_HAC_lags'][horizon]
        if sensitivity_lag is not None:
            if h!=1:continue
            lag=sensitivity_lag
        for window,expected in windows.items():
            for metric in metrics:
                status_column='ic_status' if metric=='rank_ic' else 'spread_status'
                values=block.set_index('period_id')[metric].where(block.set_index('period_id')[status_column].eq('computed'))
                summary=summarize_series(values,expected,lag=lag,minimum_periods=uncertainty['minimum_periods'],horizon_months=h)
                records.append({'factor_id':factor,'horizon_id':horizon,'window':window,'metric':metric,**summary})
    return pd.DataFrame(records)


def primary_family(summary, contract):
    ids=contract['decisions']['uncertainty_and_trials']['value']['primary_test_ids'];pvalues={}
    for test_id in ids:
        factor,horizon,metric=test_id.split(':')
        row=summary.loc[summary.factor_id.eq(factor)&summary.horizon_id.eq(horizon)&summary.metric.eq(metric)&summary.window.eq('final_historical_review')]
        pvalues[test_id]=None if len(row)!=1 or row.iloc[0]['hac_status']!='computed' else float(row.iloc[0]['hac_p_value'])
    return {'family':'four_single_factor_primary_final_review','pvalues':pvalues,**holm_family(pvalues,ids)}


def secondary_family(deltas, contract):
    plan=make_plan(contract);window=plan['expected_windows']['final_historical_review'];u=contract['decisions']['uncertainty_and_trials']['value'];results={};records=[]
    for factor in contract['decisions']['multi_factor_setup']['value']['factor_ids']:
        block=deltas.loc[deltas.single_factor.eq(factor)&deltas.horizon_id.eq('1m')].copy()
        block['period_id']=block.period_id.astype(str)
        for metric in ['delta_rank_ic','delta_gross_spread']:
            values=block.set_index('period_id')[metric]
            result=summarize_series(values,window,lag=u['primary_1m_HAC_Bartlett_lag'],minimum_periods=u['minimum_periods'],horizon_months=1)
            name=f'blend-minus-{factor}:1m:{metric}'
            results[name]=result.get('hac_p_value') if result['hac_status']=='computed' else None
            records.append({'test_id':name,**result})
    return {'family':'secondary_blend_common_sample_final_review','pvalues':results,
            **holm_family(results,plan['secondary_blend_test_ids'])},pd.DataFrame(records)


def rolling_fixed_review(panel, labels, contract):
    """Report earlier history and real interval purge; fixed factors are never re-fitted."""
    windows=expected_windows(contract);all_periods=windows['all'];validation_end=max(windows['validation'])
    rows=[]
    for year in sorted({int(p[:4]) for p in all_periods if p<=validation_end}):
        test=[p for p in all_periods if p.startswith(str(year))]
        past=[p for p in all_periods if p<min(test)]
        if len(past)<60:continue
        test_labels=labels.loc[labels.period_id.astype(str).isin(test)]
        boundary=None if test_labels.empty else test_labels.expected_entry_at.min()
        prior=labels.loc[labels.period_id.astype(str).isin(past)]
        usable=prior.iloc[:0] if boundary is None else purge_before(prior,boundary)
        for factor,block in panel.loc[panel.horizon_id.eq('1m')].groupby('factor_id'):
            prior_score_months=block.loc[block.period_id.isin(past)&block.score_batch_status.eq('scores_present'),'period_id'].nunique()
            rows.append({'factor_id':factor,'test_year':year,'expected_past_months':len(past),
                         'observed_past_score_months':prior_score_months,
                         'status':'fixed_recipe_review' if prior_score_months>=60 and boundary is not None else 'WAIT_history_or_label_plan',
                         'prior_label_rows':len(prior),'prior_rows_after_actual_interval_purge':len(usable),
                         'prior_valid_label_rows_after_purge':int(usable.label_status.eq('valid').sum()) if 'label_status' in usable else 0,
                         'cross_boundary_rows_removed':len(prior)-len(usable),
                         'test_entry_boundary':None if boundary is None else boundary.isoformat(),
                         'future_history_used':False,'fit_performed':False,'parameters_changed':False,
                         'selection_rule':'unchanged predeclared fixed recipe, prior records only; no final-block selection'})
    return pd.DataFrame(rows)


def add_drop_views(deltas, factors, delta_columns=None):
    columns=delta_columns or {'delta_rank_ic':'change_rank_ic','delta_gross_spread':'change_gross_spread'}
    views=[]
    for retained in factors:
        added=next(f for f in factors if f!=retained)
        block=deltas.loc[deltas.single_factor.eq(retained)].copy()
        if block.empty:continue
        add=block.copy();add['variant_id']='add_'+added+'_to_'+retained;add['operation']='add'
        drop=block.copy();drop['variant_id']='drop_'+added+'_retain_'+retained;drop['operation']='drop'
        for source,target in columns.items():
            add[target]=add[source];drop[target]=-drop[source]
        views.extend([add,drop])
    out=pd.concat(views,ignore_index=True) if views else pd.DataFrame()
    if not out.empty:
        out['cohort']='same both-factor-available pre-label sample'
        out['new_independent_hypothesis']=False
    return out


def evidence_and_decisions(panel, summary, family, contract):
    """Conservative research screening, never adoption or cost-after-trading qualification."""
    records=[]
    for factor in contract['decisions']['multi_factor_setup']['value']['factor_ids']:
        block=panel.loc[panel.factor_id.eq(factor)&panel.horizon_id.eq('1m')]
        final=summary.loc[summary.factor_id.eq(factor)&summary.horizon_id.eq('1m')&summary.window.eq('final_historical_review')]
        by_metric={row.metric:row for row in final.itertuples()}
        complete=all(metric in by_metric and by_metric[metric].hac_status=='computed' for metric in ['rank_ic','gross_spread'])
        if not complete:
            decision='insufficient';reason='complete final-period primary series or uncertainty unavailable'
        elif any(by_metric[metric].observed_mean<=0 for metric in ['rank_ic','gross_spread']):
            decision='reject';reason='current directional specification has nonpositive complete primary IC or gross spread; not a proof about all future regimes'
        else:
            decision='continue';reason='positive historical primary estimates warrant continued research only; stability, coverage and selection bias still constrain use'
        # Annual means are descriptive; missing/negative years are exposed, never optimized away.
        annual=summary.loc[summary.factor_id.eq(factor)&summary.horizon_id.eq('1m')&summary.window.str.startswith('year_')]
        negative=annual.loc[annual.observed_mean.notna()&annual.observed_mean.le(0)]
        record={'factor_id':factor,'decision':decision,'reason':reason,'input_binding':'PASS',
                'expected_score_months':len(block),'score_missing_batches':int(block.score_batch_status.eq('missing_expected_batch').sum()),
                'ic_defined_months':int(block.ic_status.eq('computed').sum()),'spread_defined_months':int(block.spread_status.eq('computed').sum()),
                'annual_nonpositive_metric_rows':len(negative),'primary_family_status':family['status'],
                'industry_status':'WAIT_not_implemented_or_no_accepted_exposures','size_status':'WAIT_not_implemented_or_no_accepted_class_cap',
                'net_cost_capacity_status':'WAIT_no_accepted_execution_cost_capacity_pipeline',
                'known_history':'OSAP history observed; not strictly unseen OOS','adoption':'NOT_APPROVED',
                'whole_Nasdaq_coverage_claim':bool(contract.get('coverage_claim',{}).get('whole_Nasdaq_coverage_proven',False))}
        for metric in ['rank_ic','gross_spread']:
            row=by_metric.get(metric)
            record['final_'+metric+'_mean']=None if row is None or pd.isna(row.observed_mean) else float(row.observed_mean)
            name=f'{factor}:1m:{metric}'
            record['adjusted_'+metric+'_p']=family.get('adjusted_p',{}).get(name) if family.get('adjusted_p') else None
        records.append(record)
    return pd.DataFrame(records)


def record_attempt(output, contract_path, variant, decision, failure=None):
    c=json.loads(Path(contract_path).read_text())
    append_trial(output/'trial_log.jsonl',{'trial_id':output.name+':'+variant,'trial_type':'research',
        'timestamp':datetime.now(timezone.utc).isoformat(),'hypothesis':'predeclared first-pair research; '+variant,
        'config_sha256':digest(Path(contract_path)),'data_version':c.get('input_snapshots'),
        'code_sha256':digest(Path(__file__)),'prior_exposure':'published OSAP histories observed',
        'changed_fields':{'variant':variant,'no_new_fitting':True},'result_paths':[str(output)],
        'decision':decision,'failure_reason':failure})


def run(contract_path, output, *, plan_only=False):
    contract_path=Path(contract_path);output=Path(output)
    if not output.resolve().is_relative_to(ROOT.resolve()):raise ValueError('output must remain in research framework')
    contract=json.loads(contract_path.read_text());plan=make_plan(contract)
    admission=inspect_contract(contract_path)
    if contract.get('runner_plan') != plan:
        admission['formal_research_allowed']=False;admission['status']='WAIT'
        admission['reasons'].append('runner_plan_not_pre_registered_in_exact_contract')
    runner_ref=contract['immutable_references'].get('research_runner_implementation')
    if runner_ref is None or runner_ref['sha256']!=digest(Path(__file__)):
        admission['formal_research_allowed']=False;admission['status']='WAIT'
        admission['reasons'].append('runner_version_not_bound_to_execution_contract')
    output.mkdir(parents=True,exist_ok=False)
    write_json(output/'registered_plan.json',plan)
    state={'mode':'plan_only' if plan_only else 'execute','analysis_executed':False,
           'contract_path':str(contract_path.resolve()),'contract_sha256':digest(contract_path),
           'runner_sha256':digest(Path(__file__)),'admission':admission,
           'status':'PLAN_ONLY' if plan_only else 'WAIT_DATA','started_at':datetime.now(timezone.utc).isoformat()}
    write_json(output/'run_status.json',state)
    if plan_only or not admission['formal_research_allowed']:
        if not plan_only:record_attempt(output,contract_path,'base','blocked_before_input_load',admission['reasons'])
        (output/'README.md').write_text('本次仅生成预登记计划与缺口状态，没有成绩表、IC、分组、HAC或正式研究结论。\n'+
                                       '\n'.join('- '+reason for reason in admission['reasons'])+'\n')
        return state
    try:
        state['status']='RUNNING';state['current_attempt']='single_fixed_recipe';write_json(output/'run_status.json',state)
        c,scores,labels,eligible,schedule=load_bound_inputs(contract_path)
        rules=c['decisions']['evaluation_rules']['value'];setup=c['decisions']['multi_factor_setup']['value'];factors=setup['factor_ids']
        metrics,groups=_evaluate_verified_frames(scores,labels,eligible,rules,contract_path,schedule)
        panel=calendar_metric_panel(metrics,c,factors);summary=summarize_panel(panel,c);family=primary_family(summary,c)
        panel.to_csv(output/'single_per_period.csv',index=False);groups.to_csv(output/'single_group_detail.csv',index=False)
        summary.to_csv(output/'period_and_annual_summary.csv',index=False);write_json(output/'primary_family.json',family)
        record_attempt(output,contract_path,'single_fixed_recipe','computed_not_adopted')
        sensitivity=[]
        for lag in c['decisions']['uncertainty_and_trials']['value']['sensitivity_lags']:
            state['current_attempt']='primary_HAC_lag_'+str(lag);write_json(output/'run_status.json',state)
            view=summarize_panel(panel,c,sensitivity_lag=lag);view['variant_id']='primary_HAC_lag_'+str(lag);sensitivity.append(view)
            record_attempt(output,contract_path,'primary_HAC_lag_'+str(lag),'derived_summary_same_metrics')
        pd.concat(sensitivity,ignore_index=True).to_csv(output/'primary_HAC_sensitivity.csv',index=False)
        rolling_fixed_review(panel,labels,c).to_csv(output/'rolling_fixed_recipe_review.csv',index=False)
        state['current_attempt']='common_equal_blend';write_json(output/'run_status.json',state)
        common,common_groups,deltas,availability=_common_verified_frames(scores,labels,eligible,factors,setup['weights'],rules,contract_path,schedule)
        common_ids=factors+['blend:'+'+'.join(factors)]
        common_panel=calendar_metric_panel(common,c,common_ids)
        represented_periods=set(availability.period_id.astype(str))
        empty_cohort=common_panel.period_id.isin(represented_periods)&common_panel.n_scored.fillna(0).eq(0)
        common_panel.loc[empty_cohort,'score_batch_status']='no_complete_common_scores'
        common_summary=summarize_panel(common_panel,c)
        secondary,secondary_summary=secondary_family(deltas,c)
        common_panel.to_csv(output/'common_sample_per_period.csv',index=False);common_groups.to_csv(output/'common_group_detail.csv',index=False)
        common_summary.to_csv(output/'common_sample_summary.csv',index=False);availability.to_csv(output/'common_input_availability.csv',index=False)
        deltas.to_csv(output/'common_sample_deltas.csv',index=False);add_drop_views(deltas,factors).to_csv(output/'fixed_cohort_add_drop.csv',index=False)
        secondary_summary.to_csv(output/'secondary_family_summary.csv',index=False);write_json(output/'secondary_blend_family.json',secondary)
        record_attempt(output,contract_path,'common_equal_blend','computed_common_sample_no_weight_fitting')
        evidence=evidence_and_decisions(panel,summary,family,c);evidence.to_csv(output/'factor_evidence_and_decision.csv',index=False)
        (output/'REPORT.md').write_text(render_report(evidence,state,c))
        state.update(status='COMPUTED_RESEARCH_NOT_ADOPTION',analysis_executed=True,current_attempt=None)
    except Exception as error:
        state.update(status='FAILED',failure=type(error).__name__+': '+str(error))
        record_attempt(output,contract_path,'failed_'+str(state['current_attempt']),'failed_retained',state['failure'])
        (output/'failure_traceback.txt').write_text(traceback.format_exc())
        write_json(output/'run_status.json',state)
        raise
    write_json(output/'run_status.json',state)
    files={p.name:digest(p) for p in output.iterdir() if p.is_file()}
    write_json(output/'output_manifest.json',{'contract_sha256':digest(contract_path),'runner_sha256':digest(Path(__file__)),
                                            'input_refs':contract['input_snapshots'],'files':files,
                                            'production_export_allowed':False,'registered_views_are_not_independent_trials':True})
    return state


def render_report(evidence,state,contract):
    lines=['# 因子研究报告','', '该报告仅使用绑定输入；这是历史研究，不能据毛指标声称成本后可交易。',
           '', '| 因子 | 研究结论 | 依据 | IC有效月 | 组差有效月 |', '|---|---|---|---:|---:|']
    for row in evidence.itertuples():lines.append(f'| {row.factor_id} | {row.decision} | {row.reason} | {row.ic_defined_months} | {row.spread_defined_months} |')
    lines+=['','行业、规模和成本/容量仍WAIT；全年/分期表保留负向与未定义期，年度统计为描述，未达到36期不做HAC推断。',
            '固定配方滚动回顾没有新拟合或最终期选择；add/drop保留同一共同样本，不能当新独立假设。',
            '四项主检验只在预登记最终历史复核段校正；融合增量为独立次级家族，不声称校正全部OSAP发现。',
            '完整Nasdaq覆盖只能沿用接受批次的真实覆盖声明，当前合同未证明全覆盖时本报告不能升级该声明。',
            '', '合同SHA256：'+state['contract_sha256'], '代码SHA256：'+state['runner_sha256']]
    return '\n'.join(lines)+'\n'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--contract',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--plan-only',action='store_true');args=parser.parse_args()
    state=run(args.contract,args.output,plan_only=args.plan_only)
    print(json.dumps({k:state[k] for k in ['status','analysis_executed','mode']},ensure_ascii=False))
    raise SystemExit(0 if args.plan_only or state['analysis_executed'] else 2)
