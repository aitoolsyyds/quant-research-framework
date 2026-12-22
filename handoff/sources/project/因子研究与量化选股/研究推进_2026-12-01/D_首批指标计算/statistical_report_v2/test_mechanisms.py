"""Artificial mechanism checks only; never load real C result/state data."""
import hashlib
import json
import math
from pathlib import Path
import sys
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
import report as r

checks=[]
def check(name,ok,**evidence):checks.append(dict(check=name,passed=bool(ok),**evidence))
def rejects(name,call):
    try:call()
    except ValueError:check(name,True)
    else:check(name,False)

contract,rules,plan=r.frozen_plan();a=r.arithmetic_module();cfg=contract['rules']
n=125;ids=[f'SHARADAR:{i+1}' for i in range(n)]
single=pd.DataFrame(dict(period_id='201001',security_id=ids,factor_id='Mom12m',score=np.arange(1,n+1)/n))
scores=pd.concat([single,single.assign(factor_id='AssetGrowth',score=np.arange(n,0,-1)/n)],ignore_index=True)
pool=single[r.KEY]
labels=pd.DataFrame([dict(period_id='201001',security_id=s,horizon_id=h,forward_return=i/1000-.05,label_status='valid',return_unit='decimal',signal_available_at='2010-01-29T21:00:01Z',entry_at='2010-02-01T14:30:00Z',exit_at='2010-08-02T13:30:00Z',expected_entry_at='2010-02-01T14:30:00Z',expected_exit_at='2010-08-02T13:30:00Z',label_as_of='2011-01-01T00:00:00Z') for h in ['1m','3m','6m'] for i,s in enumerate(ids)])
labels=labels[a.LABEL_COLUMNS]
status=labels[r.KEY+['horizon_id']].assign(missing_reason='',entry_zero_volume=False,exit_zero_volume=False)

m,g,formed=r.metrics_for(a,scores,labels,pool,cfg,period='201001',factor_ids=r.FACTORS)
check('artificial_rank_ic_sign',np.allclose(m.loc[m.factor_id.eq('Mom12m'),'rank_ic'],1) and np.allclose(m.loc[m.factor_id.eq('AssetGrowth'),'rank_ic'],-1))
check('artificial_group_means',np.allclose(g.loc[g.factor_id.eq('Mom12m')&g.group.eq(1),'gross_return'],np.mean(np.arange(25)/1000-.05)))
check('artificial_spread',np.allclose(m.loc[m.factor_id.eq('Mom12m'),'gross_spread'],.1))
# Tie only crosses group boundary; it cannot alone disable RankIC.
tied=scores.copy();mask=tied.factor_id.eq('Mom12m')&tied.security_id.eq(ids[25]);tied.loc[mask,'score']=25/n
mt,_,_=r.metrics_for(a,tied,labels,pool,cfg,period='201001',factor_ids=r.FACTORS)
check('tie_disables_spread_not_ic',mt.loc[mt.factor_id.eq('Mom12m'),'spread_status'].eq('tie_split').all() and mt.loc[mt.factor_id.eq('Mom12m'),'ic_status'].eq('computed').all())
constant=labels.assign(forward_return=.01)
mc,_,_=r.metrics_for(a,scores,constant,pool,cfg,period='201001',factor_ids=r.FACTORS)
check('constant_label_disables_ic_only',mc.ic_status.eq('constant_input').all() and mc.spread_status.eq('computed').all())
few=scores.loc[scores.security_id.isin(ids[:99])]
mf,_,_=r.metrics_for(a,few,labels,pool,cfg,period='201001',factor_ids=r.FACTORS)
check('frozen_min_100_scores',mf.ic_status.eq('insufficient_coverage').all() and mf.rank_ic.isna().all())
# Same sufficiently large cohort with many missing outcomes, no score deletion.
missing=labels.copy();mask=missing.security_id.isin(ids[:30]);missing.loc[mask,['forward_return','label_status']]=[np.nan,'missing_quote']
mm,_,_=r.metrics_for(a,scores,missing,pool,cfg,period='201001',factor_ids=r.FACTORS)
check('coverage_gate_preserves_scores',mm.n_scored.eq(n).all() and mm.n_paired.eq(95).all() and mm.ic_status.eq('insufficient_coverage').all())
common,scale=r.common_scores(scores.loc[~(scores.factor_id.eq('AssetGrowth')&scores.security_id.eq(ids[24]))])
check('common_selected_before_labels',len(common)==(n-1)*3 and not common.security_id.eq(ids[24]).any())
projected=common.loc[common.factor_id.eq('Mom12m')].set_index('security_id').score
check('common_keeps_full_pool_projection',projected.at[ids[25]]==26/n)
blend=common.loc[common.factor_id.eq(r.BLEND)].set_index('security_id').score
check('blend_coefficients_fixed',np.allclose(blend,(n+1)/(2*n)))
check('score_scale_disclosed',set(scale.columns)=={'period_id','factor_id','count','mean','std','min','max'} and len(scale)==3)
rejects('common_rejects_outcomes',lambda:r.common_scores(scores.assign(forward_return=1)))
# Explicit zero flags only affect copied labels, not scores or actual outcomes.
zs=status.copy();zs.loc[zs.security_id.eq(ids[-1]),'exit_zero_volume']=True
old_labels=labels.copy(deep=True);old_scores=scores.copy(deep=True)
zero,zflags=r.zero_volume_labels(labels,zs)
check('zero_volume_keeps_label_keys',len(zero)==len(labels) and zero[r.KEY+['horizon_id']].equals(labels[r.KEY+['horizon_id']]))
check('zero_volume_masks_only_derived_labels',zero.loc[zero.security_id.eq(ids[-1]),'forward_return'].isna().all() and zflags.zero_volume_excluded.sum()==3)
check('original_labels_scores_immutable',old_labels.equals(labels) and old_scores.equals(scores))
unknown=status.copy();unknown['exit_zero_volume']=pd.Series([None]*len(unknown))
zu,uf=r.zero_volume_labels(labels,unknown)
check('unknown_volume_not_imputed_zero',zu.equals(labels) and uf.volume_flag_unknown.all())
# Tail assumptions isolated from original labels and metrics.
tail=labels.copy();affected=tail.security_id.eq(ids[-1]);tail.loc[affected,'label_status']='action_unresolved';tail.loc[affected,'forward_return']=np.nan
_,_,tailformed=r.metrics_for(a,scores,tail,pool,cfg,period='201001',factor_ids=r.FACTORS)
diag,scenario=r.group_diagnostics(tailformed,tail,status,cfg)
check('tail_missing_group_coverage',diag.loc[diag.factor_id.eq('Mom12m')&diag.group.eq(5),'labeled_count'].eq(24).all())
check('tail_assumption_only',scenario.assigned_missing_rows.eq(1).all() and scenario.scenario.eq('ASSUMPTION_ONLY_MINUS_ONE_UNRESOLVED_TAILS').all() and tail.loc[affected,'forward_return'].isna().all())
independent_top=(sum(np.arange(100,124)/1000-.05)-1)/25
check('tail_scenario_independent_arithmetic',np.allclose(scenario.loc[scenario.factor_id.eq('Mom12m'),'Q5_scenario_mean'],independent_top))
# A wholly empty availability intersection must preserve expected metric records.
empty=scores.iloc[:0]
me,_,_=r.metrics_for(a,empty,labels,pool,cfg,period='201001',factor_ids=r.FACTORS+[r.BLEND])
check('empty_common_keeps_expected_calendar_batches',len(me)==9 and me.rank_ic.isna().all())
# Purge is based on actual planned interval, including equality at next entry.
pl=labels.head(3).copy();pl['expected_exit_at']=['2010-05-03T13:30:00Z','2010-06-01T13:30:00Z','2010-07-01T13:30:00Z']
pp,mask=r.purge_labels(pl,pd.Timestamp('2010-06-01T13:30:00Z'))
check('purge_exact_boundary_and_after',mask.tolist()==[False,True,True] and pp.forward_return.notna().tolist()==[True,False,False] and len(pp)==3)
for state in [{},{'status':'RUNNING'},{'status':'FAILED_RETAINED'}]:
    rejects('C_terminal_guard:'+str(state.get('status')),lambda:r.require_completed_state(state,plan,'fake_contract_hash'))
rejects('C_terminal_binding_guard',lambda:r.require_completed_state(dict(status='COMPLETED_FROZEN_RESEARCH',contract_sha256='wrong',implementation_sha256='wrong'),plan,'correct'))
# HAC is run through existing .venv, same pure kernel, no new dependency installation.
periods=pd.period_range('2010-01',periods=48,freq='M').strftime('%Y%m').tolist()
values=np.sin(np.arange(48)*.7)*.03+.002*np.cos(np.arange(48)*1.9)+.007
job=dict(id='positive',values=dict(zip(periods,values)),expected=periods,lag=3,minimum_periods=36,horizon_months=1)
mirror={**job,'id':'negative','values':dict(zip(periods,-values))}
gap={**job,'id':'gap','values':{p:v for p,v in zip(periods,values) if p!=periods[17]}}
short={**job,'id':'short','expected':periods[:35]}
diagnostic={**job,'id':'h6','horizon_months':6,'lag':12}
req=dict(jobs=[job,mirror,gap,short,diagnostic],families=[dict(id='complete',test_ids=['a','b','c','d'],jobs={'a':'positive','b':'negative','c':'positive','d':'negative'}),dict(id='missing_member',test_ids=['a','b','c','d'],jobs={'a':'positive','b':'negative','c':'positive','d':'gap'})])
result=r.backend(req);positive=result['results']['positive'];negative=result['results']['negative']
residual=values-values.mean();nobs=len(values)
sandwich=np.dot(residual,residual)+sum(2*(1-k/4)*np.dot(residual[k:],residual[:-k]) for k in range(1,4))
se=math.sqrt(sandwich/(nobs*nobs))
check('HAC_independent_Bartlett_SE',abs(positive['standard_error']-se)<1e-12,expected=se,actual=positive['standard_error'])
check('HAC_two_sided_normal',abs(positive['p_value']-math.erfc(abs(values.mean()/se)/math.sqrt(2)))<1e-12)
check('HAC_sign_mirror_same_two_sided_p',abs(positive['p_value']-negative['p_value'])<1e-12 and positive['t_stat']*negative['t_stat']<0)
check('missing_month_not_compressed',result['results']['gap']['status']=='WAIT_missing_metric_periods')
check('minimum_36_not_bypassed',result['results']['short']['status']=='insufficient_periods')
check('diagnostic_h6_lag12',result['results']['h6']['lag']==12)
check('Holm_fixed_four',len(result['families']['complete']['adjusted_p'])==4 and abs(result['families']['complete']['adjusted_p']['a']-min(1,4*positive['p_value']))<1e-12)
check('Holm_missing_member_keeps_family',result['families']['missing_member']['status']=='WAIT_undefined_family_member' and result['families']['missing_member']['adjusted_p'] is None)
# No missing calendar is converted to zero even in descriptive records.
jobs=[];records=[];r.add_summary(jobs,records,'gap',pd.Series(gap['values']),periods,3,1,dict(view='single',factor_id='Mom12m',horizon_id='1m',window='all',metric='rank_ic',lag=3))
check('descriptive_gap_disclosed',records[0]['defined_periods']==47 and records[0]['missing_periods']==1 and jobs[0]['values'][periods[17]] is None)
check('frozen_primary_four_secondary_four',len(plan['inference']['primary_tests'])==len(plan['inference']['secondary_tests'])==4)
# Integrate all fixed calendar summaries/families on artificial final-block panels.
artificial=[]
final_periods=plan['expected_windows']['final_historical_review']
for i,period in enumerate(final_periods):
    for view,factors in [('single',r.FACTORS),('common',r.FACTORS+[r.BLEND])]:
        for fidx,factor in enumerate(factors):
            for horizon in ['1m','3m','6m']:
                extra=(.004+np.sin(i*1.1)*.003) if factor==r.BLEND else fidx*.001
                artificial.append(dict(view=view,period_id=period,factor_id=factor,horizon_id=horizon,
                    n_scored=125,rank_ic=.012+np.sin(i*.7)*.025+extra,gross_spread=.002+np.cos(i*.9)*.008+extra,
                    ic_status='computed',spread_status='computed',score_batch_status='scores_present'))
ap=pd.DataFrame(artificial);deltas=r.increment_panel(ap)
request,rows=r.summary_jobs(ap,deltas,pd.DataFrame(),plan)
stat=r.backend(request)
summary=pd.DataFrame([{**row,**{'hac_'+k:v for k,v in stat['results'][row['id']].items()}} for row in rows])
check('integrated_primary_four_final_only',len(stat['families']['primary']['pvalues'])==4 and stat['families']['primary']['status']=='computed' and all('final_historical_review' in v for v in request['families'][0]['jobs'].values()))
check('integrated_secondary_separate_four',set(stat['families'])=={'primary','secondary'} and len(stat['families']['secondary']['pvalues'])==4)
check('diagnostic_lags_fixed_through_summary',set(summary.loc[summary.horizon_id.eq('3m'),'lag'])=={6} and set(summary.loc[summary.horizon_id.eq('6m'),'lag'])=={12} and set(summary.loc[summary.horizon_id.eq('1m'),'lag'])=={1,3,6})
check('yearly_12_months_no_inference',summary.loc[summary.window.eq('year_2022'),'expected_periods'].eq(12).all() and summary.loc[summary.window.eq('year_2022'),'hac_status'].eq('insufficient_periods').all())
check('missing_development_not_compressed',summary.loc[summary.window.eq('development'),'expected_periods'].eq(96).all() and summary.loc[summary.window.eq('development'),'defined_periods'].eq(0).all())
import tempfile
with tempfile.TemporaryDirectory(prefix='artificial_mechanism_',dir=r.HERE) as tmp:
    r.write_draft(Path(tmp),summary,stat['families'],diag,plan)
    draft=(Path(tmp)/'REPORT_DRAFT.md').read_text()
    check('draft_unpublished_and_prior_exposure', 'DRAFT_CONTROLLER_REVIEW_ONLY' in draft and '不能宣称完全未见样本外' in draft and 'PIT' not in draft)
# Rolling audit is deterministic and never selects on the final block.
month_meta={}
for period in plan['expected_windows']['all']:
    entry=pd.Timestamp(str(pd.Period(period,freq='M').start_time.date()),tz='UTC')
    month_meta[period]=dict(entry_boundary=entry,score_counts=dict(Mom12m=125,AssetGrowth=125),horizon_counts={h:dict(rows=2,valid_rows=1,exit_at=entry+pd.DateOffset(months=int(h[:-1]))) for h in ['1m','3m','6m']})
rolling=r.rolling_rows(month_meta,plan)
check('rolling_past_only_min60_no_final_selection',rolling.test_year.min()==2015 and rolling.test_year.max()==2021 and rolling.expected_past_months.ge(60).all() and not rolling.fit_performed.any() and not rolling.final_block_used_for_selection.any())
receipt=dict(status='PASS' if all(x['passed'] for x in checks) else 'ISSUES',scope='explicit artificial mechanism checks; no real C results opened',checks=len(checks),passed=sum(x['passed'] for x in checks),details=checks,
    frozen_plan_sha256=r.digest(r.HERE/'frozen_report_plan.json'),code={f.name:r.digest(f) for f in r.HERE.glob('*.py')},existing_statistics_environment=str(r.BACKEND),new_dependencies_installed=False,real_outcomes_read=False)
r.dump(r.HERE/'mechanism_checks.json',receipt)
print(json.dumps({k:receipt[k] for k in ['status','checks','passed','real_outcomes_read']},ensure_ascii=False))
for x in checks:
    if not x['passed']:print(json.dumps(x,ensure_ascii=False))
raise SystemExit(0 if all(x['passed'] for x in checks) else 1)
