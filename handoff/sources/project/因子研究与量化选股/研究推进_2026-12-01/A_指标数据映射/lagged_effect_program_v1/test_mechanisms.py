"""Artificial mechanisms only. Never loads real features or realized label payloads."""
import copy
import json
from pathlib import Path
import sys
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
from bindings import HERE,DRAFT,read,program_code,authorize
from engine import C,KEY,Membership,project_scores,evaluate_month,purged_labels,summary_request
from program import backend

checks={}
def check(name,ok):
    checks[name]=bool(ok)
    if not ok:raise AssertionError(name)
def expect_error(name,call):
    try:call()
    except (ValueError,AssertionError):check(name,True)
    else:raise AssertionError(name)


def fixtures(period,plan,shift=False):
    ids=[f'FIXTURE:{i:03}' for i in range(150)]
    pool=pd.DataFrame({'period_id':period,'security_id':ids,'venue_has_paired_history_events':[i%3!=0 for i in range(150)]})
    features=[]
    clock=(pd.Timestamp(period+'01',tz='UTC')+pd.offsets.MonthEnd(0)).replace(hour=21)+pd.Timedelta(seconds=1)
    entry=(clock+pd.offsets.MonthBegin(1)).normalize()+pd.Timedelta(hours=14,minutes=30)
    labels=[];status=[]
    for unit in plan['unique_hypotheses']:
        for sid in unit['source_ids']:
            for i,key in enumerate(ids):
                rank=(149 if i==119 else 119 if i==149 else i) if shift else i
                score=(rank+1)/150
                features.append({'period_id':period,'security_id':key,'source_id':sid,'score':score,'raw_value':score*unit['direction'],
                                 'oriented_value':score,'direction':unit['direction'],'signal_available_at':clock,
                                 'snapshot_id':'ARTIFICIAL_FIXTURE_NOT_MARKET_DATA','exclusion_reason':''})
    for horizon in plan['rules']['horizon_ids']:
        exit=entry+pd.DateOffset(months=int(horizon[:-1]))
        for i,key in enumerate(ids):
            labels.append({'period_id':period,'security_id':key,'horizon_id':horizon,'forward_return':(i+1)/1000,
                           'label_status':'valid','return_unit':'decimal','signal_available_at':clock,
                           'entry_at':entry,'exit_at':exit,'expected_entry_at':entry,'expected_exit_at':exit,
                           'label_as_of':pd.Timestamp('2020-01-01',tz='UTC')})
            status.append({'period_id':period,'security_id':key,'horizon_id':horizon,'missing_reason':'',
                           'entry_zero_volume':i==149 and horizon=='1m',
                           'exit_zero_volume':None if i==148 and horizon=='3m' else False})
    return pd.DataFrame(features),pd.DataFrame(labels),pd.DataFrame(status),pool


def main():
    plan=read(HERE/'plan.json');tracker=Membership();all_metrics=[];trace=[]
    for period,shift in [('201001',False),('201002',True),('201003',True)]:
        f,l,s,p=fixtures(period,plan,shift);scores,provenance=project_scores(f,plan)
        result=evaluate_month(scores,l,s,p,plan,tracker,period=period)
        m=result['metrics'];all_metrics.append(m)
        single=m.loc[m.view.eq('single')&m.horizon_id.eq('1m')]
        expected=np.nan if period=='201001' else 1/30 if period=='201002' else 0.
        ok=single.membership_change.isna().all() if period=='201001' else np.allclose(single.membership_change,expected)
        check('membership_'+period,ok)
        if period=='201001':
            check('generic_five_units_not_two',len(single)==5 and len(scores)==750 and len(provenance)==5)
            check('hand_rankIC_and_spread',np.allclose(single.rank_ic,1.) and np.allclose(single.gross_spread,.12))
            check('eligible_and_scored_baselines_hand_mean',np.allclose(single.eligible_baseline,.0755) and np.allclose(single.paired_baseline,.0755))
            vc=result['view_counts'];check('paired_subset_preserves_original_projection',len(scores)==750 and int(vc.loc[vc.view.eq('paired_history_single'),'score_rows'].iloc[0])==500)
            check('zero_view_keeps_all_score_rows',int(vc.loc[vc.view.eq('exclude_zero_single'),'score_rows'].iloc[0])==750 and int(vc.loc[vc.view.eq('exclude_zero_single'),'zero_label_masked'].iloc[0])==1)
            check('unknown_volume_flag_counted',int(vc.loc[vc.view.eq('exclude_zero_single'),'unknown_volume_flags'].iloc[0])==1)
            a=result['groups'].loc[result['groups'].view.eq('single'),'formed_count'].tolist()
            b=result['groups'].loc[result['groups'].view.eq('exclude_zero_single'),'formed_count'].tolist()
            check('group_membership_precedes_zero_label_mask',a==b)
        trace.append({'period_id':period,'expected_membership_change':None if pd.isna(expected) else expected,
                      'actual_single_unit_changes':single.membership_change.tolist()})
    f,l,s,p=fixtures('201001',plan);scores,_=project_scores(f,plan);unit=plan['unique_hypotheses'][0]['unit_id']
    ties=scores.copy();ties.loc[ties.factor_id.eq(unit)&ties.security_id.eq('FIXTURE:030'),'score']=.2
    tied=evaluate_month(ties,l,s,p,plan,Membership(),period='201001')['metrics']
    x=tied.loc[tied.view.eq('single')&tied.factor_id.eq(unit)&tied.horizon_id.eq('1m')].iloc[0]
    check('tie_blocks_spread_not_IC',x.ic_status=='computed' and x.spread_status=='tie_split' and pd.isna(x.gross_spread))
    weak=l.copy();mask=weak.horizon_id.eq('1m')&weak.security_id.isin([f'FIXTURE:{i:03}' for i in range(22)])
    weak.loc[mask,'label_status']='missing_quote';weak.loc[mask,'forward_return']=np.nan
    m=evaluate_month(scores,weak,s,p,plan,Membership(),period='201001')['metrics']
    x=m.loc[m.view.eq('single')&m.factor_id.eq(unit)&m.horizon_id.eq('1m')].iloc[0]
    check('undersized_group_blocks_spread_not_IC',x.ic_status=='computed' and x.spread_status=='undersized_group')
    missing=l.loc[~(l.security_id.eq('FIXTURE:149')&l.horizon_id.eq('1m'))]
    output=evaluate_month(scores,missing,s,p,plan,Membership(),period='201001')
    check('missing_future_record_does_not_delete_score',output['metrics'].loc[output['metrics'].view.eq('single'),'n_scored'].eq(150).all() and len(scores)==750)
    constant=l.copy();constant['forward_return']=.02
    x=evaluate_month(scores,constant,s,p,plan,Membership(),period='201001')['metrics']
    x=x.loc[x.view.eq('single')&x.factor_id.eq(unit)&x.horizon_id.eq('1m')].iloc[0]
    check('constant_labels_IC_NA_spread_zero',x.ic_status=='constant_input' and x.spread_status=='computed' and np.isclose(x.gross_spread,0))
    tail=l.copy();select=tail.security_id.eq('FIXTURE:149')&tail.horizon_id.eq('1m')
    tail.loc[select,'label_status']='action_unresolved';tail.loc[select,'forward_return']=np.nan
    original=tail.copy(deep=True);st=evaluate_month(scores,tail,s,p,plan,Membership(),period='201001')
    stress=st['tail_assumptions'].loc[lambda d:d.view.eq('single')&d.factor_id.eq(unit)&d.horizon_id.eq('1m')].iloc[0]
    manual=(sum(i/1000 for i in range(121,150))-1)/30-np.mean(np.arange(1,31)/1000)
    check('tail_minus1_is_separate_assumption',np.isclose(stress.scenario_gross_spread,manual) and stress.assigned_missing_rows==1 and tail.equals(original))
    boundary=pd.Timestamp(l.expected_exit_at.iloc[0]);purged,removed=purged_labels(l,boundary)
    check('purge_includes_equal_boundary',removed.all() and purged.forward_return.isna().all() and l.forward_return.notna().all())
    earlier=l.copy();earlier.loc[earlier.horizon_id.eq('1m'),'expected_exit_at']=boundary-pd.Timedelta(seconds=1)
    _,removed=purged_labels(earlier,boundary)
    check('purge_keeps_strictly_earlier_exit',not removed.loc[earlier.horizon_id.eq('1m')].any())
    expect_error('alias_value_difference_rejected',lambda:project_scores(f.assign(score=np.where(f.source_id.eq('JKP153:ret_6_1'),.9,f.score)),plan))
    expect_error('outcome_column_in_scores_rejected',lambda:project_scores(f.assign(forward_return=0.),plan))
    no_pair=p.copy();no_pair['venue_has_paired_history_events']=False
    empty=evaluate_month(scores,l,s,no_pair,plan,Membership(),period='201001')
    check('empty_paired_view_retains_metric_schedule',len(empty['metrics'].loc[empty['metrics'].view.eq('paired_history_single')])==15)
    panel=pd.concat(all_metrics,ignore_index=True)
    request,identities=summary_request(panel,pd.DataFrame(),plan)
    check('fixed10_family_and_alias_one_hypothesis',len(request['families'][0]['test_ids'])==10 and len(request['families'][0]['jobs'])==10)
    check('full_month_calendar_not_compressed',all(len(j['expected']) in [48,96,192] for j in request['jobs']) and any(sum(v is not None for v in j['values'].values())==3 and len(j['expected'])==192 for j in request['jobs']))
    # Pure backend runs ONLY artificial arrays through the already approved code.
    expected=pd.period_range('2010-01',periods=48,freq='M').strftime('%Y%m').tolist()
    jobs=[];family_map={}
    for i,test in enumerate(plan['primary_tests']):
        jid='fixture'+str(i);family_map[test]=jid
        jobs.append({'id':jid,'values':{m:.02+.001*i+.01*(-1)**k for k,m in enumerate(expected)},'expected':expected,'lag':3,'minimum_periods':36,'horizon_months':1})
    breq={'jobs':jobs,'families':[{'id':'fixture10','test_ids':plan['primary_tests'],'jobs':family_map}]}
    ans=backend(breq)
    check('HAC_fixture_mean_and_complete48',np.isclose(ans['results']['fixture0']['mean'],.02) and ans['results']['fixture0']['n']==48)
    ps=ans['families']['fixture10']['pvalues'];ordered=sorted(ps,key=ps.get);manual={};previous=0.
    for i,name in enumerate(ordered):previous=max(previous,min(1.,(10-i)*ps[name]));manual[name]=previous
    adjusted=ans['families']['fixture10']['adjusted_p']
    check('Holm10_matches_hand_stepdown',all(np.isclose(adjusted[k],manual[k]) for k in manual))
    gap_request=copy.deepcopy(breq);gap_request['jobs'][0]['values'][expected[20]]=None
    wait=backend(gap_request)
    check('missing_month_no_HAC_compression',wait['results']['fixture0']['status']=='WAIT_missing_metric_periods')
    check('undefined_member_does_not_shrink_Holm',wait['families']['fixture10']['status']=='WAIT_undefined_family_member' and wait['families']['fixture10']['adjusted_p'] is None)
    short=copy.deepcopy(jobs[0]);short['expected']=expected[:35];short['values']={k:v for k,v in short['values'].items() if k in short['expected']}
    check('35_complete_months_not36',backend({'jobs':[short]})['results']['fixture0']['status']=='insufficient_periods')
    expect_error('no_freeze_blocks_before_real_inputs',lambda:authorize(None))
    expect_error('draft_is_not_formal_freeze',lambda:authorize(DRAFT))
    artifact={'status':'PASS_MECHANISMS_ONLY','fixture_kind':'ARTIFICIAL_NOT_REAL_RESEARCH','checks':checks,'passed':sum(checks.values()),'total':len(checks),
              'membership_trace':trace,'real_label_payloads_parsed':False,'real_effects_executed':False,'code':program_code()}
    # JSON diagnostics normalize first-period NaN explicitly.
    for row in artifact['membership_trace']:row['actual_single_unit_changes']=[None if pd.isna(x) else x for x in row['actual_single_unit_changes']]
    (HERE/'mechanism_checks.json').write_text(json.dumps(artifact,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
    (HERE/'summary_request_shape.json').write_text(json.dumps({'fixture_only':True,'jobs':len(request['jobs']),'families':request['families'],'job_identities':identities},ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'status':artifact['status'],'checks':len(checks),'real_effects_executed':False},ensure_ascii=False))


if __name__=='__main__':main()
