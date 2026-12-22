"""Contract-driven pure mechanisms. DataFrames in, metrics out; no source I/O."""
from pathlib import Path
import importlib.util
import json
import sys
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd

HERE=Path(__file__).resolve().parent
WORK=HERE.parents[1]
C_PATH=WORK/'C_程序规则/implementation_v2/kernels.py'
spec=importlib.util.spec_from_file_location('lagged_frozen_arithmetic',C_PATH)
C=importlib.util.module_from_spec(spec);spec.loader.exec_module(C)
KEY=['period_id','security_id'];LKEY=KEY+['horizon_id']


def require(ok,message):
    if not ok:raise ValueError(message)


def project_scores(features,plan):
    """Select one representative per unit, check aliases, retain existing ranks."""
    require(not any(x in features for x in ['forward_return','label_status','entry_wealth','exit_wealth']),'outcomes in score input')
    if 'label_join_performed' in features:require(not features.label_join_performed.any(),'features already joined to labels')
    require(not features.duplicated(KEY+['source_id']).any(),'duplicate source score key')
    parts=[];provenance=[]
    for unit in plan['unique_hypotheses']:
        sources=unit['source_ids'];selected=features.loc[features.source_id.eq(sources[0])].sort_values(KEY)
        require(not selected.empty,'unit representative absent: '+unit['unit_id'])
        for alias in sources[1:]:
            other=features.loc[features.source_id.eq(alias)].sort_values(KEY)
            require(selected[KEY].reset_index(drop=True).equals(other[KEY].reset_index(drop=True)),'alias keys differ')
            for field in ['score','raw_value','oriented_value']:
                if field in selected:require(np.allclose(selected[field],other[field],equal_nan=True),'alias values differ')
            for field in ['signal_available_at','snapshot_id','exclusion_reason']:
                if field in selected:require(selected[field].astype(str).tolist()==other[field].astype(str).tolist(),'alias metadata differs')
        require(selected.direction.eq(unit['direction']).all(),'direction differs from declared unit')
        parts.append(selected[KEY+['score']].assign(factor_id=unit['unit_id'])[C.SCORE_COLUMNS])
        provenance.append({'unit_id':unit['unit_id'],'source_ids':sources,'projected_from':sources[0],
                           'rows':len(selected),'score_projection':'unchanged full eligible-pool percentile;not reranked'})
    return C._scores(pd.concat(parts,ignore_index=True)),provenance


class Membership:
    """Previous calendar month's pre-label top set, independently for each view/unit."""
    def __init__(self):self.previous={}

    def advance(self,view,period,grouped,units,group_count):
        answer={}
        for unit in units:
            block=grouped.loc[grouped.factor_id.eq(unit)]
            active=block.loc[block.score.notna()]
            top=set(active.loc[active.group.eq(group_count),'security_id'])
            key=(view,unit);prior=self.previous.get(key)
            if prior is not None:require(pd.Period(period,freq='M')==pd.Period(prior[0],freq='M')+1,'membership calendar gap must be explicit')
            answer[unit]=np.nan if prior is None or not prior[1] or not top else len(top-prior[1])/len(top)
            self.previous[key]=(period,top if len(active) else None)
        return answer


def boolean_flags(series):
    values={True:True,False:False,'True':True,'False':False,'true':True,'false':False,'1':True,'0':False,'1.0':True,'0.0':False}
    result=series.map(lambda x:None if pd.isna(x) else values.get(x))
    require(not (series.notna()&result.isna()).any(),'unknown nonmissing zero-volume flag')
    return result.fillna(False).astype(bool),series.isna()


def zero_view(labels,status):
    require(not status.duplicated(LKEY).any(),'duplicate status key')
    z=labels[LKEY].merge(status[LKEY+['entry_zero_volume','exit_zero_volume']],on=LKEY,how='left',validate='one_to_one',indicator=True)
    require(z['_merge'].eq('both').all(),'status key missing')
    entry,eu=boolean_flags(z.entry_zero_volume);exit,xu=boolean_flags(z.exit_zero_volume)
    remove=labels.label_status.eq('valid').to_numpy()&(entry|exit).to_numpy()
    out=labels.copy();out.loc[remove,'forward_return']=np.nan;out.loc[remove,'label_status']='missing_quote'
    flags=z[LKEY].copy();flags['zero_volume_excluded']=remove;flags['volume_flag_unknown']=(eu|xu).to_numpy()
    return out,flags


def purged_labels(labels,boundary):
    t=pd.Timestamp(boundary);require(t.tzinfo is not None,'aware purge boundary required')
    remove=pd.to_datetime(labels.expected_exit_at,utc=True).ge(t)
    out=labels.copy();out.loc[remove,'label_status']='matured_missing';out.loc[remove,'forward_return']=np.nan
    return out,remove


def missing_diagnostics(grouped,labels,status,rules,*,units,period):
    details=[];scenarios=[]
    for factor in units:
        block=grouped.loc[grouped.factor_id.eq(factor)]
        for horizon in rules['horizon_ids']:
            tails={};attrition={};affected=0
            for q in range(1,rules['group_count']+1):
                members=block.loc[block.group.eq(q)]
                joined=members.merge(labels.loc[labels.horizon_id.eq(horizon)],on=KEY,how='left',validate='one_to_one')
                joined=joined.merge(status.loc[status.horizon_id.eq(horizon),KEY+['missing_reason']],on=KEY,how='left',validate='one_to_one')
                state=joined.label_status.fillna('missing_label_record');valid=state.eq('valid')
                terminal=state.isin(['action_unresolved','delisted_unresolved'])
                attrition[q]=1-valid.mean() if len(joined) else np.nan
                details.append({'period_id':period,'factor_id':factor,'horizon_id':horizon,'group':q,
                                'formed_count':len(joined),'labeled_count':int(valid.sum()),
                                'missing_status_counts':json.dumps(state.loc[~valid].value_counts().to_dict()),
                                'missing_reason_counts':json.dumps(joined.loc[~valid,'missing_reason'].fillna('missing_status_record').replace('','unspecified').value_counts().to_dict()),
                                'terminal_action_missing':int(terminal.sum())})
                if q in [1,rules['group_count']]:
                    value=joined.forward_return.copy();value.loc[terminal]=-1.;affected+=int(terminal.sum())
                    tails[q]=value.mean() if value.notna().sum()>=rules['min_group_labels'] else np.nan
            scenarios.append({'period_id':period,'factor_id':factor,'horizon_id':horizon,
                              'scenario':'ASSUMPTION_ONLY_MINUS_ONE_UNRESOLVED_TAILS','assigned_missing_rows':affected,
                              'scenario_gross_spread':tails[rules['group_count']]-tails[1] if affected else np.nan,
                              'Q5_minus_Q1_missing_rate':attrition[rules['group_count']]-attrition[1],
                              'tie_split':bool(block.tie_split.any()),'constant_score':bool(block.constant_score.any()),
                              'scope':'separate assumed stress,not actual label/confidence bound/IC/inference'})
    return pd.DataFrame(details),pd.DataFrame(scenarios)


def evaluate_month(scores,labels,status,pool,plan,tracker,*,period,boundary=None,window=None):
    """Grouping precedes outcomes. Cross-month state is owned by caller,not C's local loop."""
    rules=plan['rules'];units=[u['unit_id'] for u in plan['unique_hypotheses']]
    labels=C.validate_labels(labels[C.LABEL_COLUMNS],rules['horizon_ids'])
    scores=C._scores(scores)
    require(scores.period_id.eq(period).all() and labels.period_id.eq(period).all(),'period mismatch')
    require(not pool.duplicated(KEY).any(),'pool duplicate')
    schedule=pd.DataFrame({'period_id':[period]*len(units),'factor_id':units})
    frames=[];group_frames=[];diagnostics=[];scenarios=[];purged=[];purge_counts=[];view_counts=[]
    for view in plan['views']:
        ve=pool.copy();vs=scores.copy();vl=labels.copy();ds=status.copy()
        unknown=0;zero_removed=0
        if view=='paired_history_single':
            require(pool.venue_has_paired_history_events.notna().all(),'paired flag missing')
            ve=pool.loc[pool.venue_has_paired_history_events.eq(True)].copy()
            vs=vs.merge(ve[KEY],on=KEY,how='inner',validate='many_to_one')
        elif view=='exclude_zero_single':
            vl,flags=zero_view(vl,ds);unknown=int(flags.volume_flag_unknown.sum());zero_removed=int(flags.zero_volume_excluded.sum())
            ds=ds.merge(flags[LKEY+['zero_volume_excluded']],on=LKEY,validate='one_to_one')
            ds.loc[ds.zero_volume_excluded,'missing_reason']='predeclared_zero_volume_entry_or_exit_quote'
        elif view!='single':raise ValueError('undeclared view')
        grouped=C.form_groups(vs,rules['group_count'],rules['tie_policy'])
        membership=tracker.advance(view,period,grouped,units,rules['group_count'])
        m,g=C.evaluate_arithmetic(vs,vl,ve[KEY],rules,None,schedule)
        m['membership_change']=m.factor_id.map(membership)
        m['view']=view;g['view']=view;frames.append(m);group_frames.append(g)
        diag,stress=missing_diagnostics(grouped,vl,ds,rules,units=units,period=period);diag['view']=view;stress['view']=view
        diagnostics.append(diag);scenarios.append(stress)
        view_counts.append({'period_id':period,'view':view,'eligible':len(ve),'score_rows':len(vs),
                            'original_labels_preserved':len(vl),'zero_label_masked':zero_removed,'unknown_volume_flags':unknown})
        if boundary is not None:
            pl,removed=purged_labels(vl,boundary)
            pm,_=C.evaluate_arithmetic(vs,pl,ve[KEY],rules,None,schedule)
            pm['membership_change']=pm.factor_id.map(membership);pm['view']=view;pm['window']=window;purged.append(pm)
            for h in rules['horizon_ids']:
                take=vl.horizon_id.eq(h)
                purge_counts.append({'period_id':period,'view':view,'window':window,'horizon_id':h,'labels':int(take.sum()),
                                     'crossing_labels':int((take&removed).sum()),'previously_valid_crossing':int((take&removed&vl.label_status.eq('valid')).sum()),'boundary':str(boundary)})
    return {'metrics':pd.concat(frames,ignore_index=True),'groups':pd.concat(group_frames,ignore_index=True),
            'diagnostics':pd.concat(diagnostics,ignore_index=True),'tail_assumptions':pd.concat(scenarios,ignore_index=True),
            'purged':pd.concat(purged,ignore_index=True) if purged else pd.DataFrame(),
            'purge_counts':pd.DataFrame(purge_counts),'view_counts':pd.DataFrame(view_counts)}


def summary_request(metrics,purged,plan):
    jobs=[];descriptions=[];family_jobs={}
    blocks={'full':[plan['expected_months'][0],plan['expected_months'][-1]],**plan['time_blocks']}
    for view in plan['views']:
        for unit in plan['unique_hypotheses']:
            factor=unit['unit_id']
            for horizon in plan['rules']['horizon_ids']:
                h=int(horizon[:-1]);lags=list(dict.fromkeys([plan['inference']['main_1m_HAC_lag'],*plan['inference']['sensitivity_1m_lags']])) if h==1 else [plan['inference']['diagnostic_HAC_lags'][horizon]]
                for window,(start,end) in blocks.items():
                    expected=[m for m in plan['expected_months'] if start<=m<=end]
                    panel=metrics.loc[metrics.view.eq(view)&metrics.factor_id.eq(factor)&metrics.horizon_id.eq(horizon)]
                    if window in ['development','validation']:
                        panel=purged.loc[purged.view.eq(view)&purged.factor_id.eq(factor)&purged.horizon_id.eq(horizon)&purged.window.eq(window)] if not purged.empty else panel.iloc[:0]
                    require(not panel.period_id.duplicated().any(),'duplicate metric period')
                    for metric in ['rank_ic','gross_spread']:
                        values=panel.set_index('period_id')[metric].reindex(expected)
                        for lag in lags:
                            job_id='|'.join([view,factor,horizon,window,metric,str(lag)])
                            jobs.append({'id':job_id,'values':{k:None if pd.isna(v) else float(v) for k,v in values.items()},
                                         'expected':expected,'lag':lag,'minimum_periods':plan['inference']['min_complete_months'],'horizon_months':h})
                            descriptions.append({'id':job_id,'view':view,'factor_id':factor,'horizon_id':horizon,'window':window,'metric':metric,
                                                 'defined_months':int(values.notna().sum()),'expected_months':len(expected)})
                            if view=='single' and horizon=='1m' and window==plan['primary_window'] and lag==plan['inference']['main_1m_HAC_lag']:
                                family_jobs[f'{factor}:1m:{metric}']=job_id
    require(set(family_jobs)==set(plan['primary_tests']) and len(family_jobs)==10,'primary family cannot shrink')
    return {'jobs':jobs,'families':[{'id':'lagged_five_units_primary10','test_ids':plan['primary_tests'],'jobs':family_jobs}]},descriptions
