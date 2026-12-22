"""Bounded runner checks using genuine stored engineering case values, not factor results."""
from pathlib import Path
import json
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

from readiness import ROOT,digest
from research_runner import (make_plan,expected_windows,summarize_series,calendar_metric_panel,
                             rolling_fixed_review,add_drop_views,evidence_and_decisions,run)


def main():
    contract_path=ROOT/'config/研究编排执行合同_v4待数据.json'
    c=json.loads(contract_path.read_text());cases=ROOT/'research_labels/engineering_AAPL2020_source_cases_v2/engineering_labels.csv'
    frame=pd.read_csv(cases);checks=[]
    def checked(name,condition):
        assert condition,name
        checks.append({'check':name,'result':'PASS'})
    plan=make_plan(c);windows=expected_windows(c)
    checked('registered complete 192 monthly calendar and untouched phase boundaries',
            len(windows['all'])==192 and windows['development'][0]=='201001' and windows['final_historical_review'][-1]=='202512')
    checked('primary four tests and separate secondary four comparisons',
            len(plan['primary_test_ids'])==4 and len(plan['secondary_blend_test_ids'])==4 and plan['families_never_pooled'])
    checked('every plan view is fixed recipe, no fitted model',all(not x['new_fit'] for x in plan['variants']) and not plan['learned_weight_model'])
    source=frame.loc[frame.quote_vendor.eq('Kibot_requested_raw')].copy()
    # Real source-case returns are ENGINEERING numbers; never rename these as Rank IC/spread.
    periods=pd.to_datetime(source.entry_date).dt.strftime('%Y%m')
    numbers=pd.Series(source.forward_return.to_numpy(),index=periods)
    numerical=summarize_series(numbers,pd.period_range('2020-01','2020-09',freq='M').strftime('%Y%m').tolist(),lag=3,minimum_periods=36,horizon_months=1)
    checked('real case numerical mean preserved but six missing calendar months not compressed',
            numerical['expected_periods']==9 and numerical['defined_periods']==3 and numerical['missing_or_undefined_periods']==6
            and abs(numerical['observed_mean']-source.forward_return.mean())<1e-14
            and numerical['hac_status']=='WAIT_missing_metric_periods')
    checked('source case scope stays engineering and unknown actual signal',
            frame.label_status.eq('engineering_quote_basis_only').all() and frame.signal_available_at.isna().all())
    # Empty real research observations: retain expected rows only in memory, do not output fake results.
    empty=pd.DataFrame(columns=['period_id','factor_id','horizon_id','rank_ic','gross_spread','ic_status','spread_status','score_batch_status'])
    factors=c['decisions']['multi_factor_setup']['value']['factor_ids']
    panel=calendar_metric_panel(empty,c,factors)
    checked('expected absent research records remain explicitly missing, not zero-valued results',
            len(panel)==192*2*3 and panel.rank_ic.isna().all() and panel.score_batch_status.eq('missing_expected_batch').all())
    empty_labels=pd.DataFrame({'period_id':pd.Series(dtype=str),'expected_entry_at':pd.Series(dtype='datetime64[ns, UTC]'),
                               'expected_exit_at':pd.Series(dtype='datetime64[ns, UTC]'),'label_status':pd.Series(dtype=str)})
    review=rolling_fixed_review(panel,empty_labels,c)
    checked('past-only annual plan starts after 60 months, never fits or selects from final history',
            not review.empty and review.test_year.min()==2015 and review.test_year.max()==2021
            and not review.fit_performed.any() and not review.future_history_used.any()
            and review.status.eq('WAIT_history_or_label_plan').all())
    # Source-vs-source engineering delta checks signs of derived add/drop views only.
    delta=frame.pivot(index=['entry_date','exit_date','horizon_months'],columns='quote_vendor',values='forward_return').reset_index()
    delta['engineering_source_delta']=delta.Kibot_requested_raw-delta.Yahoo_quote_split_scale_reexpressed
    delta['single_factor']='source_A'
    views=add_drop_views(delta,['source_A','source_B'],{'engineering_source_delta':'change_engineering_source_delta'})
    add=views.loc[views.operation.eq('add')].change_engineering_source_delta.to_numpy()
    drop=views.loc[views.operation.eq('drop')].change_engineering_source_delta.to_numpy()
    checked('derived add/drop uses same real numerical cohort and opposite signs, not new trials',
            len(add)==3 and np.allclose(add,-drop,rtol=0,atol=1e-15) and not views.new_independent_hypothesis.any())
    with TemporaryDirectory(dir=ROOT) as temporary:
        path=Path(temporary)/'missing_inputs_run'
        state=run(contract_path,path,plan_only=False)
        checked('actual runner missing-input attempt produces status/plan/log only, no performance CSVs',
                state['status']=='WAIT_DATA' and not state['analysis_executed'] and not list(path.glob('*.csv'))
                and (path/'registered_plan.json').exists() and (path/'trial_log.jsonl').exists())
        log=[json.loads(line) for line in (path/'trial_log.jsonl').read_text().splitlines()]
        checked('blocked attempt is recorded before research data load, not disguised as completed study',
                len(log)==1 and log[0]['decision']=='blocked_before_input_load' and bool(log[0]['failure_reason']))
    v3=json.loads((ROOT/'完整研究v3交付索引.json').read_text())
    checked('accepted v3 files unchanged',all(digest(Path(entry['path']))==entry['sha256'] for entry in v3['files'].values()))
    result={'status':'PASS_runner_program_scope_only','checks':checks,'contract_sha256':digest(contract_path),
            'runner_sha256':digest(ROOT/'research_runner.py'),'test_sha256':digest(Path(__file__)),
            'engineering_numeric_input':{'path':str(cases),'sha256':digest(cases),'scope':'source quote arithmetic only'},
            'formal_research_results_generated':False,'real_accepted_positive_runner_path_tested':False,
            'not_tested':['actual bound research metrics to full report','real valid-label rolling and final reveal','actual primary and blend family statistics','PIT industry/size/net tradability']}
    (ROOT/'研究编排程序核验.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'program_checks':len(checks),'formal_results':False,'missing_state_behavior':'PASS'},ensure_ascii=False))


if __name__=='__main__':main()
