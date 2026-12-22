"""Program checks on genuine stored scores. No fabricated prices, labels or research claims."""
from copy import deepcopy
from importlib.metadata import version
import json
from pathlib import Path

import numpy as np
import pandas as pd

from evaluation import (ROOT, TEMPLATE, _kernels, blend_complete, evaluate_horizons,
                        form_groups, inspect_contract, summarize_hac, validate_labels, LABEL_COLUMNS, read_bound_table, key_fingerprint, append_trial, factor_correlations, require_declared_factors, holm_family)
from readiness import digest


def main():
    report=[]
    def check(name, fn):
        fn()
        report.append({'check':name,'result':'PASS'})
    def rejected(name, fn):
        try: fn()
        except (ValueError, TypeError) as error:
            report.append({'check':name,'result':'PASS_rejected','reason':str(error)[:260]})
        else: raise AssertionError('invalid input accepted: '+name)
    old=ROOT/'runs/20261130T004415Z-d98d82d1'
    blocks=[]
    for path in sorted(old.glob('*/internal_scores.csv')):
        rows=pd.read_csv(path).rename(columns={'yyyymm':'period_id'})
        rows['factor_id']=path.parent.name.split('-20')[0]
        blocks.append(rows[['period_id','security_id','factor_id','score']])
    scores=pd.concat(blocks,ignore_index=True)
    assert len(scores)==53986
    groups=form_groups(scores,5,'block_spread')
    check('real stored scores preserved while groups formed before labels', lambda: pd.testing.assert_frame_equal(
        scores.reset_index(drop=True), groups[scores.columns].reset_index(drop=True)))
    assert groups.group.notna().all()
    report.append({'check':'all genuine valid-score rows assigned pre-label groups','result':'PASS'})
    shuffled=form_groups(scores.sample(frac=1,random_state=17),5,'block_spread')
    keys=['period_id','security_id','factor_id']
    check('grouping invariant to input row order, ties resolve by stable ID', lambda: pd.testing.assert_frame_equal(
        groups.sort_values(keys).reset_index(drop=True),shuffled.sort_values(keys).reset_index(drop=True)))
    rejected('future column rejected from score input',lambda:form_groups(scores.assign(forward_return=np.nan),5,'block_spread'))
    rejected('duplicate score keys rejected',lambda:form_groups(pd.concat([scores,scores.iloc[[0]]]),5,'block_spread'))
    factors=['Mom12m','AssetGrowth'];weights={f:.5 for f in factors}
    compared,availability=blend_complete(scores,factors,weights)
    wide=scores.pivot(index=['period_id','security_id'],columns='factor_id',values='score')
    common=wide.notna().all(axis=1)
    actual=compared.loc[compared.factor_id.str.startswith('blend:')].set_index(['period_id','security_id']).score.sort_index()
    expected=wide.loc[common].mean(axis=1).sort_index()
    check('blend mean on genuine complete-factor sample',lambda:np.testing.assert_allclose(actual,expected,rtol=0,atol=1e-14))
    assert availability.all_factors_present.sum()==len(actual)
    for factor in factors:
        original=scores.loc[scores.factor_id.eq(factor)].merge(wide.loc[common].reset_index()[['period_id','security_id']],on=['period_id','security_id'])
        from_comparison=compared.loc[compared.factor_id.eq(factor)]
        check('common-sample preserves full-sample individual scores:'+factor,lambda a=original,b=from_comparison:pd.testing.assert_frame_equal(
            a.sort_values(keys).reset_index(drop=True),b.sort_values(keys).reset_index(drop=True)))
    assert set(compared.factor_id)==set(factors+['blend:Mom12m+AssetGrowth'])
    report.append({'check':'all factors and blend have identical pre-outcome common keys','result':'PASS'})
    redundancy=factor_correlations(scores,factors)
    for period,part in redundancy.groupby('period_id'):
        matrix=part.pivot(index='factor_a',columns='factor_b',values='spearman')
        np.testing.assert_allclose(matrix,matrix.T,atol=1e-14)
        np.testing.assert_allclose(np.diag(matrix),np.ones(len(factors)),atol=1e-14)
    report.append({'check':'complete-input redundancy kernel symmetric/unit diagonal on genuine stored scores; no economic conclusion','result':'PASS'})
    rejected('real input containing an unapproved second factor rejected',lambda:require_declared_factors(scores,{'Mom12m'}))
    rejected('partial or renormalized blend weights rejected',lambda:blend_complete(scores,factors,{'Mom12m':1.0}))
    rejected('independent label schema required',lambda:validate_labels(pd.DataFrame(),['1m']))
    contract=ROOT/'config/完整研究执行合同_v3已授权待数据.json'
    admission=inspect_contract(contract)
    assert admission['status']=='WAIT' and not admission['formal_research_allowed']
    assert not any(reason.startswith('unconfirmed_parameter:') for reason in admission['reasons'])
    report.append({'check':'authorized parameters need no repeat permission; actual missing data/input bindings still block research','result':'PASS'})
    rejected('formal evaluator refuses unresolved contract before reading any labels',lambda:evaluate_horizons(contract))
    from tempfile import TemporaryDirectory
    from copy import deepcopy
    source = old/'Mom12m-201001/internal_scores.csv'
    frame = pd.read_csv(source,dtype=str)
    ref={'path':str(source.resolve()),'sha256':digest(source),'row_count':len(frame),
         'key_sha256':key_fingerprint(frame,['security_id','yyyymm'])}
    read_bound_table(ref,frame.columns.tolist(),['security_id','yyyymm'])
    replacement=deepcopy(ref);replacement['path']=str((old/'AssetGrowth-201001/internal_scores.csv').resolve())
    rejected('real input swapped to another accepted source batch is rejected by exact byte binding',
             lambda:read_bound_table(replacement,frame.columns.tolist(),['security_id','yyyymm']))
    bad_keys=deepcopy(ref);bad_keys['key_sha256']='0'*64
    rejected('real source with wrong declared row-key range fingerprint rejected',
             lambda:read_bound_table(bad_keys,frame.columns.tolist(),['security_id','yyyymm']))
    # Numerical identity test uses SAME true score vector twice, not future returns/labels.
    sample=scores.loc[(scores.period_id==201001)&scores.factor_id.eq('Mom12m')].head(100).score.to_numpy()
    panel=pd.DataFrame([sample])
    check('reused Spearman arithmetic identity on real numbers, not predictive IC',lambda:np.testing.assert_allclose(
        _kernels.information_coefficient(panel,panel),[1.0],atol=1e-14))
    # Missing metric and short-series handling use observed per-period SCORE MEANS, not return series.
    means=scores.groupby('period_id').score.mean()
    assert summarize_hac(means,sorted(means.index)+[209901],lag=1,minimum_periods=36)['status']=='WAIT_missing_metric_periods'
    assert summarize_hac(means,sorted(means.index),lag=1,minimum_periods=36)['status']=='insufficient_periods'
    report.append({'check':'missing/short periods refuse HAC; no time compression','result':'PASS'})
    # Existing environment only. A generic numerical mean/HAC check is NOT a factor-result analysis.
    raw=ROOT.parent/'核查/OSAP_High52_2026-11-30/MSFT_daily.csv'
    numbers=pd.read_csv(raw).close.head(60)
    stats=summarize_hac(numbers,numbers.index.tolist(),lag=3,minimum_periods=36)
    assert stats['status']=='computed' and abs(stats['mean']-numbers.mean())<1e-10 and stats['standard_error']>=0
    report.append({'check':'existing OLS/HAC arithmetic backend on observed price numbers; not factor IC/returns','result':'PASS'})
    rejected('overlapping six-month statistics cannot use one-lag HAC',lambda:summarize_hac(means,sorted(means.index),lag=1,minimum_periods=36,horizon_months=6))
    family=['Mom12m:rank_ic','Mom12m:spread','AssetGrowth:rank_ic','AssetGrowth:spread']
    assert holm_family({key:None for key in family},family)['status']=='WAIT_undefined_family_member'
    rejected('missing primary tests cannot silently shrink four-test Holm family',lambda:holm_family({key:None for key in family[:-1]},family))
    report.append({'check':'undefined primary-family members stay undefined, not hidden or filled','result':'PASS'})
    from label_builder import build_bound_labels, build_labels_from_wealth, PLAN_COLUMNS, WEALTH_COLUMNS
    rejected('formal label builder cannot bypass actual data and file binding gaps',lambda:build_bound_labels(contract,ROOT/'research_labels/not_created'))
    rejected('label assembly requires explicitly accepted valuation policy',lambda:build_labels_from_wealth(
        pd.DataFrame(columns=PLAN_COLUMNS),pd.DataFrame(columns=WEALTH_COLUMNS),
        as_of='2026-11-30T00:00:00+00:00',accepted_policy_id=None,expected_horizons=['1m']))
    assert not (ROOT/'research_labels/not_created').exists()
    from datetime import datetime, timezone
    with TemporaryDirectory(dir=ROOT) as temp:
        log=Path(temp)/'program_checks.jsonl'
        record={'trial_id':'this-bounded-program-check','trial_type':'program_check',
                'timestamp':datetime.now(timezone.utc).isoformat(),'hypothesis':'append-only metadata behavior, not factor hypothesis',
                'config_sha256':digest(contract),'data_version':'genuine prior score exports',
                'code_sha256':digest(ROOT/'evaluation.py'),'prior_exposure':'known historical fixture',
                'changed_fields':[],'result_paths':[],'decision':'program_check','failure_reason':None}
        append_trial(log,record)
        rejected('trial ID cannot be overwritten or silently recounted',lambda:append_trial(log,record))
        assert len(log.read_text().splitlines())==1
    result={'status':'PASS_bounded_program_checks_only','source':'existing genuine OSAP score exports and retained MSFT numeric observations',
            'environment':{name:version(name) for name in ['numpy','pandas','scipy','statsmodels']},'real_scores_checked':len(scores),'common_keys':len(actual),'checks':report,
            'evaluation_sha256':digest(ROOT/'evaluation.py'),'test_sha256':digest(Path(__file__)),
            'contract_sha256':digest(contract),'label_builder_sha256':digest(ROOT/'label_builder.py'),'template_sha256':digest(TEMPLATE),
            'contract_admission':admission,'synthetic_data_created':False,'forward_labels_created':False,
            'formal_factor_results_generated':False,
            'untested_real_positive_paths':['accepted economic-wealth to real labels positive path','raw dividend/split/stock/CVR event reconciliation to economic wealth','valid-label evaluation and multi-horizon summaries','common-sample forward-return increment','real interval/calendar and action audit','full final-period unveiling/experiment orchestrator']}
    (ROOT/'评价接口程序核验.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'program_checks':len(report),'stored_score_rows':len(scores),'common_keys':len(actual),'formal_research_allowed':False},ensure_ascii=False))


if __name__=='__main__':main()
