"""Use accepted real fixtures through the new spec adapter and existing scoring core."""
from collections import Counter
from copy import deepcopy
import json
from pathlib import Path

import numpy as np
import pandas as pd

from framework import ROOT, ContractError, export_production_signals, score_factor, sha256
from intake_adapter import definition_from_intake, load_adapter_config, load_intake


def main():
    cfg,spec,primary = load_adapter_config(ROOT/'config/候选规格接入_v1.json')
    parent=Path(cfg['intake']['path']).parent
    fixtures={'real_samples_v1.csv':'3077bc218c944932cba0877bb8698074f5ce7a128a03995f94263aea58ce9c60',
              'nonfinite_quarantine_v1.csv':'e682c579ca488eda383e8f7efcc9c97c689abf5b73118b20901b49c01a95fa94'}
    for name,digest in fixtures.items(): assert sha256(parent/name)==digest
    samples=pd.read_csv(parent/'real_samples_v1.csv')
    quarantine=pd.read_csv(parent/'nonfinite_quarantine_v1.csv', dtype={'raw_value_encoded':str,'signed_value_encoded':str})
    checked=[]
    for factor in spec['factor_order']:
        rows=samples.loc[samples.factor_id.eq(factor)].copy()
        months=sorted(int(x) for x in rows.yyyymm.unique())
        raw=definition_from_intake(spec,factor,'raw')
        signed=definition_from_intake(spec,factor,'signed')
        source=rows[['permno','yyyymm','raw_value']].rename(columns={'raw_value':factor})
        signed_source=rows[['permno','yyyymm','signed_value']].rename(columns={'signed_value':factor})
        output=score_factor(source,raw,months)
        signed_output=score_factor(signed_source,signed,months)
        expected=rows.sort_values(['yyyymm','permno']).reset_index(drop=True)
        np.testing.assert_allclose(output['oriented_value'],expected['score_from_raw'],equal_nan=True,rtol=0,atol=1e-14)
        np.testing.assert_allclose(signed_output['oriented_value'],expected['score_from_signed'],equal_nan=True,rtol=0,atol=1e-14)
        np.testing.assert_allclose(output[['raw_value','oriented_value','score']],signed_output[['raw_value','oriented_value','score']],equal_nan=True,rtol=0,atol=1e-14)
        # Independently compute percentile on this diagnostic subset, never a full eligible universe.
        for _, group in output.groupby('yyyymm'):
            finite=group.loc[group.quality_valid]
            ordered=sorted(finite.oriented_value.tolist())
            for row in finite.itertuples():
                tied=[i+1 for i,value in enumerate(ordered) if value==row.oriented_value]
                assert abs(row.score-sum(tied)/len(tied)/len(ordered))<=1e-14
        assert output.loc[~output.quality_valid,'score'].isna().all()
        assert output.loc[~output.quality_valid,'exclusion_reason'].eq('missing_factor').all()
        assert raw['minimum_history']['recalculation_warmup_required'] is False
        # Supplying one ready observation does not impose its source formula's warmup on intake.
        single=source.loc[source[factor].notna()].head(1)
        one=score_factor(single,raw,[int(single.iloc[0].yyyymm)])
        assert one.quality_valid.all() and one.score.eq(1).all()
        try: definition_from_intake(spec,factor,branch='self_recalculation')
        except ContractError: pass
        else: raise AssertionError('unimplemented recomputation accepted')
        try: export_production_signals(output)
        except ContractError: pass
        else: raise AssertionError('production exporter allowed fixture')
        checked.append({'factor_id':factor,'real_sample_rows':len(rows),'finite_rows':int(output.quality_valid.sum()),
                        'missing_rows':int((~output.quality_valid).sum()),
                        'raw_signed_and_percentile_checks':'PASS','warmup_applies_to':'self_recalculation_only_not_ready_intake',
                        'self_recalculation_supported':False})
    qcounts={}
    for factor,rows in quarantine.groupby('factor_id'):
        decoded=rows.raw_value_encoded.map({'+Infinity':np.inf,'-Infinity':-np.inf})
        assert decoded.notna().all()
        source=rows[['permno','yyyymm']].copy();source[factor]=decoded
        output=score_factor(source,definition_from_intake(spec,factor),sorted(int(x) for x in rows.yyyymm.unique()))
        assert output.exclusion_reason.eq('nonfinite_factor').all()
        assert not output.quality_valid.any() and output.score.isna().all()
        qcounts[factor]=len(rows)
        expected=next(f for f in spec['factors'] if f['factor_id']==factor)['observed_coverage']['nonfinite_nonnull_rows']
        assert len(rows)==expected
    assert qcounts=={'Accruals':48,'BM':48,'GP':24}
    earnings=definition_from_intake(spec,'EarningsSurprise')['minimum_history']
    assert earnings['self_recalculation_history_requirements']['full_dependency_depth_months']==60
    assert earnings['self_recalculation_history_requirements']['strict_full_window_required_by_author'] is False
    assert earnings['recalculation_warmup_required'] is False
    # Keep prior authoritative results; only inspect their metadata for source-definition alignment.
    oldrun=ROOT/'runs/20261130T004415Z-d98d82d1'
    matched=0
    for manifest_path in oldrun.glob('*/manifest.json'):
        old=json.loads(manifest_path.read_text())['definition']
        new=next(d for d in primary if d['factor_id']==old['factor_id'])
        for key in ['source_field','direction','formula_sha256','source_representation','source_sign_applied','score_method']:
            assert old[key]==new[key],key
        matched+=1
    assert matched==12
    bad=deepcopy(cfg['intake']);bad['sha256']='0'*64
    try:load_intake(bad)
    except ContractError:pass
    else:raise AssertionError('changed spec accepted')
    result={'status':'PASS_spec_consumption_and_fixture_behavior_only', 'spec_ref':cfg['intake'],
            'adapter_config_sha256':sha256(ROOT/'config/候选规格接入_v1.json'),'method_freeze':cfg['method_freeze'],
            'adapter_sha256':sha256(ROOT/'intake_adapter.py'),'test_sha256':sha256(Path(__file__)),
            'fixture_sha256':fixtures,'samples_checked':len(samples),'nonfinite_rejected':qcounts,
            'prior_authoritative_run_retained':str(oldrun),'prior_batch_definition_matches':matched,
            'primary_factor_ids':[d['factor_id'] for d in primary],
            'diagnostic_factors_not_added_to_research_trial_family':True,
            'field_mapping':{'score_from_raw':'oriented_value','score_from_signed':'oriented_value','framework_score':'within_month_percentile'},
            'earnings_surprise_full_dependency':60,'earnings_surprise_ready_intake_60_month_gate':False,
            'prediction_allowed':False,'production_allowed':False,'factor_checks':checked}
    (ROOT/'候选规格派生定义.json').write_text(json.dumps({'spec_ref':cfg['intake'],'method_freeze':cfg['method_freeze'],'definitions':primary},ensure_ascii=False,indent=2)+'\n')
    (ROOT/'候选规格消费验证.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'samples':len(samples),'quarantined':sum(qcounts.values()),'prior_batch_metadata_matches':matched,'report':str(ROOT/'候选规格消费验证.json')},ensure_ascii=False))


if __name__=='__main__':main()
