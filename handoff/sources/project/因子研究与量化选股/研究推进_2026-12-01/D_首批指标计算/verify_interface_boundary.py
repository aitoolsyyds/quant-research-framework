"""Cheap boundary regressions; no source inputs or full-period feature rebuild."""
import sys
sys.dont_write_bytecode = True
import json
import hashlib
from pathlib import Path
import numpy as np
import pandas as pd
import calculator as c


def run_checks():
    records=[]
    def check(name, ok):
        records.append({'check':name,'passed':bool(ok)})
    def rejects(name, frame):
        try:
            c.score_features(frame)
        except (ValueError, KeyError):
            check(name,True)
        else:
            check(name,False)
    base=pd.DataFrame(dict(period_id=['202002','202002'],security_id=['SHARADAR:1','SHARADAR:2'],
        permaticker=[1,2],factor_id=['Mom12m','Mom12m'],raw_value=[.1,.2],eligible=True,
        signal_available_at=['2020-02-28T21:00:01Z']*2,
        latest_input_available_at=['2020-02-03T21:00:00Z']*2,source_representation='raw'))
    mixed=base.copy();mixed.loc[1,'signal_available_at']='2020-02-27T21:00:01Z'
    rejects('same_period_mixed_clocks',mixed)
    rejects('noncanonical_month_decimal_text',base.assign(period_id='201001.0'))
    cross=mixed.copy();cross.loc[1,'factor_id']='AssetGrowth'
    rejects('same_period_cross_factor_mixed_clocks',cross)
    for bad in ['202000','202013','20202','000001',' 202002','202002 ',202002.0,None]:
        rejects('invalid_period:'+repr(bad),base.assign(period_id=bad))
    duplicate=pd.concat([base.head(1),base.head(1).assign(period_id=202002)],ignore_index=True)
    rejects('canonical_key_duplicate_after_int_text_normalization',duplicate)
    rejects('null_factor_never_drops_row',base.assign(factor_id=['Mom12m',None]))
    rejects('null_native_key_never_drops_row',base.assign(security_id=['SHARADAR:1',None]))
    rejects('unknown_factor',base.assign(factor_id='unknown'))
    legal=pd.concat([base,base.assign(period_id=202003,signal_available_at='2020-03-31T20:00:01Z'),
        base.assign(factor_id='AssetGrowth')],ignore_index=True)
    legal.loc[1,'signal_available_at']='2020-02-29T08:00:01+11:00'
    result=c.score_features(legal)
    keys=['period_id','security_id','factor_id']
    expected=legal.copy();expected['period_id']=expected.period_id.map(str)
    check('legal_two_month_two_factor_row_count',len(result)==len(legal)==6)
    check('legal_canonical_complete_keys',set(map(tuple,result[keys].to_numpy()))==set(map(tuple,expected[keys].to_numpy())) and not result.duplicated(keys).any())
    check('equivalent_timezone_offsets_one_clock',result.loc[result.period_id.eq('202002'),'signal_available_at'].nunique()==1)
    check('legal_scores_and_orientation',np.allclose(result.loc[result.factor_id.eq('Mom12m'),'score'],[.5,1,.5,1]) and np.allclose(result.loc[result.factor_id.eq('AssetGrowth'),'score'],[1,.5]) and np.allclose(result.oriented_value,result.raw_value*result.factor_id.map({'Mom12m':1,'AssetGrowth':-1})))
    # Read only the already-delivered three-month sample, no historical source scan.
    sample=pd.read_parquet(Path(__file__).parent/'feature_interface_sample.parquet')
    reranked=c.score_features(sample)
    check('retained_real_sample_scores_unchanged',len(reranked)==len(sample) and np.allclose(reranked.score,sample.score,equal_nan=True))
    check('retained_real_sample_keys_unchanged',set(map(tuple,reranked[keys].to_numpy()))==set(map(tuple,sample[keys].to_numpy())))
    return records

if __name__=='__main__':
    checks=run_checks()
    receipt={'status':'PASS' if all(x['passed'] for x in checks) else 'FAIL', 'checks':len(checks),'details':checks}
    if '--record' in sys.argv:
        out=Path(__file__).parent
        def sha(path):
            return hashlib.sha256(path.read_bytes()).hexdigest()
        baseline=json.loads((out/'baseline_manifest_v1.json').read_text())
        # Only local delivery artifacts are hashed; never reopen historical source data.
        retained=['independent_numeric_checks.json','feature_interface_sample.parquet',
            'score_interface_sample.csv','coverage_by_month.csv','coverage_reasons.csv','factor_specs.json']
        preserved={name:sha(out/name)==baseline['files'][name]['sha256'] for name in retained}
        receipt.update(interface_version=c.INTERFACE_VERSION,
            baseline_checks_retained=160,baseline_real_samples_retained=96,
            retained_artifact_hash_matches=preserved,
            baseline_manifest_sha256=sha(out/'baseline_manifest_v1.json'),
            full_numeric_checks_rerun=False,source_inputs_rehashed=False,
            full_feature_outputs_rebuilt=False,
            command=f'.venv-qlib/bin/python -B "{out}/verify_interface_boundary.py" --record')
        if not all(preserved.values()):
            receipt['status']='FAIL'
        (out/'interface_boundary_checks.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
        manifest=dict(baseline)
        manifest.update(interface_version=c.INTERFACE_VERSION,
            status=receipt['status'],controller_acceptance='PENDING_INTERFACE_PATCH_REVIEW',
            checks=160,checks_interpretation='retained original numeric checks, not rerun by interface patch',
            interface_boundary_checks=len(checks),interface_boundary_failed=sum(not x['passed'] for x in checks),
            interface_patch_receipt='interface_boundary_checks.json',
            original_numeric_manifest='baseline_manifest_v1.json',
            latest_patch_command=receipt['command'])
        manifest['files']={path.name:{'bytes':path.stat().st_size,'sha256':sha(path)}
            for path in out.iterdir() if path.is_file() and path.name!='manifest.json'}
        (out/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(receipt,ensure_ascii=False,indent=2))
    raise SystemExit(0 if receipt['status']=='PASS' else 1)
