"""Behavior checks using real OSAP rows and explicitly marked fault-injection copies."""
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile

import numpy as np
import pandas as pd

from framework import (ROOT, ContractError, SOURCE_FILES, check_batch, export_internal_batch,
                       export_production_signals, load_config, read_factor, score_factor,
                       sha256, verify_snapshot, write_json)


def main():
    config_path = ROOT / 'config/osap_internal_v1.json'
    cfg = load_config(config_path)
    base, verified = verify_snapshot(cfg)
    results = []
    signed_cfg = deepcopy(cfg)
    for f in signed_cfg['factors']:
        f.update(source_representation='signed', source_sign_applied=True)
    verify_snapshot(signed_cfg)
    results.append({'check':'upstream signed file matches frozen snapshot hash','result':'PASS'})

    def check(name, fn):
        fn()
        results.append({'check': name, 'result': 'PASS'})

    def rejects(name, fn):
        try:
            fn()
        except (ContractError, ValueError, TypeError):
            results.append({'check': name, 'result': 'PASS_rejected'})
        else:
            raise AssertionError(name + ': accepted invalid input')

    for definition in cfg['factors']:
        name = definition['factor_id']
        raw = read_factor(base, definition, cfg['months'])
        scored = score_factor(raw, definition, cfg['months'])
        signed_definition = dict(definition, source_representation='signed', source_sign_applied=True)
        signed = read_factor(base, signed_definition, cfg['months'])
        signed_scored = score_factor(signed, signed_definition, cfg['months'])
        check(name + ': raw versus upstream signed keys', lambda: pd.testing.assert_frame_equal(
            scored[['permno', 'yyyymm']], signed_scored[['permno', 'yyyymm']]))
        check(name + ': raw reconstructed and oriented exactly once', lambda: np.testing.assert_allclose(
            scored[['raw_value', 'oriented_value', 'score']],
            signed_scored[['raw_value', 'oriented_value', 'score']], rtol=0, atol=1e-14, equal_nan=True))
        first_month = raw.loc[raw['yyyymm'].eq(cfg['months'][0])].copy()
        first_scores = score_factor(first_month, definition, [cfg['months'][0]])
        check(name + ': removing later months preserves earlier scores', lambda: pd.testing.assert_frame_equal(
            first_scores, scored.loc[scored['yyyymm'].eq(cfg['months'][0])].reset_index(drop=True)))
        finite = first_month.loc[np.isfinite(first_month[name])].head(5).copy().reset_index(drop=True)
        assert len(finite) >= 3
        # These copies test contract failure handling; never exported as observed research inputs.
        duplicates = pd.concat([finite, finite.iloc[[0]]], ignore_index=True)
        rejects(name + ': duplicate key', lambda: score_factor(duplicates, definition, cfg['months']))
        missing_key = finite.copy(); missing_key.loc[0, 'permno'] = np.nan
        rejects(name + ': null key', lambda: score_factor(missing_key, definition, cfg['months']))
        fractional = finite.astype({'permno':float}); fractional.loc[0, 'permno'] += .5
        rejects(name + ': fractional key', lambda: score_factor(fractional, definition, cfg['months']))
        unexpected = finite.copy(); unexpected.loc[0, 'yyyymm'] = 202013
        rejects(name + ': invalid or unrequested month', lambda: score_factor(unexpected, definition, cfg['months']))
        future = finite.assign(forward_return=0.0)
        rejects(name + ': future column rejected at scoring boundary', lambda: score_factor(future, definition, cfg['months']))
        contradictory = dict(definition, source_sign_applied=True)
        rejects(name + ': double-sign metadata rejected', lambda: score_factor(finite, contradictory, cfg['months']))
        damaged = finite.copy(); damaged.loc[0, name] = np.nan; damaged.loc[1, name] = np.inf
        quality = score_factor(damaged, definition, cfg['months'])
        check(name + ': missing and infinite values excluded with reasons', lambda: np.testing.assert_array_equal(
            quality['exclusion_reason'].value_counts().reindex(['missing_factor','nonfinite_factor']).to_numpy(), [1,1]))
        assert quality['quality_valid'].sum() == 3
        assert np.isfinite(quality.loc[quality['quality_valid'], 'score']).all()
        missing_all = finite.copy(); missing_all[name] = np.nan
        all_rows = score_factor(missing_all, definition, cfg['months'])
        assert all_rows['score'].isna().all() and not all_rows['quality_valid'].any()
        results.append({'check': name + ': all-missing slice has no valid scores', 'result': 'PASS'})
        # Ties injected only into fault-test copies, not the observed output batches.
        tied = finite.copy(); tied.loc[:,name] = finite.loc[0,name]
        tie_scores = score_factor(tied, definition, cfg['months'])
        assert tie_scores['score'].nunique() == 1
        results.append({'check':name + ': equal values keep equal percentile score','result':'PASS'})
        with tempfile.TemporaryDirectory(dir=ROOT) as temporary:
            p = Path(temporary) / name
            meta = export_internal_batch(scored, definition, cfg['months'][0], p, {'test_only':True})
            reread = pd.read_csv(p / 'internal_scores.csv')
            wanted = scored.loc[scored['yyyymm'].eq(cfg['months'][0]) & scored['quality_valid']]
            assert len(reread) == len(wanted) and meta['eligible_count'] is None
            np.testing.assert_allclose(reread['score'], wanted['score'], rtol=0, atol=1e-14)
            results.append({'check': name + ': real batch readback and unlabeled scores retained', 'result':'PASS'})
            try:
                export_internal_batch(scored, definition, cfg['months'][0], p, {})
            except FileExistsError:
                results.append({'check':name + ': existing batch not overwritten','result':'PASS_rejected'})
            else:
                raise AssertionError('overwritten existing batch')
            (p/'internal_scores.csv').write_text((p/'internal_scores.csv').read_text()+'\n')
            rejects(name + ': readback detects file corruption', lambda: check_batch(p))
            all_meta = export_internal_batch(all_rows, definition, int(finite.iloc[0]['yyyymm']),
                                             Path(temporary)/'all_missing', {})
            assert all_meta['score_status']=='no_valid_scores' and all_meta['input_row_count']>0
            empty_meta = export_internal_batch(scored.iloc[:0], definition, cfg['months'][0],
                                               Path(temporary)/'empty', {})
            assert empty_meta['source_slice_status']=='empty_source_slice' and empty_meta['input_row_count']==0
            results.append({'check':name + ': empty source distinct from all-missing slice','result':'PASS'})
        rejects(name + ': production handoff blocked despite valid scores', lambda: export_production_signals(scored))
        opposite = deepcopy(cfg)
        opposite['factors'][[f['factor_id'] for f in cfg['factors']].index(name)]['direction'] *= -1
        rejects(name + ': versioned sign mismatch rejected', lambda: verify_snapshot(opposite))
    report = {'status':'PASS_internal_step5_checks_only', 'created_at':datetime.now(timezone.utc).isoformat(),
              'config_sha256':sha256(config_path), 'framework_sha256':sha256(ROOT/'framework.py'),
              'test_sha256':sha256(Path(__file__)), 'source_hashes':verified,
              'signed_comparison_files':{SOURCE_FILES['signed']:sha256(base/SOURCE_FILES['signed'])},
              'business_results_include_fault_copies':False, 'checks':results}
    write_json(ROOT/'verification.json',report)
    print(json.dumps({'checks_passed':len(results),'report':str(ROOT/'verification.json')},ensure_ascii=False))


if __name__ == '__main__':
    main()
