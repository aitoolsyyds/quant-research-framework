"""Prepare the candidate V2 control delta without opening any prepared payload."""
import hashlib
import json
from pathlib import Path
import sys

H = Path(__file__).resolve().parent
D86 = H.parent / 'D_History2可观测参考子池_v86'
B83 = H.parent / 'B_HISTORY2参考子池订阅模型复核_v83'


def pin(path, sha=None):
    data = path.read_bytes()
    d = dict(path=str(path), bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    if sha is not None:
        assert d['sha256'] == sha
    return d, json.loads(data)


def main():
    manifest, m = pin(D86/'delivery_manifest.json',
        'eb71c3e2b97c917767caea2f3554b971df536648f22031a46ae1ef5d6430b271')
    pre, p = pin(D86/'execution_plan.json', m['members']['execution_plan.json']['sha256'])
    config_pin, cfg = pin(Path(p['pins']['adopted_config']['path']), p['pins']['adopted_config']['sha256'])
    frozen_pins = p['pins']
    node_count = p['historical_nodes']
    assert node_count == 69 and len(p['expected_keys']) == 32
    variants = {src: dict(conditional_subpool=v.replace('OBSERVED_REFERENCE_V1', 'CONDITIONAL_SUBPOOL_V2'),
                          strict_same_provider=v.replace('OBSERVED_REFERENCE_V1', 'STRICT_SAME_PROVIDER_V2'))
                for src,v in p['variants'].items()}
    assert all('CONDITIONAL_SUBPOOL' in v['conditional_subpool'] for v in variants.values())
    review, _ = pin(B83/'local_probes.json')
    docs = dict(status='D87_PROPOSED_V2_FOR_CONTROLLER_ADOPTION_NO_REAL_RELEASE', prior_adopted_config=config_pin,
        d86_manifest=manifest, d86_execution_plan=pre, b83_local_counterexample=review,
        inherited_config='Preserve the V1 scope and maths except the explicitly listed implementation deltas.',
        variants=variants, rows_per_arm=32, total_paired_rows=64, distinct_factor_sources=2, alphas_added=0,
        strict_D84_is_frozen_historical_reference_only=True, run_strict_and_conditional_on_same_provider_instance=True,
        node_count=node_count, targets=p['expected_keys'], frozen_pins=frozen_pins,
        delta={
            'known_filing_date': 'Before treating an unresolved next-session clock as relevant, reject any filing date at or after the node cutoff XNAS date; cannot be known until a strictly later session close.',
            'untimed_notice': 'For the direct same native only, retain HELD on the selected report/field when it could predate the untimed notice; no automatic scope from free text, no timestamp or clearance fabricated. Preserve original version evidence and exact notice locator. No change to mapped notices and D51 controls.',
            'lagX': 'Original annual OLS/continuous-year frequency functions. A confirmed absent predecessor or true SOURCE_NULL may be False in the existing frequency mask. An unresolved required X remains HELD before frequency and may not be counted False or zero.',
            'native_intensity': 'When both fields are valid, require the same single ordinal/source part, same reporting currency/entity/availability clock, same direct native, unchanged exact native scale 0. An unresolved pair is HELD for both arms. USD sales remain outside the native intensity admission mask.',
            'primary_order': ['D66 qualification EXCLUDED or UNKNOWN', 'USABLE', 'UNRESOLVED',
                'KNOWN_REJECTED', 'TRUE_SOURCE_NULL', 'KNOWN_NONPOSITIVE', 'KNOWN_FORMULA_EXCLUSION'],
            'kept_overlap': 'Raw field and notice reasons may overlap independently of the primary member partitions. No threshold from observed coverage. Known quality rejections remain nonnumeric and required target cases keep original HELD semantics.',
            'benchmark': 'Same one-time prepared load supplies unchanged strict distribution rules and candidate conditional rules. D84 old rows only historical references.',
        },
        coverage=dict(numerator='usable',denominator='D66 ELIGIBLE',empty_denominator=None,
            added_coverage_threshold=None,rank_minimum_observations=1,rank_target_own_nodes=5,
            qcut_minimum_distinct_for_possible_bin3=2,forced_bins=False,
            ols_minimum_valid_pairs_after_last_8_positions=6,frequency_minimum_annual_positions=6),
        exact_prepared_objects=535,exact_prepared_bytes=39140529,readset=frozen_pins['prepared_readset'],
        prospective_caps=dict(p['caps'],output_bytes=48<<20),output_cap_reason='Preserve both arms and conditional auditable per-member compressed evidence.',
        real_prepared_body_reads=0,numeric_real_runs=0,effect_labels=False)
    with (H/'proposed_configuration_v2.json').open('x') as fp:
        json.dump(docs,fp,ensure_ascii=False,indent=2);fp.write('\n')
    print('D87_V2_PROPOSAL',node_count,docs['total_paired_rows'],docs['exact_prepared_objects'],flush=True)


if __name__ == '__main__':
    main()
