"""D86 preflight writes the future execution plan without opening its prepared inputs."""
from collections import Counter
import json
from pathlib import Path
import shutil

from run_observed import CONTROL_READS, HERE, controls


def main():
    pins, _, plan, readset, paths, versions, refs = controls()
    caps = dict(plan['caps'], output_bytes=32 << 20)
    space = shutil.disk_usage(HERE).free
    assert space >= caps['disk_reserve_bytes'] + caps['output_bytes']
    role_counts = Counter()
    role_bytes = Counter()
    all_lanes = {
        **{p['path']:k for part in readset['ordered_tape_parts'].values() for k,p in part['tapes'].items()},
        **{p['path']:'reference' for p in readset['references']},
        readset['roster']['path']:'D66_roster',
    }
    for v in paths:
        p = Path(v['path'])
        stat = p.stat()
        assert p.resolve() == p and p.is_file() and stat.st_size == v['bytes']
        if 'mtime_ns' in v:
            assert stat.st_mtime_ns == v['mtime_ns']
        role = all_lanes[v['path']]
        role_counts[role] += 1
        role_bytes[role] += v['bytes']
    assert role_counts == {'facts':177,'quality':177,'keys':177,'reference':3,'D66_roster':1}
    document = dict(status='D86_PUBLIC_READY_REAL_READ_AND_CALCULATION_NOT_RELEASED', pins=pins,
        caps=caps, exact_readset_member_counts=role_counts, exact_readset_member_bytes=role_bytes,
        stat_verified_objects=len(paths), source_body_reads=0, confirmed_prepared_body_reads=0,
        source_namespace='Existing D81 artifacts from the exact D79 provider plan. No raw/G5/D22 or strict result bodies.',
        expected_keys=plan['target_keys'], strict_result_part_pins_metadata_only=refs,
        historical_nodes=len(readset['nodes']), variants=versions,
        implementation='D81 BoundReader one immutable buffer and hash per member. D83/C68 orchestration and D24/V23 mathematical kernel.',
        prospective_output_budget_reason='Include compressed pre-math member/cell ledger in addition to 4 shared-locator anchor parts, read ledger and result summary.',
        prospective_observation_seconds=600, exact_preflight_control_bytes=sum(p['bytes'] for p in CONTROL_READS),
        disk_free_at_metadata_preflight=space, runtime_arithmetic_or_effects_executed=False,
        release_status_required='D86_EXACT_OBSERVED_HISTORY2_REAL32_PREPARED_RELEASED')
    with (HERE/'execution_plan.json').open('x') as stream:
        json.dump(document,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print('D86_STAT_ONLY',len(paths),sum(role_bytes.values()),dict(role_bytes),flush=True)


if __name__ == '__main__':
    main()
