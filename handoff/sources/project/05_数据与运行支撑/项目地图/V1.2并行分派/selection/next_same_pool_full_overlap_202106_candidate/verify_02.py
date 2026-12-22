"""Run the original ranking comparator on precisely the six archived 02 targets."""
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import replay as R


def main():
    name, = sys.argv[1:]
    R.need(re.fullmatch(r'ranking_[a-zA-Z0-9_]+', name) is not None, 'NEW_PRIVATE_02_CHECK_REQUIRED')
    sys.addaudithook(R.guard)
    out = R.HERE/name
    out.mkdir()
    _, _, refs, _, _ = R.pool.load_inputs()
    scans = [r for r in R.pool.load_json(refs['target_scan'])
             if r['receipt']['factor_id'] in R.FACTOR and r['receipt']['period_id'] in R.SCOPE]
    by = {(r['receipt']['factor_id'], r['receipt']['period_id']): r for r in scans}
    R.need(set(by) == {(f,m) for f in R.FACTOR for m in R.SCOPE}, 'EXACT_SIX_ARCHIVED_TARGETS')
    report = R.pool.load_json(R.native.bind(R.HERE/'audit_002/RESULT.json',
                     '46a36b04be0c9f29a97e218c8f01f568506fa3aa1db6cc56929435b26005a265'))
    for f, comparison in report['comparison'].items():
        packet = R.pool.load_json(comparison['original_sources']['03_packet.json'])
        for period, row in zip(R.SCOPE, packet['periods'], strict=True):
            R.need(row['target'] == by[f,period]['envelope'], 'EXACT_ORIGINAL_02_AND_03_RECEIPT_MISMATCH')
    expected = R.prior.write(out/'targets.json', scans)
    count, lines = R.native.ensure_rankings(out)
    R.need(count == 6, 'EXACT_ARCHIVED_RANK_REPLAY_COUNT')
    result = {'status': 'ORIGINAL_02_SEALED_SIX_RANKINGS_REPRODUCED_AND_BOUND_TO_03',
              'archive_target_ref': refs['target_scan'], 'six_targets': expected,
              'original_02_03_bindings': 6, 'archived_frozen_score_rows_verified': lines,
              'selected_positions_verified': 60, 'all_unknown_targets_intersections_empty': True,
              'no_writes_to_original': True}
    print(json.dumps(R.prior.write(out/'RESULT.json', result), ensure_ascii=False))


if __name__ == '__main__':
    main()
