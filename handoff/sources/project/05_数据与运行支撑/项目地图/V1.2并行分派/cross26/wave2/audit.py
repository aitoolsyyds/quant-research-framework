"""Reconcile original Cross26 composite buckets to the live formal state ledger."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
WAVE1 = HERE.parent / 'wave1'
sys.path.insert(0, str(WAVE1))
from inventory import classify, markers
from replay_bucket37 import FACTOR, GOAL, pin, read, referenced, save
from rehearse_post import AXIS, EVENT, L, OFFICIAL, S, fingerprint, reconcile
from pair_validation import inventory

YEARS = {'2011', '2012', '2013', '2014', '2015', '2016', '2024', '2025'}
SCOPES = {'cross26.00.2024', 'cross26.00.2025', 'cross26.00.2012', 'cross26.00.2013',
          'cross26.00.2014', 'cross26.00.2015', 'cross26.00.2011', 'cross26.01.2011',
          'cross26.02.2011', 'cross26.03.2011'}
TASK_B37 = 'cross26.37.2010'
CHECKED_INODES = {}


def archive_member(ref):
    path = Path(ref['path'])
    assert path.is_relative_to(GOAL) and path.resolve() == path
    status = path.stat()
    revision = (status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns)
    expected = (ref['bytes'], ref['sha256'])
    if revision not in CHECKED_INODES:
        digest = sha256()
        with path.open('rb') as handle:
            for block in iter(lambda: handle.read(2 << 20), b''):
                digest.update(block)
        assert status.st_size == path.stat().st_size == ref['bytes']
        assert status.st_mtime_ns == path.stat().st_mtime_ns
        CHECKED_INODES[revision] = (status.st_size, digest.hexdigest())
    assert CHECKED_INODES[revision] == expected, path


def verify_native(exit_ref, launch_ref=None, expected_pid=None, expected_exit=0):
    exit = referenced(exit_ref)
    launch_path = Path(exit_ref['path']).with_name(Path(exit_ref['path']).name.replace('.exit.', '.launch.'))
    launch_ref = launch_ref or pin(launch_path)
    launch = referenced(launch_ref)
    assert exit['pid'] == launch['pid'] and exit['identity'] == launch['identity']
    if expected_pid is not None:
        assert exit['pid'] == expected_pid
    assert exit['source'] == 'OWN_SUBPROCESS_WAIT' and type(exit['native_exit']) is int
    if expected_exit == 0:
        assert exit['native_exit'] == 0 and exit['reason'] is None
    else:
        assert exit['native_exit'] != 0
    assert exit['peak_sampled_rss'] <= launch['rss_cap']
    return exit


def verify_group(group, ready, dates, expected_samples):
    base = group.get('record', group)
    proof = referenced(base['proof'])
    partial = referenced(proof['partial_check'])
    scope = ready['output_scope']
    assert partial['scope'] == scope
    if group.get('category') == 'ORPHAN_ARTIFACT_EXIT_UNKNOWN':
        assert proof['scope'] in (scope, f"cross26.{scope['bucket']:02d}.{scope['year']}")
    else:
        assert proof['scope'] == scope
    assert proof['request'] == ready['request'] and proof['full_output_endpoints'] == sum(map(len, dates.values()))
    days = {day for offset in proof['offsets'] for day in dates[offset]}
    assert set(partial['selected_days']) == days
    assert partial['differences'] == 0 and partial['complete'] is False
    assert partial['full_keys'] == proof['keys'] and partial['states'] == {'HELD': proof['keys']}
    assert partial['independent_samples'] == sum(expected_samples.get(day, 0) for day in days)
    if 'completion' in group:
        referenced(group['completion'])
    older_exit = None
    if group.get('category') == 'ORPHAN_ARTIFACT_EXIT_UNKNOWN':
        origin = referenced(proof['artifact'])
        referenced(proof['root_adoption'])
        assert proof['original_compute_exit'] is origin['original_exit'] is None
        assert origin['files'] == proof['pairs'] and origin['report'] == proof['partial_check']
        (found,) = Path(proof['artifact']['path']).parent.glob('native/**/check.exit.json')
        native_ref = pin(found)
        verify_native(native_ref, expected_pid=origin['pid'])
    else:
        native_ref = base['check_exit']
        verify_native(native_ref, base['check_launch'], expected_pid=proof['validation_pid'])
        assert proof['kind'] in {'NEW_NATIVE_SEGMENT', 'FAILED_ORIGINAL_PREFIX'}
        expected_exit = 0 if proof['kind'] == 'NEW_NATIVE_SEGMENT' else -1
        older_exit = verify_native(proof['exit'], proof['launch'], expected_exit=expected_exit)['native_exit']
    return dict(offsets=proof['offsets'], keys=proof['keys'], fixed_samples=partial['independent_samples'],
                provenance=proof['kind'], old_compute_exit=older_exit, check_exit=native_ref,
                files=proof['pairs'], gold=proof['gold'])


def verify_collection(task, official, freeze, versions):
    accepted_ref = official[task]['evidence']
    accepted = referenced(accepted_ref)
    result = referenced(accepted['result']) if 'result' in accepted else None
    collection_ref = accepted.get('collection') if result is None else result['collection']
    collection = referenced(collection_ref)
    ready = collection['composite']
    scope = ready['output_scope']
    assert task == f"cross26.{scope['bucket']:02d}.{scope['year']}"
    full_ref = result['full_check'] if result else collection['full_check']
    full = referenced(full_ref)
    assert full['status'] == 'passed' and full['complete'] is True and full['differences'] == 0
    assert full['scope'] == scope == accepted['scope']
    assert full['full_keys'] == ready['keys'] == accepted['keys'] == official[task]['keys'] == freeze[task]['keys']
    assert full['independent_samples'] == accepted['prespecified_state_samples'] == official[task]['prespecified_cases']
    assert full['states'] == ready['states'] == official[task]['states'] == {'HELD': ready['keys']}
    check_ref = accepted.get('check_exit') or accepted.get('collect_exit') or accepted['native_exit']
    check_launch = accepted.get('check_launch') or accepted.get('collect_launch')
    final_exit = verify_native(check_ref, check_launch,
                              expected_pid=result['pid'] if result else ready['metadata_merge_pid'])
    original_full_status = 'full_check_matches_formal'
    if result and collection['full_check'] != full_ref:
        earlier = referenced(collection['full_check'])
        assert earlier == full
        original_full_status = 'earlier_collection_comparison_matches_later_native_readback'
    assert final_exit['native_exit'] == 0

    request = referenced(ready['request'])
    assert ready['origin'] == 'REAL' and ready['sources'] == 26 and request['scope'] == scope
    requested_versions = {row['source_id']: row['project_version'] for row in request['sources']}
    assert requested_versions == versions
    capsule = referenced(ready['shared_manifest'])
    assert capsule['request'] == ready['request']
    offsets = list(range(0, scope['output_sessions'], 8))
    dates, total = inventory(request, offsets)
    assert total == scope['output_sessions'] and len(offsets) == 32
    pairs = collection['source_member_mapping']
    originals = []
    assert len(ready['files']) == len(pairs) == 64
    for index, pair in enumerate(pairs):
        a, b = pair['original'], pair['merged']
        assert b == ready['files'][index]
        assert a['bytes'] == b['bytes'] and a['sha256'] == b['sha256']
        assert Path(a['path']).name == Path(b['path']).name
        archive_member(a)
        archive_member(b)
        originals.append(a)
    assert [Path(ref['path']).name for ref in originals] == [
        name for offset in offsets for name in (f'part{offset:03d}.jsonl.gz', f'ranks{offset:03d}.json.gz')
    ]

    original_proofs = ready['actual_native_provenance']
    first = original_proofs[0].get('record', original_proofs[0])
    gold_ref = referenced(first['proof'])['gold']
    gold = referenced(gold_ref)
    keys = {tuple(row['key']) for row in gold['values']}
    assert len(keys) == len(gold['values']) == full['independent_samples']
    assert all(row['state'] == 'HELD' and row['exact'] is None for row in gold['values'])
    expected_samples = Counter(key[0] for key in keys)
    groups = [verify_group(group, ready, dates, expected_samples) for group in original_proofs]
    assert all(group['gold'] == gold_ref for group in groups)
    assert Counter(offset for group in groups for offset in group['offsets']) == Counter(offsets)
    assert sum(group['keys'] for group in groups) == ready['keys']
    assert sum(group['fixed_samples'] for group in groups) == len(keys)
    def member_key(ref):
        return ref['path'], ref['bytes'], ref['sha256']

    assert Counter(map(member_key, originals)) == Counter(
        member_key(ref) for group in groups for ref in group['files']
    )
    return dict(
        task=task, classification='ALREADY_BOOKED_FULL_BUNDLE_NO_INCREMENT',
        official_acceptance=accepted_ref, collection=collection_ref, independent_full_check=full_ref,
        full_check_exit=check_ref, earlier_collection_comparison=original_full_status,
        request=ready['request'], gold=gold_ref, inputs=ready['shared_manifest'],
        sessions=total, keys=ready['keys'], fixed_samples=len(keys), states=ready['states'],
        offsets=offsets, archive_members_hash_verified=len(pairs),
        original_and_merged_member_path_bindings=2 * len(pairs),
        compressed_bytes=sum(ref['bytes'] for ref in originals), groups=groups,
        finite_arithmetic_sample_cases=0, new_formal_credit=0
    )


def examine_unbooked_segment_markers(rows, accepted, targets):
    pending = []
    for row in rows:
        task = row.get('task') or ''
        if not task or task in accepted or task.split('.')[-1] not in YEARS:
            continue
        marker = Path(row['path'])
        ready = read(marker)
        offset = ready.get('offsets', [])
        owner = marker.parent.parent
        is_completed = (owner / 'COMPLETED.json').is_file()
        pending.append(dict(
            task=task, frozen_year_keys=targets[task]['keys'], status=row['classification'],
            marker=pin(marker), offsets=offset, keys=row['keys'], completion_exists=is_completed
        ))
    return pending


def main():
    before = S.snapshot(OFFICIAL)
    progress, first_event = reconcile(before)
    axis = progress[AXIS]
    accepted = axis['accepted_scopes']
    prior = WAVE1 / 'FORMAL_ACCEPTANCE_2010_B37.json'
    formal = read(prior)
    assert formal['event'] == first_event[0] and len(first_event) == 1
    assert axis['accepted_keys'] == formal['progress']['accepted_keys'] == 14404390
    assert axis['accepted_bucket_years'] == 52 and axis['prespecified_state_cases'] == 16250
    candidate = referenced(formal['event']['evidence'])
    frozen = referenced(candidate['reference_scope_inventory'])
    planned = {row['scope_id']: row for row in frozen['rows']}
    versions = {row['source_id']: row['version'] for row in candidate['source_contracts']}

    owners = sorted(path for path in GOAL.iterdir() if path.is_dir() and path.name.startswith('cross26'))
    owners.append(FACTOR / '本地自动流水线_2026-12-03/other39_cross26')
    owners.extend([FACTOR / 'V1.2全量验收', HERE.parents[1] / 'cross', WAVE1])
    rows = [classify(path, accepted, planned) for owner in owners for path in markers(owner)]
    new_full = [row for row in rows if row['classification'] == 'COMPLETE_SIZE_UNBOOKED_VERIFY_SEPARATELY']
    assert not new_full, new_full
    full_scopes = {row['task'] for row in rows if row['classification'] == 'COMPLETE_SIZE_ALREADY_BOOKED'
                   and row['task'].split('.')[-1] in YEARS}
    assert full_scopes == SCOPES
    booked = [verify_collection(task, accepted, planned, versions) for task in sorted(full_scopes)]
    pending = examine_unbooked_segment_markers(rows, accepted, planned)
    assert {row['task'] for row in pending} == {'cross26.00.2016', 'cross26.05.2011'}
    (partial_2016,) = [row for row in pending if row['task'] == 'cross26.00.2016']
    assert partial_2016['offsets'] == [0, 8] and partial_2016['keys'] == 16016 and partial_2016['completion_exists']
    (partial_2011,) = [row for row in pending if row['task'] == 'cross26.05.2011']
    assert partial_2011['keys'] == 30 and not partial_2011['completion_exists']

    failed_owner = GOAL / 'cross26_037_memory_recovery_execution_v1'
    no_output = sorted((failed_owner / 'production_output').iterdir())
    assert not no_output
    failure = pin(failed_owner / 'FAILED.json')
    fail_ref = next((failed_owner / 'native').glob('cross26.04.2011*/compute.exit.json'))
    assert referenced(pin(fail_ref))['native_exit'] != 0
    assert not list((failed_owner / 'native').glob('cross26.04.2011*/check.exit.json'))

    # Directory descriptors give visibility without acquiring the scheduler's shared lock.
    lock = HERE.parents[1] / 'v12-heavy.lock'
    lsof = subprocess.run(['lsof', str(lock)], capture_output=True, text=True)
    final = S.snapshot(OFFICIAL)
    current, _ = reconcile(final)
    assert current[AXIS] == axis
    save(HERE / 'SCOPE_AUDIT.json', dict(
        status='NO_ADDITIONAL_COMPLETE_UNBOOKED_SCOPE_IN_SEARCHED_OWNERS',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        official=dict(first_round_formal_acceptance=pin(prior), before=fingerprint(before),
                      after=fingerprint(final), buckets=axis['accepted_bucket_years'],
                      keys=axis['accepted_keys'], fixed_state_samples=axis['prespecified_state_cases']),
        marker_counts=dict(Counter(row['classification'] for row in rows)), markers_examined=len(rows),
        owners=[str(owner) for owner in owners], focused_years=sorted(YEARS),
        booked_full_bundles=booked,
        new_full_bundles=[], partial_unbooked_markers=pending,
        blocked_2011_B04=dict(failure=failure, native_exit=pin(fail_ref), output_members=[], formal_credit=0),
        coverage_limits=dict(other_ns2_buckets_input_dirs={
            str(year): sorted(path.name for path in (GOAL / f'cross26_ns2_input_candidate_v1/scopes/{year}').iterdir()
                              if path.is_dir()) for year in (2024, 2025)
        }, frozen_plan_is_not_artifact=True),
        hash_census=dict(logical_original_and_merged_paths=sum(row['original_and_merged_member_path_bindings'] for row in booked),
                         distinct_inodes_hashed=len(CHECKED_INODES),
                         bytes_hashed=sum(n[0] for n in CHECKED_INODES.values())),
        lock_probe=dict(command=lsof.args, exit=lsof.returncode, stdout=lsof.stdout, stderr=lsof.stderr,
                        acquired=False),
        writes_to_original_or_formal=0, producer_runs=0, formal_credit=0
    ))


if __name__ == '__main__':
    assert len(sys.argv) == 1
    main()
