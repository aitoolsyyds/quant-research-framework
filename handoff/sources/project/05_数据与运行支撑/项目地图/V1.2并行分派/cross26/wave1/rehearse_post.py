"""Run the original Cross26 event and recovery on two disposable ledger copies."""
import csv
from collections import Counter
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType
from zoneinfo import ZoneInfo

from replay_bucket37 import ATTEMPT, FACTOR, GOAL, HERE, TASK, pin, referenced, read, save

BASE = GOAL / 'cross26_composite_adoption_candidate_v1/formal.py'
LEGACY = GOAL / 'cross26_2010_collection_v1/post.py'
SCOPE = GOAL / 'cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json'
META = FACTOR / 'V1.2全量验收'
TRIALS = HERE / 'ledger_rehearsal_v2'
REPLAY = ATTEMPT / 'REPLAY.json'
CANDIDATE = HERE / 'CANDIDATE_cross26.37.2010.json'
STOP_CODE = 86


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


posting = load(BASE, '_frozen_cross26_post')
L, S, AXIS, EVENT = posting.L, posting.S, posting.AXIS, posting.EVENT
commit = FunctionType(L.commit.__code__, L.commit.__globals__ | {'changes': posting.changes})
OFFICIAL = S.CTL


def reconcile(snapshot):
    raw = snapshot['raw']
    progress = json.loads(raw[L.PROGRESS])
    events = [json.loads(line) for line in raw[L.EVENTS].splitlines()]
    axis = progress[AXIS]
    scopes = axis['accepted_scopes']
    selected = [event for event in events if event.get('event') == EVENT]
    by_task = {event['task_id']: event for event in selected}
    assert len(selected) == len(by_task) == len(scopes) == axis['accepted_bucket_years']
    assert set(by_task) == set(scopes)
    states = Counter()
    for task, row in scopes.items():
        event = by_task[task]
        assert event['slots'] == [task]
        assert (event['evidence'], event['keys'], event['samples'], event['states'],
                event['finite_arithmetic_samples']) == (
                    row['evidence'], row['keys'], row['prespecified_cases'], row['states'],
                    row['finite_arithmetic_cases'])
        assert sum(row['states'].values()) == row['keys']
        states.update(row['states'])
    assert dict(states) == axis['states']
    assert sum(row['keys'] for row in scopes.values()) == axis['accepted_keys']
    assert sum(row['prespecified_cases'] for row in scopes.values()) == axis['prespecified_state_cases']
    assert axis['finite_arithmetic_sample_cases'] == 0
    assert axis['accepted_usable_factor_definitions'] == 0
    assert axis['planned_bucket_years'] == 1024 and axis['planned_keys'] == posting.TOTAL
    occupied = [event for event in events if event.get('task_id') == TASK or TASK in (event.get('slots') or [])]
    assert len(occupied) == int(TASK in scopes) and all(event.get('event') == EVENT for event in occupied)
    return progress, occupied


def fingerprint(snapshot):
    return {name: L.sha(raw) for name, raw in snapshot['raw'].items()}


def make_candidate():
    evidence = pin(REPLAY)
    replay = referenced(evidence)
    receipt = referenced(replay['replay_receipt'])
    assert replay['task'] == TASK and receipt == replay['replay_result']
    assert receipt['complete'] and receipt['status'] == 'passed' and receipt['differences'] == 0
    assert replay['prespecified_state_samples'] == 338 and replay['keys'] == 257582
    checked_scope = pin(SCOPE)
    scope_plan = referenced(checked_scope)
    assert scope_plan['scope_count'] == 1024 and scope_plan['keys'] == posting.TOTAL
    (scope,) = [row for row in scope_plan['rows'] if row['scope_id'] == TASK]
    assert scope['keys'] == replay['keys'] == scope['qualified_security_dates'] * 26
    request = referenced(replay['request'])
    gold = referenced(replay['gold'])
    sample = referenced(gold['sample_plan'])
    expected = Counter(tuple(case['key']) for case in gold['values'])
    assert expected == Counter(tuple(case['key']) for case in sample['samples'])
    before = {tuple(key) for key in sample['baseline_sample_keys']}
    extra = {tuple(row['key']) for row in sample['explicit_supplement_cases']}
    assert len(before) == 312 and len(extra) == 26 and not before & extra and before | extra == set(expected)
    assert all(key[0] == '2010-12-31' for key in extra)
    assert len({key[2] for key in extra}) == 26
    assert all(not value for value in (gold['production_operators_imported'], gold['production_factor_results_opened'],
                                      gold['finite_arithmetic_cases'], gold['efficacy_authorized']))
    catalog_ref = read(META / 'factor_scope_readback.json')['catalog']
    catalog_path = FACTOR.parent / catalog_ref['path']
    assert pin(catalog_path)['sha256'] == catalog_ref['sha256']
    catalog = read(catalog_path)
    register = META / 'frozen_component_register.csv'
    with register.open(encoding='utf-8-sig') as handle:
        rows = {(row['source_id'], row['component']): row for row in csv.DictReader(handle)}
    contracts = []
    for source in request['sources']:
        sid = source['source_id']
        row = rows[(sid, 'raw')]
        entry = catalog['records'][sid]
        assert entry['source_version'] == source['source_version']
        assert entry['effective_project_version'] == source['project_version'] == row['frozen_version']
        assert entry['batch_id'] == row['batch'] == 'DYNAMIC34'
        contracts.append(dict(source_id=sid, component='raw', version=source['project_version'],
                              source_version=source['source_version'], kernel=source['kernel'],
                              register_contract_hash=row['catalog_contract_hash']))
    assert len({contract['source_id'] for contract in contracts}) == len(contracts) == 26
    assert {key[2] for key in expected} == {contract['source_id'] for contract in contracts}

    save(CANDIDATE, dict(
        status='FULL_CROSS26_BUCKET_YEAR_CANDIDATE_PENDING_MODERATOR_ACCEPTANCE',
        candidate_id='V12-CROSS26-W1-2010-B37', task=TASK, scope=replay['scope'],
        keys=replay['keys'], states=replay['states'], prespecified_state_samples=338,
        samples=dict(original=312, frozen_supplement=26, plan=gold['sample_plan']),
        finite_arithmetic_sample_cases=0, accepted_usable_factor_definitions=0,
        all_keys_independent_arithmetic=False, full_reference_pool_confirmed=False, efficacy_authorized=False,
        formal_posted=False, effects=False, replay=evidence, reference_scope=scope,
        reference_scope_inventory=checked_scope, catalog=pin(catalog_path), freeze_register=pin(register),
        source_contracts=contracts, posting_changes=pin(BASE)
    ))


def record():
    evidence = pin(CANDIDATE)
    root = referenced(evidence)
    assert root['task'] == TASK and root['keys'] == 257582 and root['prespecified_state_samples'] == 338
    assert referenced(root['replay'])['prespecified_state_samples'] == root['prespecified_state_samples']
    return dict(task=TASK, root_document=root, evidence=evidence, keys=root['keys'],
                states=root['states'], prespecified_cases=root['prespecified_state_samples'])


def trial_paths(scenario):
    assert scenario in ('before_events', 'after_events')
    local = TRIALS / scenario
    assert local.resolve() == local
    return local / 'ledger', local / 'journal'


def interrupt(scenario):
    ctl, work = trial_paths(scenario)
    stop_on = L.EVENTS if scenario == 'before_events' else L.PROGRESS

    def hook(filename):
        if filename == stop_on:
            os._exit(STOP_CODE)

    with L.writer(work):
        before = S.snapshot(ctl)
        reconcile(before)
        commit(ctl, work, before, [record()], before_replace=hook)
    raise RuntimeError('Interruption point not reached')


def trial(scenario, before, candidate):
    ctl, work = trial_paths(scenario)
    ctl.mkdir(parents=True)
    for name, contents in before['raw'].items():
        (ctl / name).write_bytes(contents)
    command = [sys.executable, '-B', str(Path(__file__).resolve()), 'interrupt', scenario]
    native = subprocess.run(command, capture_output=True, text=True, check=False)
    save(ctl.parent / 'INTERRUPT.json', dict(argv=command, exit=native.returncode,
                                              stdout=native.stdout, stderr=native.stderr))
    assert native.returncode == STOP_CODE, native.stderr
    journal = read(work / 'active.json')
    assert journal['tasks'] == [TASK] and journal['before'] == fingerprint(before)
    save(ctl.parent / 'SAVED_JOURNAL.json', journal)
    partial = S.snapshot(ctl)
    hashes = fingerprint(partial)
    expected_hashes = dict(journal['before'])
    if scenario == 'after_events':
        expected_hashes[L.EVENTS] = journal['after'][L.EVENTS]
    assert hashes == expected_hashes
    with L.writer(work):
        assert L.recover(ctl, work) == [TASK]
        after = S.snapshot(ctl)
        assert fingerprint(after) == journal['after']
        assert L.recover(ctl, work) is None
        assert commit(ctl, work, after, [candidate], before_replace=lambda _: None) == []
    assert fingerprint(S.snapshot(ctl)) == fingerprint(after)
    assert not (work / 'active.json').exists() and not (work / 'staging').exists()

    old_progress, old_events = reconcile(before)
    new_progress, new_events = reconcile(after)
    old_axis, new_axis = old_progress.pop(AXIS), new_progress.pop(AXIS)
    assert old_progress == new_progress and not old_events and len(new_events) == 1
    assert before['raw'][L.INDEX] == after['raw'][L.INDEX]
    assert after['raw'][L.EVENTS].startswith(before['raw'][L.EVENTS])
    new_scope = new_axis['accepted_scopes'].pop(TASK)
    assert old_axis['accepted_scopes'] == new_axis['accepted_scopes']
    assert new_scope['evidence'] == candidate['evidence']
    assert new_axis['accepted_bucket_years'] == old_axis['accepted_bucket_years'] + 1
    assert new_axis['accepted_keys'] == old_axis['accepted_keys'] + 257582
    assert new_axis['prespecified_state_cases'] == old_axis['prespecified_state_cases'] + 338
    assert new_axis['states'] == {'HELD': new_axis['accepted_keys']}
    try:
        posting.changes(ctl, after, [candidate | {'evidence': pin(REPLAY)}])
    except AssertionError:
        conflict_refused = True
    else:
        raise AssertionError('Different evidence unexpectedly passed duplicate check')
    return dict(scenario=scenario, native_interrupt=pin(ctl.parent / 'INTERRUPT.json'),
                before=fingerprint(before), interrupted=hashes, recovered=fingerprint(after),
                recovery_added=[TASK], repeat_added=[], conflicting_evidence_refused=conflict_refused,
                event=new_events[0], fiscal_index_unchanged=True, other_progress_unchanged=True,
                after_rollup={k: v for k, v in new_axis.items() if k != 'accepted_scopes'})


def main():
    assert not TRIALS.exists()
    first = S.snapshot(OFFICIAL)
    before = S.snapshot(OFFICIAL)
    assert first == before, 'Shared ledger changed during both read-only snapshots'
    progress, old_events = reconcile(before)
    assert not old_events and TASK not in progress[AXIS]['accepted_scopes']
    if not CANDIDATE.exists():
        make_candidate()
    candidate = record()
    reports = [trial(scenario, before, candidate) for scenario in ('before_events', 'after_events')]
    sys.path.insert(0, str(LEGACY.parent))
    legacy = load(LEGACY, '_legacy_cross26_same_312_batch_only')
    after_ctl, _ = trial_paths('after_events')
    after_scope = json.loads(S.snapshot(after_ctl)['raw'][L.PROGRESS])[AXIS]['accepted_scopes']
    try:
        legacy.metric(after_scope)
    except ValueError as exc:
        assert str(exc) == 'SCOPED_STATE_COUNTS'
        old_batch_error = str(exc)
    else:
        raise AssertionError('The 312-only legacy batch unexpectedly accepted the 338-sample record')
    final = S.snapshot(OFFICIAL)
    final_progress, final_events = reconcile(final)
    assert not final_events and final_progress[AXIS] == progress[AXIS]
    save(HERE / 'LEDGER_REHEARSAL.json', dict(
        status='ORIGINAL_CROSS26_TRANSACTION_RECOVERY_VALIDATED_ON_COPIES',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(), candidate=candidate['evidence'],
        source_ledger_readback={name: str(OFFICIAL / name) for name in L.NAMES},
        source_before=fingerprint(before), source_after=fingerprint(final),
        source_cross26_before={k: v for k, v in progress[AXIS].items() if k != 'accepted_scopes'},
        source_cross26_scope_ids=sorted(progress[AXIS]['accepted_scopes']),
        same_shared_ledger_bytes_at_final_readback=first == final, trials=reports,
        legacy_312_only_batch=dict(program=pin(LEGACY), observed_error=old_batch_error),
        original_dynamic_post=pin(BASE), original_ledger_transaction=pin(Path(L.__file__)),
        official_added=[], publisher_called=False
    ))


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'interrupt':
        interrupt(sys.argv[2])
    else:
        assert len(sys.argv) == 1
        main()
