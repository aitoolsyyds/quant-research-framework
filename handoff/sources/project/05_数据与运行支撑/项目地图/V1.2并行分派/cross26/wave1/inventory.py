"""Read the known Cross26 output owners and identify unbooked full scopes."""
from collections import Counter
from datetime import datetime
import os
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo

from replay_bucket37 import ATTEMPT, FACTOR, GOAL, HERE, TASK, pin, read, referenced, save

AXIS = 'OTHER39_cross26_formal_state_axis_current'
LEDGER_REHEARSAL = HERE / 'LEDGER_REHEARSAL.json'
CANDIDATE = HERE / 'CANDIDATE_cross26.37.2010.json'
PIPE = FACTOR / '本地自动流水线_2026-12-03'
V6 = GOAL / 'cross26_block_continuation_candidate_v6'

sys.path.insert(0, str(PIPE / 'scheduler_v2'))
from processes import process_identity
assert Path(sys.modules['processes'].__file__) == PIPE / 'scheduler_v2/processes.py'


def markers(root):
    accepted_names = {'RESULT_READY.json', 'COMPOSITE_COLLECTION.json', 'ACCEPTED_SCOPE.json', 'SEGMENT_READY.json'}
    for directory, _, files in os.walk(root):
        for name in sorted(accepted_names & set(files)):
            yield Path(directory) / name


def classify(path, scopes, planned):
    data = read(path)
    ready = data.get('composite', data.get('ready', data))
    scope = ready.get('output_scope', ready.get('scope'))
    kind = data.get('status')
    if data.get('origin') != 'REAL' and ready.get('origin') != 'REAL':
        classification = 'NON_FULL_RESULT_MARKER_OR_FIXTURE'
        return dict(path=str(path), status=kind, classification=classification)
    if not isinstance(scope, dict) or not {'year', 'bucket'} <= scope.keys():
        request = ready.get('request')
        scope = referenced(request)['scope'] if request else {}
    task = f"cross26.{scope['bucket']:02d}.{scope['year']}" if {'year', 'bucket'} <= scope.keys() else None
    keys = ready.get('keys')
    if path.name == 'SEGMENT_READY.json':
        classification = 'SEGMENT_READY'
    elif ready.get('sources') == 26 and task in planned and planned[task]['keys'] == keys:
        classification = 'COMPLETE_SIZE_ALREADY_BOOKED' if task in scopes else 'COMPLETE_SIZE_UNBOOKED_VERIFY_SEPARATELY'
    else:
        classification = 'REAL_PARTIAL_OR_OUTSIDE_EXACT_BUCKET_YEAR'
    return dict(path=str(path), task=task, keys=keys, status=kind, classification=classification)


def year_2010(scopes, planned):
    root = GOAL / 'cross26_2010_execution_v1'
    partial = []
    for lane in sorted(root.glob('lane_*')):
        for job in read(lane / 'QUEUE.json')['jobs']:
            bucket = job['bucket']
            task = f'cross26.{bucket:02d}.2010'
            if task in scopes:
                continue
            out = lane / 'outputs' / f'bucket_{bucket:02d}'
            native = lane / 'native' / task
            left = {int(path.name[4:7]) for path in out.glob('part[0-9][0-9][0-9].jsonl.gz')}
            right = {int(path.name[5:8]) for path in out.glob('ranks[0-9][0-9][0-9].json.gz')}
            launch = native / 'compute.launch.json'
            launch_doc = read(launch) if launch.exists() else None
            same_owner = bool(launch_doc and process_identity(launch_doc['pid']) == tuple(launch_doc['identity']))
            assert planned[task]['keys'] == job['keys']
            partial.append(dict(
                task=task, year_keys=job['keys'], tracked_scope_request=job['request'], source_queue=pin(lane / 'QUEUE.json'),
                pair_directory=str(out), paired_offsets=sorted(left & right),
                missing_rank_offsets=sorted(left - right), missing_part_offsets=sorted(right - left),
                native_launch=pin(launch) if launch.exists() else None, old_exact_process_alive=same_owner,
                stopped_or_missing_native_exit=(not (native / 'compute.exit.json').exists()),
                ready_present=(out / 'RESULT_READY.json').exists(), check_present=(out / 'CHECK_RECEIPT.json').exists()
            ))
    assert len(partial) == 22
    return sorted(partial, key=lambda row: row['task'])


def remaining_2016():
    from replay_segment import QUEUE
    queue = read(QUEUE / 'QUEUE.json')
    assert queue['scope'] == 'cross26.00.2016'
    rows = []
    prior = GOAL / 'cross26_2016_independent_execution_v2/years/2016'
    start = read(prior / 'STARTED.json')
    assert process_identity(start['pid']) != tuple(start['identity'])
    for item in queue['jobs']:
        folder = Path(item['directory'])
        plan = referenced(item['plan'])
        assert plan['request'] == queue['request'] and plan['gold'] == queue['gold']
        assert plan['offsets'] == item['offsets'] and plan['expected_keys'] == item['expected_keys']
        assert plan['selected_endpoint_dates'] == sorted(plan['selected_endpoint_dates'])
        output = Path(plan['execution_invocation']['target'])
        old_native = prior / 'native' / f"{queue['scope']}.segment.{item['id']}"
        launch = old_native / 'compute.launch.json'
        same_owner = False
        if launch.exists():
            metadata = read(launch)
            same_owner = process_identity(metadata['pid']) == tuple(metadata['identity'])
        assert not same_owner
        members = sorted(path.name for path in output.iterdir()) if output.is_dir() else []
        completed = (folder / 'COMPLETED.json').exists()
        exit = old_native / 'compute.exit.json'
        status = ('REPLAY_VALIDATED' if completed else
                  'PREVIOUS_LAUNCH_EXIT_UNKNOWN_NO_COMMITTED_OUTPUT' if launch.exists() else 'PLAN_ONLY')
        rows.append(dict(
            segment=item['id'], first=plan['selected_endpoint_dates'][0], last=plan['selected_endpoint_dates'][-1],
            endpoints=len(plan['selected_endpoint_dates']), keys=item['expected_keys'], fixed_samples=item['sample_count'],
            offsets=plan['offsets'], producer_plan=item['plan'], source_output=str(output), output_exists=output.exists(), output_members=members,
            status=status, native_launch=pin(launch) if launch.exists() else None,
            native_exit=pin(exit) if exit.exists() else None, old_exact_process_alive=same_owner
        ))
    assert sum(row['keys'] for row in rows) == 255840 and sum(row['fixed_samples'] for row in rows) == 312
    assert sum(row['endpoints'] for row in rows) == 252
    assert [offset for row in rows for offset in row['offsets']] == list(range(0, 252, 8))
    assert len(rows) == 16 and not any(row['output_members'] for row in rows[1:])
    assert rows[0]['keys'] == 16016 and rows[0]['fixed_samples'] == 38
    return dict(scope=queue['scope'], queue=pin(QUEUE / 'QUEUE.json'), request=queue['request'], gold=queue['gold'],
                old_owner=pin(prior / 'STARTED.json'), input_source_binding=queue['input_source_binding'],
                checked_reuse_segments=1, keys_left=239824, fixed_samples_left=274, endpoints_left=236,
                sections=rows, next_route=dict(entry=str(V6 / 'execution.py'), mode='segment',
                                                validate=str(V6 / 'pair_validation.py'), collect_mode='collect',
                                                dispatch_condition='Moderator order and same V1.2 heavy lock',
                                                separate_working_output_required=True))


def main():
    rehearsal = read(LEDGER_REHEARSAL)
    accepted = set(rehearsal['source_cross26_scope_ids'])
    scope = referenced(read(CANDIDATE)['reference_scope_inventory'])
    planned = {row['scope_id']: row for row in scope['rows']}
    owners = sorted(path for path in GOAL.iterdir() if path.is_dir() and path.name.startswith('cross26'))
    marks = [classify(path, accepted, planned) for root in owners for path in markers(root)]
    marks.extend(classify(path, accepted, planned) for path in markers(PIPE / 'other39_cross26'))
    complete = [row for row in marks if row['classification'] == 'COMPLETE_SIZE_UNBOOKED_VERIFY_SEPARATELY']
    assert [row['task'] for row in complete] == [TASK], complete
    secondary = remaining_2016()
    r = read(ATTEMPT / 'REPLAY.json')
    compute = referenced(r['original']['old_native']['compute']['log'])
    check = referenced(r['original']['old_native']['check']['log'])
    assert compute == r['original']['production_ready'] and check == referenced(r['original']['method'])
    assert referenced(r['native_replay']['log']) == r['replay_receipt']
    status = read(HERE / 'replay_2016_000_008/REPLAY.json')
    sources37 = referenced(r['request'])['sources']
    sources2016 = referenced(secondary['request'])['sources']
    assert sources37 == sources2016
    sample_counts = Counter(witness['key'][2] for witness in referenced(r['gold'])['values'])
    assert len(sample_counts) == 26 and set(sample_counts.values()) == {13}

    process = subprocess.run(['lsof', str(HERE.parents[1] / 'v12-heavy.lock')], capture_output=True, text=True)
    partials = year_2010(accepted, planned)
    save(HERE / 'INVENTORY.json', dict(
        status='EXACT_LOCAL_CROSS26_OWNERS_INVENTORIED',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        paths_scanned=[str(root) for root in owners] + [str(PIPE / 'other39_cross26')],
        marker_counts=dict(Counter(row['classification'] for row in marks)), markers=marks,
        only_complete_unbooked_candidate=complete[0], old_native_output_logs_match_bound_json=True,
        shared_26_source_contracts_identical_for_2010_and_2016=True, fixed_cases_per_source=dict(sample_counts),
        scope_2010_remaining=partials, scope_2016=secondary, secondary_replay=pin(HERE / 'replay_2016_000_008/REPLAY.json'),
        secondary_checked_keys=status['receipt']['full_keys'], secondary_checked_samples=status['receipt']['independent_samples'],
        lock_observation=dict(command=process.args, exit=process.returncode, stdout=process.stdout, stderr=process.stderr,
                              meaning='File descriptors only. No lock was attempted.'),
        no_formal_credit_granted=True
    ))


if __name__ == '__main__':
    assert len(sys.argv) == 1
    main()
