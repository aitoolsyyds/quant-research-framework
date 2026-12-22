"""Run native Python refusal probes with shared lock access and factor launches trapped."""
import json
from pathlib import Path
import subprocess
import sys

import board032 as board
from prepare import now, pin, read, referenced, save
from rehearse_post import AXIS, OFFICIAL, S, reconcile

CHILD = r'''
import json, os, sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import board032 as m
probe=sys.argv[2]
def forbid(event,args):
    if event=='open' and isinstance(args[0],(str,bytes)) and os.path.abspath(os.fsdecode(args[0]))==str(m.LOCK):
        raise AssertionError('shared lock file opened by a refusal test')
    if event=='fcntl.flock':
        raise AssertionError('flock attempted by a refusal test')
    if event=='subprocess.Popen' and Path(os.fsdecode(args[0])).name not in {'lsof','ps'}:
        raise AssertionError('producer or checker launch attempted by a refusal test')
sys.addaudithook(forbid)
if probe in ('no-slot','wait-no-slot'):
    sys.argv=[str(m.HERE/'board032.py'),'wait' if probe=='wait-no-slot' else 'run']
elif probe=='readback':
    sys.argv=[str(m.HERE/'board032.py'),'observe']
elif probe=='unrelated-file':
    m.SLOT=m.HERE/'PREFLIGHT.json'
    sys.argv=[str(m.HERE/'board032.py'),'run','--slot-sha256',m.pin(m.SLOT)['sha256']]
elif probe=='actual-failed-check':
    src=m.read(m.HERE.parent/'wave3/RESULT.json')
    proof=dict(completion_evidence=m.pin(m.HERE.parent/'wave3/RESULT.json'),
               native_terminals={'compute':[src['native_compute_exit']],'check':[src['native_check_exit']]})
    try:
        m.verify_completion(proof)
    except m.NotReady as err:
        print(json.dumps({'status':'REFUSED','reason':str(err)}))
        raise SystemExit(75)
    raise AssertionError('upstream check exit 1 passed')
raise SystemExit(m.main())
'''


def main():
    wave = board.HERE
    checks = []
    expect = {
        'no-slot': 'COORDINATOR_SLOT_MISSING',
        'wait-no-slot': 'COORDINATOR_SLOT_MISSING',
        'readback': None,
        'unrelated-file': 'COORDINATOR_SCOPE_GRANT_REQUIRED',
        'actual-failed-check': 'PREDECESSOR_NATIVE_NOT_CLEAN: check',
    }
    for case, reason in expect.items():
        command = [sys.executable, '-B', '-c', CHILD, str(wave), case]
        result = subprocess.run(command, text=True, capture_output=True, check=False)
        assert result.returncode == 75 and not result.stderr, (case, result.returncode, result.stderr, result.stdout)
        body = json.loads(result.stdout)
        if reason is not None:
            assert body['reason'] == reason, body
        else:
            assert body['ready_to_try_existing_lock'] is False and not body['slot_exists']
            assert body['existing_lock']['observed_open_pids'], 'Expected an active real lease owner for this case'
            assert not body['new_owner_exists']
        checks.append(dict(case=case, native_process_exit=result.returncode, response=body,
                           no_open_of_shared_lock=True, no_flock=True, no_native_compute_or_check=True))

    assert not board.SLOT.exists() and not board.OWNER.exists() and not board.NATIVE.exists()
    assert not (wave / 'LOCK_ACQUIRED.json').exists()
    staged = read(wave / 'PREFLIGHT.json')
    assert referenced(staged['prepared_plan']) == board.frozen_plan()
    official, _ = reconcile(S.snapshot(OFFICIAL))
    assert board.SCOPE not in official[AXIS]['accepted_scopes']
    fields = dict(
        file=str(board.SLOT), supplied_hash_arg='--slot-sha256 <由中控交办的真实文件 SHA-256>',
        authority='未生成时隙或放行文件。须由中控交付实际时隙文件和 SHA-256。',
        receipt_keys=['issuer_chat', 'decision', 'task', 'output_owner', 'prepared_plan',
                      'start_at', 'end_at', 'predecessors'],
        issuer_chat=board.COORDINATOR, decision='RUN_THIS_SEGMENT_IN_EXISTING_QUEUE', scope=board.TASK,
        output_owner=str(board.OWNER), prepared_plan=pin(board.PLAN),
        predecessor_keys=['scope', 'registration', 'resolution'],
        ordered_predecessors=[row['scope'] for row in staged['queue']['ordered_dependencies']],
        per_predecessor_disposition=['NATIVE_COMPLETE_AND_RELEASED', 'COORDINATOR_RELEASED_RESERVATION'],
        native_completion_requires=['completion_evidence', 'native_terminals.compute', 'native_terminals.check']
    )
    report = dict(
        status='PREPARED_AND_LIVE_REFUSALS_VERIFIED_NO_SLOT_NO_LOCK_NO_PRODUCTION',
        at=now(), scope=board.TASK, launcher=pin(wave / 'board032.py'), refusal_probe=pin(__file__),
        preflight=pin(wave / 'PREFLIGHT.json'), plan=pin(board.PLAN),
        actual_later_run_syntax=['.venv-qlib/bin/python', '-B', '-u', str(wave / 'board032.py'), 'run',
                                 '--slot-sha256', '<moderator-provided-sha>'],
        actual_later_wait_syntax=['.venv-qlib/bin/python', '-B', '-u', str(wave / 'board032.py'), 'wait',
                                  '--slot-sha256', '<moderator-provided-sha>'],
        slot_contract=fields, exact_204_frozen_pins=True, fixed_state_samples=21, expected_keys=15808,
        native_refusals=checks,
        side_effects=dict(real_slot_created=False, shared_flock_attempts=0, producer_launches=0,
                          checker_launches=0, board_owner_created=False, formal_writes=0, clickup_writes=0),
        formal_axis=dict(accepted_bucket_years=official[AXIS]['accepted_bucket_years'],
                         accepted_keys=official[AXIS]['accepted_keys'], new_scope_credit=0),
    )
    path = wave / 'RESULT.json'
    save(path, report)
    assert read(path) == report
    print(pin(path))
    for row in checks:
        print(row['case'], row['native_process_exit'],
              row['response'].get('reason', row['response'].get('existing_lock', {}).get('observed_open_pids')))


if __name__=='__main__':
    main()
