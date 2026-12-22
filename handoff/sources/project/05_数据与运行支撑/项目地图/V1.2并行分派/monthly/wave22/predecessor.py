"""Require actual native waits and positive lock-release evidence for PRICE265 192707."""
from datetime import datetime
import json

from preflight import TECH,REAL_LOCK,checked,need,pin,read
from pair_parent import observed_openers

ISSUER = 'REF_REDACTED'
SCOPE = 'tech265.03.2010.SHARADAR:192707'
TECH_RESULT = TECH/'EXECUTION_RESULT.json'


def positive_release(order,owner,wait,probe,openers):
    st = order['shared_lock']
    wanted = str(REAL_LOCK),st['device'],st['inode']
    need((owner['path'],owner['device'],owner['inode'])==wanted
         and (probe['path'],probe['device'],probe['inode'])==wanted,'PREDECESSOR_LOCK_IDENTITY')
    need(wait['source']=='OWN_SUBPROCESS_WAIT' and wait['exit_code']==0 and wait['pid']==owner['pid']
         and wait['identity']==owner['identity'],'PREDECESSOR_NATIVE_PARENT_WAIT')
    need(probe['method']=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE' and probe['acquired'] is True and probe['closed'] is True
         and probe['pid']!=owner['pid'] and not probe['observed_other_openers_after_close']
         and datetime.fromisoformat(probe['acquired_at'])>=datetime.fromisoformat(wait['exited_at'])
         and datetime.fromisoformat(probe['closed_at'])>=datetime.fromisoformat(probe['acquired_at']),
         'POST_TERMINAL_POSITIVE_RELEASE_PROBE_REQUIRED')
    need(owner['pid'] not in openers,'PREDECESSOR_ORIGINAL_PROCESS_STILL_HOLDS_LOCK')


def validate_live(order,identity):
    named = [r for r in order['predecessors'] if r['scope']==SCOPE]
    need(len(named)==1,'EXACT_192707_PREDECESSOR_REQUIRED')
    item = named[0]
    proof = read(checked(item['verified_terminal_and_release']))
    need(proof['issuer_chat']==ISSUER and proof['scope']==SCOPE and proof['disposition']=='NATIVE_COMPLETE_AND_RELEASED',
         '192707_TERMINAL_NOT_A_CANCELED_RESERVATION')
    terminal = checked(proof['completion_evidence'])
    need(terminal==TECH_RESULT,'192707_ORIGINAL_EXECUTION_RESULT_REQUIRED')
    result = read(terminal)
    need(result['native']==192707 and result['status']=='PASS' and result['former_lease_released'] is True
         and result['new_structurally_checked_keys']==79632 and result['arithmetic']['comparisons']==5292
         and result['arithmetic']['difference_count']==0,'192707_ACTUAL_TERMINAL_COVERAGE')
    source = checked(result['evidence']['journal'])
    need(source==TECH/'TRIALS.jsonl','192707_CANONICAL_EXECUTION_JOURNAL')
    rows = [json.loads(s) for s in source.read_bytes().splitlines()]
    owner, = [r for r in rows if r['event']=='LOCK_ACQUIRED']
    native_slot = read(checked(owner['slot']))
    need(owner['slot']==pin(TECH/'COORDINATOR_SLOT.json') and native_slot['issuer_chat']==ISSUER
         and native_slot['task']==SCOPE and rows[-1]['event']=='LEAVING_LOCK_CONTEXT'
         and any(r['event']=='ALL_READ_BACK' for r in rows) and not any(r['event']=='ERROR' for r in rows)
         and result['actual_acquisition']==owner and (item['pid'],item['identity'])==(owner['pid'],owner['identity']),
         '192707_ORIGINAL_QUEUE_AND_LOCK_OWNER')
    wait_path = checked(proof['supervisor_wait'])
    need(proof['supervisor_wait']==result['evidence']['parent_exit'] and wait_path.is_relative_to(TECH),
         '192707_CANONICAL_PARENT_WAIT_REQUIRED')
    wait = read(wait_path)
    need(wait==result['terminal_supervisor'] and identity(owner['pid'])!=tuple(owner['identity']),
         '192707_ORIGINAL_PARENT_IDENTITY_STILL_LIVE')
    pids = {owner['pid']}
    base = TECH/'2010_03_192707/native'
    current_exit_refs = {'compute':sorted(base.glob('192707_segment*/compute.exit.json')),
                         'check':sorted(base.glob('192707_isolated_check/check.exit.json'))}
    for phase, actual in current_exit_refs.items():
        signed = proof['native_terminals'][phase]
        paths = [checked(ref) for ref in signed]
        need(len(actual)==len(paths)==(6 if phase=='compute' else 1) and sorted(paths)==actual,
             '192707_COMPLETE_NATIVE_SEGMENT_EXIT_SET '+phase)
        for p in paths:
            end = read(p)
            need(end['source']=='OWN_SUBPROCESS_WAIT' and end.get('native_exit',end.get('exit_code'))==0
                 and end.get('reason') is None,'192707_SEGMENT_WAIT_NOT_SUCCESSFUL '+phase)
            pids.add(end['pid'])
    openers = observed_openers(REAL_LOCK)
    need(not (pids & set(openers)),'192707_DESCENDANT_STILL_HOLDS_LEASE')
    positive_release(order,owner,wait,read(checked(proof['release_probe'])),openers)
    return item['verified_terminal_and_release']
