"""Finite, one-shot cutover and one scoped checkpoint rehearsal."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time

PASSED='passed'
TERMINAL_FAILURE={'failed','blocked','interrupted','reused'}


def now():
    return datetime.now(timezone.utc).isoformat()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def durable(path, value):
    with path.open('x') as f:
        json.dump(value,f,ensure_ascii=False,indent=2,sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())


class Journal:
    def __init__(self,root):
        require(root.resolve()==root and root.parent.is_dir() and not root.exists(),'NEW_EXCLUSIVE_REHEARSAL_RUN')
        root.mkdir()
        self.root=root
        self.series=0

    def record(self,event,**values):
        self.series+=1
        durable(self.root/f'{self.series:03d}_{event}.json',dict(at=now(),event=event,**values))


def wait_until(world, deadline, predicate, reason):
    while True:
        result=predicate()
        if result is not None:
            return result
        require(time.monotonic()<deadline,reason)
        world.sleep()


def clean_rows(snapshot, ids):
    rows=snapshot['rows']
    require(set(rows)<={*ids},'UNEXPECTED_TASK_OR_SECOND_QUEUE')
    require(all(v['identity']==ids[k] for k,v in rows.items()),'TASK_IDENTITY_CHANGED')
    return rows


def old_handoff(world, cutoff):
    def gate():
        s=world.snapshot()
        rows=clean_rows(s,world.old_ids)
        require(set(rows)==set(world.old_ids) and s['owner']==world.old_owner,
                'OLD_QUEUE_MEMBERSHIP_OR_OWNER_DRIFT')
        require(not s['paused'] and not any(r['state'] in TERMINAL_FAILURE|{'paused'} for r in rows.values()),
                'OLD_QUEUE_NOT_NATURALLY_SETTLING')
        status=world.process(world.old_owner['pid'])
        ident=(world.old_owner['pgid'],world.old_owner['start_identity'])
        if status is not None:
            require(status==ident,'OLD_SCHEDULER_PID_IDENTITY_CONFLICT')
            return None
        require(all(r['state']==PASSED and r['pid'] is None for r in rows.values()),
                'OLD_SCHEDULER_GONE_BEFORE_ALL_NINE_PASSED')
        if not world.idle_lock():
            return None
        return dict(native_tasks=world.passed_proofs(rows,world.old_ids),
                    scheduler_exit_code=None,code_status='UNKNOWN_NON_CHILD_EXIT_STATUS',
                    original_owner=world.old_owner,original_process_gone=True,owner_lock_free=True)
    return wait_until(world,cutoff,gate,'OLD_QUEUE_HANDOVER_TIMEOUT')


def gate_pause(world, first, cutoff, journal):
    def gate():
        require(first.poll() is None,'NEW_SCHEDULER_EXITED_BEFORE_ONE_SAFE_PAUSE')
        s=world.snapshot()
        rows=clean_rows(s,world.new_ids)
        if set(rows)!=set(world.new_ids):
            require(set(rows)==set(world.old_ids) and s['owner'] in (world.old_owner,first.identity),
                    'PARTIAL_OR_FOREIGN_ADOPTION')
            return None
        require(s['owner']==first.identity and world.process(first.pid)==
                (first.identity['pgid'],first.identity['start_identity']) and not s['paused'],
                'NEW_SCHEDULER_NOT_SOLE_CURRENT_OWNER')
        require(not any(r['state'] in TERMINAL_FAILURE|{'paused'} for r in rows.values()),
                'NEW_QUEUE_FAILED_OR_EXTERNALLY_PAUSED')
        cp=rows[world.target]
        require(cp['state']!=PASSED and not cp['calculated'],'TARGET_SETTLED_BEFORE_SAFE_PAUSE')
        active={k for k,v in rows.items() if v['state'] in {'running','checking'}}
        if (active!={world.target} or not all(r['state']==PASSED for k,r in rows.items() if k!=world.target)
                or cp['state']!='running' or cp['phase']!='compute'):
            return None
        require(cp['mode']=='fresh' and cp['compute_attempts']==1 and cp['check_attempts']==0,
                'TARGET_NOT_FIRST_ACTUAL_COMPUTE')
        commits=world.bucket_pins(hash_payload=False)
        if len(commits)<world.threshold:
            return None
        require(len(commits)<world.full_buckets,'ALL_BUCKETS_ALREADY_COMMITTED')
        require(world.worker_live(cp),'TARGET_ADAPTER_NOT_LIVE_AND_BOUND')
        return s,commits
    s,before=wait_until(world,cutoff,gate,'SAFE_PAUSE_WINDOW_TIMEOUT')
    world.preflight()
    s2=world.snapshot()
    require(s2==s and first.poll() is None and world.worker_live(s2['rows'][world.target]),
            'PAUSE_CONDITION_CHANGED_BEFORE_REQUEST')
    journal.record('safe_pause_gate',owner=s['owner'],generation=s['generation'],
                   commit_count=len(before),commit_pins=before,sole_active=world.target)
    return s,before


def supervise(world, run_root, hours):
    journal=Journal(run_root)
    cutoff=time.monotonic()+hours*3600
    try:
        world.preflight()
        journal.record('started',real_transition_authorized=world.is_real,scope=world.scope)
        journal.record('old_nine_settled',**old_handoff(world,cutoff))
        world.preflight()
        before_launch=world.snapshot()
        require(before_launch['owner']==world.old_owner and not before_launch['paused']
                and all(r['state']==PASSED for r in before_launch['rows'].values())
                and world.process(world.old_owner['pid']) is None and world.idle_lock(),
                'OLD_STATE_CHANGED_AT_CUTOVER')
        first=world.launch('run',run_root)
        journal.record('first_scheduler_launched',pid=first.pid,identity=first.identity,argv=first.argv)
        gated,before=gate_pause(world,first,cutoff,journal)
        generation=gated['generation']
        pause=world.pause(run_root,first,gated)
        journal.record('pause_command_terminal',**pause)
        require(pause['exit']==0,'NATIVE_PAUSE_COMMAND_FAILED')
        first_code=first.wait(cutoff)
        journal.record('first_scheduler_terminal',pid=first.pid,exit=first_code)
        require(first_code==3 and world.idle_lock(),'FIRST_SCHEDULER_NOT_PAUSED_AND_RELEASED')
        stopped=world.snapshot()
        rows=clean_rows(stopped,world.new_ids)
        task=rows[world.target]
        require(stopped['owner']==first.identity and stopped['paused'] and stopped['generation']==generation+1
                and all(r['state']==PASSED for k,r in rows.items() if k!=world.target)
                and task['state']=='paused' and task['phase']=='compute' and task['compute_attempts']==1
                and task['check_attempts']==0 and task['calculated']==0,'NO_GENUINE_SCOPED_PAUSE')
        stop_proof=world.paused_proof(task)
        frozen=world.bucket_pins(hash_payload=True)
        require(world.threshold<=len(frozen)<world.full_buckets and all(
            frozen.get(k,{}).get('commit')==v['commit'] for k,v in before.items()),'RETAINED_BUCKETS_CHANGED')
        journal.record('original_commits_frozen',buckets=frozen,native_producer=stop_proof,
                       retained_partial=world.pending())
        world.preflight()
        gate2=world.snapshot()
        require(gate2==stopped and world.idle_lock(),'RESUME_GENERATION_OR_OWNER_CHANGED')
        second=world.launch('resume',run_root)
        journal.record('resume_scheduler_launched',pid=second.pid,identity=second.identity,argv=second.argv)
        second_code=second.wait(cutoff)
        journal.record('resume_scheduler_terminal',pid=second.pid,exit=second_code)
        require(second_code==0 and world.idle_lock(),'RESUME_SCHEDULER_FAILED_OR_LOCK_BUSY')
        done=world.snapshot()
        rows=clean_rows(done,world.new_ids)
        require(done['owner']==second.identity and not done['paused'] and done['generation']==generation+1
                and set(rows)==set(world.new_ids) and all(r['state']==PASSED for r in rows.values()),
                'FINAL_13_TASKS_NOT_PASSED')
        result=world.final_result(rows,frozen)
        journal.record('recovery_verified',**result)
        return result
    except BaseException as e:
        journal.record('halted',error=repr(e),retries=0,manual_review_required=True)
        raise
