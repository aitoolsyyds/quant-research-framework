"""Prepare or launch the frozen 032_040 segment after explicit coordinator admission."""
import argparse
from copy import deepcopy
from datetime import datetime
import fcntl
from functools import partial
import json
import os
from pathlib import Path
from subprocess import Popen, PIPE, run as invoke
import sys
import time
from types import FunctionType, SimpleNamespace

HERE = Path(__file__).resolve().parent
WAVE3 = HERE.parent / 'wave3'
WAVE5 = HERE.parent / 'wave5'
sys.path.insert(0, str(WAVE3))
from prepare import GOAL, LOCK, doc, lock_state, now, pin, read, referenced, save
from run_segment import RELEASE, binding, program_contract, segment_invocation
from execution import context, full_scope_output_budget
from rehearse_post import AXIS, OFFICIAL, S, reconcile
from resume_wait import process_identity

FACTOR = GOAL.parent
SOURCE = WAVE5 / 'RESULT.json'
SCOPE = 'cross26.00.2016'
TASK = SCOPE + '.segment.032_040'
OWNER = FACTOR / 'V1.2全量验收/cross26_wave5_2016_00_offsets032_040_run_001'
OUTPUT = OWNER / 'output'
PARALLEL = HERE.parents[1]
COORDINATOR = 'REF_REDACTED'
SLOT = HERE / 'COORDINATOR_SLOT.json'
PLAN = HERE / 'PREPARED_PLAN.json'
NATIVE = HERE / 'native' / TASK
QUEUED = (
    ('fiscal162.201712.201801', 'fiscal/wave11/QUEUE_REATTACH_NATIVE_READBACK.json'),
    ('month61.33.2012', 'monthly/wave12/REAL_CONTROL_IDENTITIES.json'),
    ('other39-daily6.51.2023', 'daily6/wave6/BOARD_CROSS_SUCCESS_FISCAL_NATIVE_ADMISSION.json'),
    ('tech265.03.2010.SHARADAR:192451', 'technical/wave8/RESULT.json'),
)


class NotReady(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise NotReady(reason)


def frozen_plan():
    source = read(SOURCE)
    pre = source['next_preflight']
    ref = pre['segment']['original_producer_plan']
    base = referenced(ref)
    plan = deepcopy(base)
    inv = plan['execution_invocation']
    inv.update(plan_ref_file=str(OWNER / 'PLAN_REF.json'), target=str(OUTPUT))
    for field in ('expected_segment_argv', 'expected_runtime_argv'):
        inv[field][-2:] = [inv['plan_ref_file'], inv['target']]
    require(plan | {'execution_invocation': base['execution_invocation']} == base, 'FROZEN_PLAN_CHANGED')
    require(plan['offsets'] == [32, 40] and len(plan['source_pins']) == 204, 'FROZEN_SCOPE_WRONG')
    require(plan['expected_keys'] == 15808 and len(plan['prespecified_sample_keys']) == 21, 'FROZEN_CASES_WRONG')
    require(pre['proposed_board_owner'] == str(OWNER), 'OWNER_DIFFERS_FROM_WAVE5')
    require(OWNER.is_relative_to(FACTOR) and OWNER.parent.resolve() == OWNER.parent
            and OWNER.resolve() == OWNER, 'ORIGINAL_BOARD_CANONICAL_OWNER_REQUIRED')
    req, gold, market = context(plan)
    require(req['scope'] == gold['scope'] == plan['scope'] and market['request'] == plan['request'],
            'SOURCE_CLOSURE_MISMATCH')
    return plan


def queue_status():
    lease = lock_state()
    pids = lease['observed_open_pids']
    actual = invoke(['ps', '-ww', '-p', ','.join(map(str, pids)), '-o', 'pid=,ppid=,stat=,command='],
                    stdout=PIPE, stderr=PIPE, text=True).stdout.splitlines() if pids else []
    registration = [dict(scope=scope, evidence=pin(PARALLEL / path)) for scope, path in QUEUED]
    fiscal, monthly, daily, technical = (referenced(row['evidence']) for row in registration)
    require(fiscal['scope'] == QUEUED[0][0] and monthly['monthly']['scope'] == QUEUED[1][0]
            and daily['scope'] == QUEUED[2][0], 'EARLIER_QUEUE_SCOPE_CHANGED')
    require(technical['scope_id']=='tech265.03.2010' and str(technical['next_native'])=='192451',
            'TECHNICAL_RESERVATION_CHANGED')
    return dict(at=now(), ordered_dependencies=registration, existing_lock=lease,
                current_observed_owner_processes=actual,
                slot_exists=SLOT.is_file(), new_owner_exists=OWNER.exists(), launch_attempted=False)


def verify_completion(record):
    evidence=referenced(record['completion_evidence'])
    require(isinstance(evidence,dict), 'COMPLETION_RECEIPT_NOT_A_DOCUMENT')
    for phase in ('compute','check'):
        refs=record.get('native_terminals',{}).get(phase)
        require(isinstance(refs,list) and bool(refs), 'MISSING_NATIVE_TERMINALS: '+phase)
        for ref in refs:
            actual=referenced(ref)
            code=actual.get('native_exit',actual.get('exit_code'))
            scheduler_wait = (actual.get('reconciled_orphan') is False
                              and type(actual.get('supervisor_pid')) is int
                              and bool(actual.get('supervisor_start_identity')) and bool(actual.get('proofs')))
            own_wait = actual.get('source') == 'OWN_SUBPROCESS_WAIT' or actual.get('native_wait') is True
            require((own_wait or scheduler_wait) and type(actual.get('pid')) is int
                    and actual.get('phase',phase)==phase and type(code) is int and code==0
                    and actual.get('supervisor_exit',0)==0 and actual.get('reason') is None,
                    'PREDECESSOR_NATIVE_NOT_CLEAN: '+phase)
            if actual.get('identity'):
                require(process_identity(actual['pid']) != tuple(actual['identity']),
                        'PREDECESSOR_EXACT_PROCESS_STILL_LIVE: '+phase)


def slot_document(expected_sha):
    require(expected_sha and SLOT.is_file(), 'COORDINATOR_SLOT_MISSING')
    require(SLOT.resolve() == SLOT and pin(SLOT)['sha256'] == expected_sha, 'COORDINATOR_SLOT_HASH_MISMATCH')
    slot=read(SLOT)
    require(slot.get('issuer_chat') == COORDINATOR and slot.get('decision') == 'RUN_THIS_SEGMENT_IN_EXISTING_QUEUE',
            'COORDINATOR_SCOPE_GRANT_REQUIRED')
    require(slot.get('task') == TASK and slot.get('output_owner') == str(OWNER)
            and slot.get('prepared_plan') == pin(PLAN), 'COORDINATOR_FROZEN_TARGET_MISMATCH')
    begin=datetime.fromisoformat(slot['start_at'])
    end=datetime.fromisoformat(slot['end_at'])
    require(begin.tzinfo is not None and end.tzinfo is not None and begin < end,
            'INVALID_COORDINATOR_SLOT_INTERVAL')
    return slot,begin,end


def authorize(expected_sha):
    slot,begin,end=slot_document(expected_sha)
    require(begin <= datetime.fromisoformat(now()) < end, 'OUTSIDE_COORDINATOR_SLOT')
    state=queue_status()
    require(slot.get('predecessors') and [r.get('scope') for r in slot['predecessors']]
            == [x[0] for x in QUEUED], 'ORDERED_PREDECESSOR_RECEIPTS_REQUIRED')
    for expected,actual in zip(state['ordered_dependencies'],slot['predecessors'],strict=True):
        require(actual.get('registration') == expected['evidence'], 'PREDECESSOR_RESERVATION_DRIFT')
        proof=referenced(actual['resolution'])
        require(proof.get('scope') == expected['scope']
                and proof.get('disposition') in ('NATIVE_COMPLETE_AND_RELEASED','COORDINATOR_RELEASED_RESERVATION'),
                'PREDECESSOR_PENDING: '+expected['scope'])
        require(proof.get('issuer_chat')==COORDINATOR, 'PREDECESSOR_RELEASE_MUST_BE_OWNED_BY_COORDINATOR')
        if proof['disposition']=='NATIVE_COMPLETE_AND_RELEASED':
            require(bool(proof.get('completion_evidence')), 'MISSING_NATIVE_COMPLETION_EVIDENCE')
            verify_completion(proof)
    return slot,state


def prepare():
    require(not OWNER.exists(), 'OWNER_ALREADY_EXISTS')
    plan=frozen_plan()
    save(PLAN,plan)
    report=dict(status='FROZEN_PREFLIGHT_PREPARED_NO_AUTHORIZATION',
                at=now(),task=TASK,source=pin(SOURCE),prepared_plan=pin(PLAN),owner=str(OWNER),
                source_pins=204,expected_keys=15808,fixed_state_samples=21,offsets=[32,40],
                slot_receipt_path=str(SLOT),queue=queue_status(),shared_lock_attempted=False,
                original_board_owner_created=False,producer_started=False)
    save(HERE/'PREFLIGHT.json',report)
    return report


def verify_old_groups():
    source=read(SOURCE)
    groups=[]
    for row in source['existing_completed_segments']:
        job=row['exact_job']
        items=referenced(row['completion'])['validated_group']
        queue=dict(request=doc(job['plan'])['request'],gold=doc(job['plan'])['gold'],full_output_endpoints=252)
        proof=binding.C.validated_job(queue,job,items)
        groups.extend(proof['pairs'])
    return groups


def legal_run(expected_sha):
    _, state=authorize(expected_sha)
    require(not state['existing_lock']['observed_open_pids'], 'SHARED_OWNER_PRESENT')
    require(not OWNER.exists() and not NATIVE.exists(),'ISOLATED_OWNER_ALREADY_USED')
    plan=frozen_plan()
    require(plan==read(PLAN),'PREPARED_PLAN_CHANGED')
    files=verify_old_groups()
    with LOCK.open('rb') as lease:
        try:
            fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise NotReady('SHARED_HEAVY_LOCK_BUSY') from error
        _, latest=authorize(expected_sha)
        lock=latest['existing_lock']
        stat=os.fstat(lease.fileno())
        require((stat.st_dev,stat.st_ino)==(lock['device'],lock['inode'])
                and set(lock['observed_open_pids'])=={os.getpid()}, 'LOCK_IDENTITY_OR_OWNER_CHANGED')

        factory=binding.C.supervisor_factory
        supervisor=FunctionType(factory.__code__,factory.__globals__|{'H':HERE})(RELEASE)
        import subprocess
        adapter=SimpleNamespace(**vars(subprocess))
        adapter.Popen=partial(Popen,pass_fds=(lease.fileno(),))
        supervisor.subprocess=adapter
        for name in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS',
                     'NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS'):
            os.environ[name]='2'
        lock_ref=HERE/'LOCK_ACQUIRED.json'
        save(lock_ref,dict(at=now(),task=TASK,pid=os.getpid(),identity=process_identity(os.getpid()),
                           actual_argv=list(sys.orig_argv),inode=stat.st_ino,device=stat.st_dev,
                           source_slot=pin(SLOT),admission=latest,launcher=pin(__file__)))
        try:
            OWNER.mkdir()
            production_plan=OWNER/'PLAN.json'
            save(production_plan,plan)
            production_ref=pin(production_plan)
            save(OWNER/'PLAN_REF.json',production_ref)
            supervisor.EXACT_ARGV=segment_invocation(plan,production_ref)
            supervisor.phase(TASK,'compute')
            ready_ref=pin(OUTPUT/'SEGMENT_READY.json')
            ready=doc(ready_ref)
            require(ready['keys']==15808 and ready['states']=={'HELD':15808}
                    and ready['offsets']==[32,40], 'ORIGINAL_SEGMENT_OUTPUT_SCOPE_CHANGED')
            budget=full_scope_output_budget(doc(plan['request']),files+ready['files'])
            native_compute=pin(NATIVE/'compute.exit.json')
            job=dict(id='032_040',offsets=[32,40],expected_keys=15808,sample_count=21,
                     directory=str(OWNER),plan=production_ref)
            queue=dict(request=plan['request'],gold=plan['gold'],full_output_endpoints=252)
            validation,argv=binding.C.make_validation(job,pin(NATIVE/'compute.launch.json'),native_compute)
            require(program_contract(doc(validation),validation)==argv,'ORIGINAL_VALIDATION_ARGV_CHANGED')
            supervisor.EXACT_ARGV=argv
            supervisor.phase(TASK,'check')
            item=dict(proof=pin(OWNER/'validation_output/PAIR_VALIDATION.json'),validation_plan=validation,
                      expected_validation_argv=argv,check_launch=pin(NATIVE/'check.launch.json'),
                      check_exit=pin(NATIVE/'check.exit.json'))
            proof=binding.C.validated_job(queue,job,item)
            check=doc(proof['partial_check'])
            require(check['independent_samples']==21 and check['differences']==0 and not check['complete'],
                    'ORIGINAL_FIXED_SAMPLE_CHECK_NOT_PASSED')
            save(OWNER/'COMPLETED.json',dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',
                                             validated_group=item,formal_credit=0))
        except Exception as error:
            save(HERE/'ATTEMPT_FAILURE.json',dict(at=now(),task=TASK,error=repr(error),launch=pin(lock_ref),
                                                  no_formal_post=True,auto_retry=False))
            raise
        finally:
            save(HERE/'LEAVING_LOCK.json',dict(at=now(),pid=os.getpid(),device=stat.st_dev,inode=stat.st_ino))
    after=lock_state()
    official,_=reconcile(S.snapshot(OFFICIAL))
    require(SCOPE not in official[AXIS]['accepted_scopes'], 'UNEXPECTED_FULL_YEAR_ALREADY_POSTED')
    require(os.getpid() not in after['observed_open_pids'],'SHARED_LOCK_STILL_OPEN_BY_CONTROLLER')
    result=dict(status='BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATES_PASSED',at=now(),
                task=TASK,compute_exit=native_compute,check_exit=item['check_exit'],ready=ready_ref,
                completion=pin(OWNER/'COMPLETED.json'),comparison=proof['partial_check'],budget=budget,
                checked_keys=15808,fixed_state_samples=21,whole_year_complete=False,
                acquisition=pin(lock_ref),leaving=pin(HERE/'LEAVING_LOCK.json'),lock_after=after,formal_credit=0)
    save(HERE/'NATIVE_RESULT.json',result)
    return result


def wait_for_slot(expected_sha):
    _,begin,end=slot_document(expected_sha)
    while True:
        _,current_start,current_end=slot_document(expected_sha)
        require((begin,end)==(current_start,current_end),'COORDINATOR_SLOT_INTERVAL_CHANGED')
        current=datetime.fromisoformat(now())
        require(current<end,'COORDINATOR_SLOT_EXPIRED')
        if current>=begin:
            try:
                return legal_run(expected_sha)
            except NotReady as error:
                require(str(error) in ('SHARED_OWNER_PRESENT','SHARED_HEAVY_LOCK_BUSY')
                        and not OWNER.exists() and not (HERE/'LOCK_ACQUIRED.json').exists(),str(error))
        time.sleep(min(20,max(0,(end-datetime.fromisoformat(now())).total_seconds())))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('prepare','observe','run','wait'))
    parser.add_argument('--slot-sha256')
    args=parser.parse_args()
    try:
        if args.action=='prepare':
            result=prepare()
        elif args.action=='observe':
            result=queue_status()
            if args.slot_sha256:
                _,result=authorize(args.slot_sha256)
            result['ready_to_try_existing_lock']=bool(args.slot_sha256
                and not result['existing_lock']['observed_open_pids'])
            print(json.dumps(result,ensure_ascii=False))
            return 0 if result['ready_to_try_existing_lock'] else 75
        elif args.action=='run':
            result=legal_run(args.slot_sha256)
        else:
            result=wait_for_slot(args.slot_sha256)
    except (NotReady, KeyError, TypeError, ValueError, OSError) as error:
        attempted = (HERE/'LOCK_ACQUIRED.json').exists()
        print(json.dumps(dict(status='ATTEMPT_FAILED' if attempted else 'REFUSED',
                              reason=str(error)),ensure_ascii=False))
        return 1 if attempted else 75
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
