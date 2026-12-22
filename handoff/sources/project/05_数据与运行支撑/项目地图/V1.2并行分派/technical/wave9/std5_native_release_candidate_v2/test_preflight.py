"""Real local supervisor, native plan and lock-guard checks. No production lease is opened."""
import fcntl
import os
from pathlib import Path
import subprocess
from uuid import uuid4

from common import *
from operational import CHECK_CONFIG,CHECK_POLICY,PREVIEW_CONFIG,PREVIEW_POLICY,PACKAGE,CHECK_TASK,worker

PROOFS=HERE/"preflight"
TEST_LOCK=PROOFS/"owned_test.lock"
WRONG_LOCK=PROOFS/"wrong_test.lock"
SCHED_PROCESS=SCHEDULER.with_name("processes.py")


def call(name,argv,expect,phrase=None,descriptors=()):
    root=PROOFS/name
    root.mkdir()
    stderr=root/"stderr.log"
    stdout=root/"stdout.log"
    with stdout.open("xb") as out,stderr.open("xb") as err:
        r=subprocess.run(argv,cwd=ROOT,stdout=out,stderr=err,pass_fds=descriptors,check=False)
    merged=stdout.read_text()+stderr.read_text()
    receipt=dict(name=name,command=argv,exit_code=r.returncode,stdout=pin(stdout),stderr=pin(stderr),
                 expected=expect,expected_message=phrase,used_production_path=False)
    write(root/"COMMAND.json",receipt)
    need(r.returncode==expect and (phrase is None or phrase in merged),"UNEXPECTED_CASE_OUTCOME "+name)
    return receipt


def supervise_cases():
    cases=[]
    with TEST_LOCK.open("xb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        base=worker("preflight")
        bad_hash=base.copy()
        bad_hash[6]="0"*64
        wrong_native=base.copy()
        wrong_native[7]="192451"
        wrong_request=base.copy()
        wrong_request[5]=str(RELEASE)
        wrong_target=base.copy()
        wrong_target[8]=str(OLD/"runs"/str(NATIVE))
        unsigned=worker("compute","0"*64)
        for label,argv,code,text in (
            ("original_version",worker("baseline"),0,"BASELINE_ORIGINAL_MODEL_LOADED"),
            ("candidate_version",base,0,"CANDIDATE_MODEL_PREFLIGHT_PASSED"),
            ("hash_refusal",bad_hash,2,"EXACT_REQUEST_HASH"),
            ("scope_refusal",wrong_native,2,"EXACT_NATIVE_YEAR_BUCKET"),
            ("request_path_refusal",wrong_request,2,"REQUEST_PATH_OUTSIDE_RELEASE"),
            ("output_path_refusal",wrong_target,2,"OUTPUT_PATH_OUTSIDE_RELEASE"),
            ("no_authority_refusal",unsigned,2,"COORDINATOR_SLOT_NOT_ISSUED_OR_HASH"),
        ):
            marker_dir=PROOFS/(label+"_native")
            marker_dir.mkdir()
            token=uuid4().hex
            command=[str(PY),"-B","-u",str(SCHED_PROCESS),"worker",str(marker_dir),token,str(lock.fileno()),*argv]
            # The original supervisor must lead its own group, as in the installed scheduler.
            run_dir=PROOFS/label
            run_dir.mkdir()
            out=run_dir/"stdout.log"
            err=run_dir/"stderr.log"
            with out.open("xb") as stdout,err.open("xb") as stderr:
                result=subprocess.run(command,cwd=ROOT,start_new_session=True,pass_fds=(lock.fileno(),),
                                      stdout=stdout,stderr=stderr,check=False)
            launch=read(marker_dir/"worker_launched.json")
            terminal=read(marker_dir/"worker_completed.json")
            proof=dict(name=label,argv=command,terminal=pin(marker_dir/"worker_completed.json"),
                       worker=pin(marker_dir/"worker_launched.json"),native_exit=terminal["native_exit"],
                       supervisor_exit=result.returncode,adapter_pid=terminal["adapter_pid"],
                       supervisor_pid=launch["pid"],stdout=pin(out),stderr=pin(err))
            write(run_dir/"COMMAND.json",proof)
            need(terminal["native_exit"]==result.returncode==code and text in out.read_text()+err.read_text(),
                 "UNEXPECTED_NATIVE_CASE "+label)
            cases.append(proof)
    return cases


def scheduler():
    # The harmless preflight tasks have their own scheduler state. Tests refer only to the two local lock files.
    argv=[str(PY),"-B","-u",str(SCHEDULER),"--config",str(PREVIEW_CONFIG),"--policy",str(PREVIEW_POLICY)]
    proposed=call("original_scheduler_preview",[*argv,"plan"],0,'"dry_run": true')
    base=[str(PY),"-B","-u",str(SCHEDULER),"--config",str(CHECK_CONFIG),"--policy",str(CHECK_POLICY)]
    with TEST_LOCK.open("rb") as held, WRONG_LOCK.open("xb") as wrong:
        fcntl.flock(held,fcntl.LOCK_EX|fcntl.LOCK_NB)
        def command(fd,path):
            return [*base,"run","--production-lease-fd",str(fd),"--production-lease-path",str(path)]
        wrong_lease=call("wrong_lock_refusal",command(wrong.fileno(),TEST_LOCK),2,
                         "PRODUCTION_LEASE_FILE_IDENTITY",(wrong.fileno(),))
        with TEST_LOCK.open("rb") as other_description:
            no_owner=call("same_inode_wrong_owner_refusal",command(other_description.fileno(),TEST_LOCK),2,
                          "PRODUCTION_LEASE_NOT_OWNED_BY_DESCRIPTOR",(other_description.fileno(),))
        unheld=call("unheld_lock_refusal",command(wrong.fileno(),WRONG_LOCK),2,
                    "PRODUCTION_LEASE_WAS_NOT_HELD",(wrong.fileno(),))
        correct=call("original_scheduler_checker_only",command(held.fileno(),TEST_LOCK),0,None,(held.fileno(),))
    return [proposed,wrong_lease,no_owner,unheld,correct]


def main():
    PROOFS.mkdir()
    need(not SLOT.exists(),"THIS_IS_PREFLIGHT_ONLY")
    cases=supervise_cases()
    results=scheduler()
    need(not (OUTPUTS/"native_slice").exists() and not STATE.exists(),"UNEXPECTED_PRODUCTION_OUTPUT_OR_STATE")
    state=HERE/"test_state"
    attempt=state/"attempts"/CHECK_TASK/"check-001"
    checker=read(attempt/"receipt.json")
    native=read(attempt/"exit.json")
    need(checker["observed"]["counts"]==dict(structure=79632,original_numeric=0),"RECEIPT_CHECK_AXIS")
    need(native["native_exit"]==native["supervisor_exit"]==0,"READBACK_NATIVE_EXIT")
    need(not any((state/"attempts"/CHECK_TASK).glob("compute-*")),"NO_FIXTURE_PRODUCER_PHASE")
    outcome=dict(status="PREFLIGHT_AND_ORIGINAL_CHECKER_COMPLETED_NO_REAL_SLICE",version=VERSION,request=pin(REQUEST),
                 case_results=cases,scheduler_results=results,actual_checker=pin(attempt/"receipt.json"),
                 actual_checker_native=pin(attempt/"exit.json"),formal_keys_added=0,shared_lock_attempts=0,
                 price_part_reads=0,production_invocations=0,package=pin(PACKAGE))
    print(raw_bytes(write(PROOFS/"TEST_RESULT.json",outcome)).decode())


if __name__=="__main__":
    main()
