"""One bounded, detached recovery of the already running nine-pair queue."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
sys.path.insert(0,str(PIPE/"month61_autonomous_v1"))
from controls import MIB,STATE,doc,module,need,publish,read

SCHEDULER=PIPE/"scheduler_v2"
BINDING=PIPE/"runtime/bundle_v2/binding.json"
BUNDLE_SHA="ee85ab60695f4a5a6ff24fccc1956a048f2733ebf21138f42e3f5840135f171e"
CORE_SHA="b7ea148e89105b5af4bb24245dd887a5bc9c36642f1d9dc86d2460810c736404"
PRIOR_JOURNAL=PIPE/"validation/finite_handover_supervisor_v2/real_once/001_started.json"
PRIOR_START="71e7769209ee164ae5fc504044d669ac549dc5e52f3f0cfec57063d81d649a27"
PYTHON=PIPE.parents[1]/".venv-qlib/bin/python"
OWNER=dict(pid=38183,pgid=38183,start_identity="50cdb642adcd7bab5a37bd303b6435820494c4e628a5a7de89ed56172d6eb62c")
WORKER=dict(pid=82598,pgid=82598,start_identity="01bacb70fcddac34ac2895d962ca2f286e1d3f4b29e9dd07679a31c688bb9878")
ADAPTER=dict(pid=82600,pgid=82598,start_identity="286af681269ce0d53b843c938f1e14169b0b5da052bab5ecf17c6edbe4a7157b")
TASK="fiscal162.201202.201203"
TOKEN="REDACTED"
RUN=HERE/"real_once"
HOURS=7
POLL=10


def syncdir(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(path,**value):
    pin=publish(path,dict(at=datetime.now(timezone.utc).isoformat(),effects=False,**value))
    syncdir(path.parent)
    return pin


def context():
    bundle,bp=doc(BINDING,BUNDLE_SHA)
    old_epoch,ep=doc(PRIOR_JOURNAL,PRIOR_START)
    ready=doc(bundle["upstream"]["scheduler_ready"]["path"],bundle["upstream"]["scheduler_ready"])[0]
    manifest=doc(ready["manifest"]["path"],ready["manifest"])[0]
    need(ready["entry"]==read(SCHEDULER/"pipeline.py")[0] and ready["entry"]["sha256"]==CORE_SHA and
         all(read(Path(p["path"]))[0]==p for p in manifest["files"] if p["path"].endswith(".py")),
         "FROZEN_V2_SCHEDULER_CODE")
    core=module("_fiscal_orphan_original_core",SCHEDULER/"pipeline.py",CORE_SHA,include=SCHEDULER)
    q=bundle["profiles"]["queue"]
    for k in ("config","registry","adoption"):
        doc(q[k]["path"],q[k])
    root,limits,plan,versions=core.load_plan(Path(q["config"]["path"]),Path(q["registry"]["path"]),verify_inputs=False)
    need(root==STATE and q["execution_enabled"] is True and len(plan)==9 and TASK in plan and
         all(x["task"]["resume_policy"]=="fresh_only" for x in plan.values()) and
         (limits["production_slots"],limits["comparison_slots"],limits["memory_budget_bytes"],
          limits["min_free_disk_bytes"])==(1,1,9*2**30,8*2**30) and
         old_epoch["scope"]["old_task_ids"]=={k:n["identity"] for k,n in plan.items()},
         "EXACT_ALREADY_ADOPTED_OLD_NINE_TASKS")
    return dict(core=core,root=root,limits=limits,plan=plan,versions=versions,queue=q,
                prior_pin=ep,bundle=bp,code=read(HERE/"recovery.py")[0])


def matching(core,process):
    return core.process_identity(process["pid"])==(process["pgid"],process["start_identity"])


def snapshot(core,root):
    database=root/"pipeline.sqlite3"
    need(database.resolve()==database and database.is_file(),"EXACT_SQLITE_PATH")
    with closing(sqlite3.connect(database.as_uri()+"?mode=ro",uri=True,timeout=4)) as db:
        db.execute("PRAGMA query_only=ON")
        db.row_factory=sqlite3.Row
        db.execute("BEGIN")
        return core.state.records(db),core.state.read_owner(db),core.state.is_paused(db),core.state.pause_generation(db)


def ensure_queue(ctx,current):
    rows,owner,paused,generation=current
    plan=ctx["plan"]
    need(owner==OWNER and set(rows)==set(plan) and all(rows[k]["identity"]==plan[k]["identity"] for k in plan),
         "EXACT_OLD_OWNER_AND_NINE_TASK_IDENTITIES")
    need(not paused and generation==0,"PAUSED_OR_PAUSE_GENERATION_CHANGED_EXPLICIT_OPERATOR_RESUME")
    passed=[r for k,r in rows.items() if k!=TASK and r["state"]=="passed"]
    pending=[r for k,r in rows.items() if k!=TASK and r["state"]=="pending"]
    need(len(passed)==5 and len(pending)==3 and all(r["pid"] is None for r in passed+pending) and
         all(r["phase"]=="compute" and r["compute_attempts"]==r["check_attempts"]==0 for r in pending),
         "FIVE_PASSED_THREE_UNSTARTED_PENDING")
    row=rows[TASK]
    need((row["state"],row["phase"],row["mode"],row["compute_attempts"],row["check_attempts"],row["calculated"])==
         ("running","compute","fresh",1,0,0) and row["claim_token"]==TOKEN and
         row["pid"]==WORKER["pid"] and row["pgid"]==WORKER["pgid"] and row["start_identity"]==WORKER["start_identity"],
         "EXACT_ORPHAN_FRESH_COMPUTE")
    return row


def completion(ctx,row):
    core=ctx["core"]
    root=ctx["root"]
    task=ctx["plan"][TASK]["task"]
    attempt=core.attempt_directory(root,row)
    launch,done=core.worker_evidence(root,row)
    aid=core.adapter_proof(attempt,launch)
    need(launch is not None and all(launch[k]==v for k,v in WORKER.items()) and
         row["claim_argv_sha256"]==core.digest(task["command"]) and aid is not None and
         aid["adapter_pid"]==ADAPTER["pid"] and aid["adapter_start_identity"]==ADAPTER["start_identity"],
         "BOUND_WORKER_AND_ACTUAL_ADAPTER_LAUNCH")
    need(done is not None and type(done["native_exit"]) is int and done["native_exit"]==0 and
         done["adapter_pid"]==ADAPTER["pid"],"ORPHAN_NATIVE_COMPLETION_NOT_PROVABLE_ZERO")
    extra=core.terminal_proof(attempt,launch,done)
    need(set(extra["proofs"])=={"worker_launched","adapter_launched","worker_completed"} and
         extra["native_exit"]==0 and extra["pid"]==ADAPTER["pid"],"EXACT_COMPLETE_ORPHAN_PROOF")
    existing=attempt/"exit.json"
    need(not existing.exists(),"UNEXPECTED_EXISTING_ORPHAN_EXIT")
    out=Path(task["outputs"][0])
    attempt_doc,ap=doc(out/"attempt.json",cap=MIB)
    output,out_pin=doc(out/"RESULT_READY.json",cap=8*MIB)
    aggregation,value=doc(out/"result.json",output["result"],cap=8*MIB)
    periods=TASK.split(".")[1:]
    expected_policy=ctx["queue"]["adoption"]
    # The original argv pins the same adopted policy that the real attempt recorded.
    need(attempt_doc["origin"]=="REAL" and attempt_doc["pid"]==ADAPTER["pid"] and
         attempt_doc["release"]==attempt_doc["plan"]==expected_policy and
         output["status"]=="PRODUCED_AWAITING_INDEPENDENT_CHECK" and output["native_scope"]==TASK and
         output["policy"]==expected_policy and output["effects"] is False and aggregation["effects"] is False and
         aggregation["prepared_objects"]==709 and aggregation["prepared_bytes"]==350760923 and
         set(aggregation["months"])==set(output["commits"])==set(periods) and
         all(set(m["commits"])==set(map(str,range(64))) and not m["uncommitted"] and not m["pending"]
             for m in output["commits"].values()),"COMPLETE_BOUND_FISCAL_ADAPTER_OUTPUT")
    return dict(task=TASK,worker=WORKER,adapter=ADAPTER,known_adapter_native_exit=0,
                orphan_wrapper_wait_exit=None,crashed_scheduler_exit=None,phase_terminal=extra,
                attempt=ap,result_ready=out_pin,aggregation=value,commits=128)


def launch_guard(ctx,db,journal):
    """Use ordinary v2 reconciliation, then expose the already-computed check."""
    core=ctx["core"]
    root=ctx["root"]
    current=(core.state.records(db),core.state.read_owner(db),core.state.is_paused(db),core.state.pause_generation(db))
    row=ensure_queue(ctx,current)
    need(not any(matching(core,p) for p in (OWNER,WORKER,ADAPTER)) and
         WORKER["pgid"] not in core.group_rss(),"OWNED_PROCESS_GROUP_MUST_ALREADY_BE_GONE")
    proof=completion(ctx,row)
    adopted,_=doc(journal/"eligible_to_adopt.json",cap=MIB)
    need(adopted["proof"]==proof and adopted["bundle"]==ctx["bundle"] and adopted["code"]==ctx["code"],
         "SUPERVISOR_ADMISSION_WITNESS_CHANGED")
    return proof


def adopt_check(core,proof):
    """Transition verified interrupted compute to pending check only."""
    original=core.initial_state
    def initial(db,plan,root,resume,resume_generation=None):
        need(resume is False,"OPERATIONAL_PAUSE_MUST_NOT_BE_CLEARED")
        original(db,plan,root,False,resume_generation)
        row=core.state.records(db)[TASK]
        exit_path=root/"attempts"/TASK/"compute-001/exit.json"
        terminal,_=doc(exit_path,cap=4096)
        need((row["state"],row["phase"],row["calculated"],row["compute_attempts"],row["check_attempts"])==
             ("interrupted","check",1,1,0) and terminal["reconciled_orphan"] is True and
             terminal["supervisor_exit"] is None and
             all(terminal[k]==v for k,v in proof["phase_terminal"].items()),"ORPHAN_RECONCILIATION_DIVERGED")
        if not core.state.is_paused(db):
            core.state.update(db,TASK,"pending","ADOPT_EXACT_COMPLETED_ORPHAN_CHECK_ONLY",previous="interrupted")
    return initial


def work(ctx,journal):
    core=ctx["core"]
    root=ctx["root"]
    with core.state.conductor(root):
        lease=core.state.owner(root)
        fd=lease.__enter__()
        try:
            db=core.state.connect(root)
            proof=launch_guard(ctx,db,journal)
            ident=core.process_identity(os.getpid())
            need(ident and ident[0]==os.getpid(),"NEW_SESSION_OWNED_SCHEDULER_IDENTITY")
            owner=dict(pid=os.getpid(),pgid=ident[0],start_identity=ident[1])
            core.state.publish_owner(db,owner)
            save(journal/"scheduler_owns_queue.json",owner=owner,crashed_owner=OWNER,proof=proof,effects_authorized=False)
        except BaseException:
            if "db" in locals():
                db.close()
            lease.__exit__(*sys.exc_info())
            raise
    original=core.initial_state
    try:
        core.initial_state=adopt_check(core,proof)
        return core.execute(db,root,ctx["limits"],ctx["plan"],fd,resume=False,versions=ctx["versions"])
    finally:
        core.initial_state=original
        db.close()
        lease.__exit__(None,None,None)


def unowned(core,root):
    try:
        with core.state.conductor(root),core.state.owner(root):
            return True
    except core.ContractError as exc:
        if str(exc) in {"SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK","STARTUP_OR_RECOVERY_IN_PROGRESS"}:
            return False
        raise


def wait_eligible(ctx,deadline,clock=time.monotonic,sleep=time.sleep):
    core,root=ctx["core"],ctx["root"]
    while clock()<deadline:
        row=ensure_queue(ctx,snapshot(core,root))
        need(not matching(core,OWNER),"OLD_OWNER_STILL_LIVE")
        if (not matching(core,WORKER) and not matching(core,ADAPTER) and
            WORKER["pgid"] not in core.group_rss() and unowned(core,root)):
            return completion(ctx,row)
        sleep(min(POLL,max(0,deadline-clock())))
    raise TimeoutError("WAIT_FOR_LEASE_WITHOUT_SIGNALLING_ORPHAN_TIMED_OUT")


def native_wait(argv,log,timeout):
    # Output consists of core's small projection and trace on error.
    with log.open("xb") as stream:
        child=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=stream,stderr=subprocess.STDOUT,start_new_session=True)
        try:
            return child.pid,child.wait(timeout=timeout),None
        except (subprocess.TimeoutExpired,InterruptedError) as exc:
            if child.poll() is None:
                child.terminate()  # only our newly launched scheduler, never the old orphan
            try:
                return child.pid,child.wait(timeout=30),type(exc).__name__
            except subprocess.TimeoutExpired:
                return child.pid,None,type(exc).__name__


def supervise(ctx,journal):
    deadline=time.monotonic()+HOURS*3600
    save(journal/"supervisor_started.json",pid=os.getpid(),bundle=ctx["bundle"],code=ctx["code"],
         source_history=ctx["prior_pin"],old_scheduler_native_exit=None,hours=HOURS)
    try:
        proof=wait_eligible(ctx,deadline)
        need(time.monotonic()<deadline,"FINITE_DEADLINE_BEFORE_NEW_SPAWN")
        eligibility=save(journal/"eligible_to_adopt.json",proof=proof,bundle=ctx["bundle"],code=ctx["code"])
        argv=[str(PYTHON),"-B","-u",str(HERE/"recovery.py"),"_worker",eligibility["sha256"]]
        save(journal/"scheduler_launch_intent.json",argv=argv)
        pid,exit_code,wait_stop=native_wait(argv,journal/"scheduler.log",max(1,deadline-time.monotonic()))
        save(journal/"scheduler_terminal.json",pid=pid,native_exit=exit_code,source="OWN_SUBPROCESS_WAIT",
             original_scheduler_exit=None,orphan_wrapper_wait_exit=None,bundle=ctx["bundle"],eligibility=eligibility,
             wait_stop=wait_stop)
        need(exit_code==0 and wait_stop is None,"NEW_OLD9_SCHEDULER_DID_NOT_EXIT_ZERO")
        rows,owner,paused,generation=snapshot(ctx["core"],ctx["root"])
        saved,_=doc(journal/"scheduler_owns_queue.json")
        need(owner==saved["owner"] and owner["pid"]==pid and not paused and generation==0 and
             set(rows)==set(ctx["plan"]) and all(r["state"]=="passed" for r in rows.values()) and
             rows[TASK]["compute_attempts"]==1 and rows[TASK]["check_attempts"]==1 and
             not matching(ctx["core"],owner) and unowned(ctx["core"],ctx["root"]),"OLD_NINE_NOT_SETTLED_AFTER_NATIVE_ZERO")
        save(journal/"old_nine_recovered.json",status="OLD_NINE_PASSED_AFTER_ORPHAN_ADOPTION",new_owner=owner,
             original_owner=OWNER,original_scheduler_exit=None,orphan_wrapper_wait_exit=None,
             child_scheduler_native_exit=0,task=TASK,compute_attempts=1,check_attempts=1,
             old_nine={k:v["identity"] for k,v in rows.items()},next_thirteen_started=False)
        return 0
    except BaseException as exc:
        save(journal/"halted.json",reason=f"{type(exc).__name__}:{exc}",automatic_retries=0)
        raise


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("plan","dispatch","_supervise","_worker"))
    parser.add_argument("witness_sha",nargs="?")
    a=parser.parse_args()
    ctx=context()
    if a.command=="plan":
        rows,owner,paused,generation=snapshot(ctx["core"],ctx["root"])
        ensure_queue(ctx,(rows,owner,paused,generation))
        print(json.dumps(dict(scope=TASK,old_owner=owner,worker=WORKER,adapter=ADAPTER,
              worker_live=matching(ctx["core"],WORKER),adapter_live=matching(ctx["core"],ADAPTER),paused=paused,
              original_scheduler_exit=None,plan_bundle=ctx["bundle"],code=ctx["code"],
              remaining=[k for k,r in rows.items() if r["state"]=="pending"],
              writes_live_state=0,launches=0,effects=False),ensure_ascii=False))
        return 0
    if a.command=="dispatch":
        ensure_queue(ctx,snapshot(ctx["core"],ctx["root"]))
        RUN.mkdir()
        syncdir(HERE)
        source=save(RUN/"dispatch_intent.json",bundle=ctx["bundle"],code=ctx["code"],scope=TASK)
        argv=[str(PYTHON),"-B","-u",str(HERE/"recovery.py"),"_supervise",source["sha256"]]
        with (RUN/"supervisor.log").open("xb") as handle:
            child=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=handle,stderr=subprocess.STDOUT,start_new_session=True)
        save(RUN/"dispatch_native_start.json",pid=child.pid,argv=argv,detached_session=True)
        print(json.dumps(dict(pid=child.pid,run=str(RUN),detached_session=True),ensure_ascii=False))
        return 0
    if a.command=="_supervise":
        data,_=doc(RUN/"dispatch_intent.json",a.witness_sha)
        need(data["bundle"]==ctx["bundle"] and data["code"]==ctx["code"],"DETACHED_DISPATCH_CONTROL_DRIFT")
        def stop_requested(signum,_frame):
            raise InterruptedError(f"signal {signum}")
        for sig in (signal.SIGHUP,signal.SIGTERM,signal.SIGINT):
            signal.signal(sig,stop_requested)
        return supervise(ctx,RUN)
    data,_=doc(RUN/"eligible_to_adopt.json",a.witness_sha)
    need(data["bundle"]==ctx["bundle"] and data["code"]==ctx["code"],"RECOVERY_WORKER_CONTROL_DRIFT")
    return work(ctx,RUN)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc),file=sys.stderr)
        raise SystemExit(2)
