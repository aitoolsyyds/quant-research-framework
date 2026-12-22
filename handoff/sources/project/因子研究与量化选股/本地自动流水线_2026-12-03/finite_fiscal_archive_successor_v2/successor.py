"""Detached, bounded transition from archive recovery through the 14/20-record queues."""
from pathlib import Path
import argparse
import json
import os
import signal
import subprocess
import sys
import time

from archive_contract import (
    ARCHIVE, ARCHIVE_DIR, ARCHIVE_ROOT, FAILED, HERE, MIB, MF, PYTHON, STATE, TARGET, doc, module, need, prepare, read, summary,
)
from archive_evidence import (
    archive_success, original_failure, parent10, row_scope, settled, snapshot, validate_scope,
)
import archive_supervision as rehearsal

RUN=HERE/"detached_once"
HANDOFF=HERE/"handoff20"
SECONDS=7*3600
SCHEDULING_SHA="523d0fd37cefb49d99f513e7177961155bc070c93a0fdb8bb1e610ca6c7b85a9"
UPSTREAM_SHA="8cd95cfdcaee977a6e1fa3819b346639439daf695aef7853b9c52925e0a31847"


def current_code():
    return [read(HERE/x)[0] for x in ("successor.py","archive_contract.py","archive_evidence.py","archive_supervision.py")]


def stage_order(priority,plan):
    old={k:v for k,v in plan.items() if k!=ARCHIVE and not k.startswith("month61.")}
    added={k:v for k,v in plan.items() if k.startswith("month61.")}
    need(len(old)==13 and len(added) in (0,6) and ARCHIVE in plan,"EXACT_ORDERING_WITH_ARCHIVE_HISTORY")
    return priority.order(old)|{ARCHIVE:plan[ARCHIVE]}|added


def launch_core(ctx,stage,action,admit=None):
    expected=ctx["stages"][stage]
    module("upstream",MF/"upstream.py",UPSTREAM_SHA)
    priority=module("_archive_successor_priority",MF/"scheduling.py",SCHEDULING_SHA)
    core=ctx["old"]["core"]
    priority.enable(core,order_func=lambda p:stage_order(priority,p))
    if admit is not None:
        prior=core.state.publish_owner
        def guarded(db,owner):
            admit(db,owner)
            return prior(db,owner)
        core.state.publish_owner=guarded
    return priority.launch(core,Path(expected["config"]["path"]),Path(expected["registry"]["path"]),action)


def stage20_ready(status,rows,paused,stage14,stage20,added,admitted,action):
    existing=set(stage14["rows"])
    need(set(rows) in (existing,existing|set(added)) and
         all(row["identity"]==stage20["rows"][k]["identity"] for k,row in rows.items()),
         "EXACT_PREEXISTING_OR_ADOPTED_MONTH61_LEDGER")
    need(all(settled(k,rows[k],stage14["rows"][FAILED]["identity"]) for k in existing),
         "STAGE20_PRESERVE_VERIFIED_PARENT_AND_ORIGINAL_FAILURE")
    stats=status["counts"]
    n=stats["total"]
    phase14_versions=stage14["versions"]
    phase20_versions=stage20["versions"]
    need(status["versions"] in (phase14_versions,phase20_versions) and n in (14,20) and n<=len(rows) and
         stats["failed"]==1 and all(v["id"] in added for v in status["active_tasks"]),"EXACT_STAGE20_STATUS_PROJECTION")
    if n==14:
        need(stats["passed"]==13 and stats["reused"]==0 and status["pending_queue_total"]==0 and
             not status["active_tasks"],"EXACT_14_SETTLED_PROJECTION")
    else:
        need(stats["passed"]>=13,"STAGE20_CANNOT_LOSE_PRIOR_PASSED_SCOPES")
    if not admitted:
        need(set(rows)==existing and status["versions"]==phase14_versions and n==14 and
             status["paused"] is False and not paused and action=="run","EXPLICIT_FIRST_MONTH61_RUN_ONLY")
        return
    requires_resume=paused or any(k in added and r["state"] in {"paused","interrupted"} for k,r in rows.items())
    need(action==("resume" if requires_resume else "run"),"STAGE20_REQUIRES_EXPLICIT_RESUME")


def read_outer14(ctx,*,root=RUN):
    cert,cp=rehearsal.certificate()
    terminal,tp=doc(root/"14_native_terminal.json",cap=MIB)
    intent,source=doc(root/"14_intent.json",terminal["intent"],cap=MIB)
    need(intent["argv"]==phase_argv("_rehearse") and intent["parent"]==cert["archive_parent"] and
         terminal["source"]=="OWN_SUBPROCESS_WAIT" and type(terminal["native_exit"]) is int and terminal["native_exit"]==0 and
         terminal["wait_stop"] is None and terminal["checkpoint"]==cp and terminal["effects"] is False and
         cert["archive_parent"]["historical_failure"]==FAILED and cert["archive_parent"]["passed_scopes"]==9,
         "REQUIRE_EXACT_NATIVE_REHEARSAL_TERMINAL")
    return cert,dict(certificate=cp,outer_native=tp,outer_intent=source)


def admit20(ctx,db,owner,action):
    core=ctx["old"]["core"]
    stage=ctx["stage"]
    cert,evidence=read_outer14(ctx)
    rows=core.state.records(db)
    prior=core.state.read_owner(db)
    paused=core.state.is_paused(db)
    generation=core.state.pause_generation(db)
    status,_=doc(STATE/"status.json",cap=MIB)
    durable=HANDOFF/"accepted_parent.json"
    stage20_ready(status,rows,paused,ctx["stages"][14],ctx["stages"][20],ctx["month61_new"],durable.is_file(),action)
    marker,fp=original_failure(ctx,rows)
    a=archive_success(ctx,rows)
    need(marker["original_failed_terminal"]["native_exit"]==1 and cert["archive_parent"]["failed_evidence"]==fp and
         cert["archive_parent"]["archive"]==a and owner["pid"]==owner["pgid"] and
         core.process_identity(owner["pid"])==(owner["pgid"],owner["start_identity"]) and
         stage.owner_already_gone(core,cert["owner"]),"VERIFIED_ARCHIVE_PARENT_AND_CURRENT_OWNER_IDENTITY")
    proofs={k:stage.native_success(core,STATE,k,rows[k],n["task"])
            for k,n in ctx["stages"][14]["rows"].items() if k not in (FAILED,ARCHIVE)}
    for k,p in cert["archive_parent"]["native_tasks"].items():
        need(p==(a if k==ARCHIVE else proofs[k]),"PRIOR_CHECKED_PROOF_CHANGED")
    target=proofs[TARGET]
    cp=cert["checkpoint"]
    need(target["compute"]["exit"]==cp["compute"]["exit"] and target["check"]["exit"]==cp["independent_check"]["exit"] and
         target["receipt"]==cp["check_receipt"] and generation>=cert["pause_generation"],
         "CHECKPOINT_PROOF_CHANGED_AFTER_REHEARSAL")
    immutable=dict(archive_parent=evidence,accepted_archive=a,retained_failure=fp,old_proofs=proofs,
                   next_config=ctx["stages"][20]["config"],next_registry=ctx["stages"][20]["registry"])
    if durable.exists():
        previous,pin=doc(durable,cap=8*MIB)
        need(previous["binding"]==immutable and generation>=previous["pause_generation"],"DURABLE_STAGE20_HANDOFF_DRIFT")
        if prior!=cert["owner"]:
            mark=stage.marks_location(HANDOFF,prior)
            row,_=doc(mark)
            need(row["owner"]==prior and row["accepted_parent"]==pin and row["generation"]<=generation and
                 stage.owner_already_gone(core,prior),"STALE_OR_UNKNOWN_STAGE20_OWNERSHIP")
    else:
        need(prior==cert["owner"],"ORIGINAL_CHECKPOINT_OWNER_MUST_STILL_OWN_LEDGER")
        HANDOFF.mkdir(exist_ok=True)
        pin=ctx["recovery"].save(durable,binding=immutable,pause_generation=generation)
    (HANDOFF/"owner_attempts").mkdir(exist_ok=True)
    ctx["recovery"].save(stage.marks_location(HANDOFF,owner),owner=owner,accepted_parent=pin,generation=generation,action=action)


def wait14(ctx,deadline,*,sleep=time.sleep,clock=time.monotonic):
    core=ctx["old"]["core"]
    while clock()<deadline:
        s=snapshot(core)
        need(not s["paused"] and s["generation"]==0,"OPERATOR_PAUSE_DO_NOT_RESUME")
        path=ARCHIVE_ROOT/"native_terminal.json"
        if path.is_file():
            return parent10(ctx)
        sleep(min(15,max(0,deadline-clock())))
    raise TimeoutError("FINITE_ARCHIVE_PARENT_WAIT_TIMED_OUT")


def phase_argv(action):
    return [str(PYTHON),"-B","-u",str(HERE/"successor.py"),action]


def intent14(ctx,deadline,parent):
    return ctx["recovery"].save(RUN/"14_intent.json",argv=phase_argv("_rehearse"),parent=parent,deadline=deadline)


def phase14(ctx,deadline,parent):
    save=ctx["recovery"].save
    intent=intent14(ctx,deadline,parent)
    argv=phase_argv("_rehearse")
    need(time.monotonic()<deadline,"FINITE_SUCCESSOR_DEADLINE")
    pid,raw,why=ctx["recovery"].native_wait(argv,RUN/"14_scheduler.log",deadline-time.monotonic())
    pointer=read(rehearsal.RUN/"checkpoint_verified.json")[0] if (rehearsal.RUN/"checkpoint_verified.json").is_file() else None
    save(RUN/"14_native_terminal.json",pid=pid,native_exit=raw,wait_stop=why,
         source="OWN_SUBPROCESS_WAIT",intent=intent,checkpoint=pointer)
    need(raw==0 and why is None and pointer is not None,"REHEARSAL_NOT_CERTIFIED")
    return read_outer14(ctx)[0]


def phase20(ctx,deadline,cert):
    save=ctx["recovery"].save
    argv=phase_argv("_stage20")+["run"]
    need(time.monotonic()<deadline,"FINITE_SUCCESSOR_DEADLINE")
    intent=save(RUN/"20_intent.json",argv=argv,deadline=deadline,rehearsal=cert["owner"])
    pid,raw,why=ctx["recovery"].native_wait(argv,RUN/"20_scheduler.log",deadline-time.monotonic())
    save(RUN/"20_native_terminal.json",pid=pid,native_exit=raw,wait_stop=why,
         source="OWN_SUBPROCESS_WAIT",intent=intent,original_adapter_exit=1)
    need(type(raw) is int and raw==1 and why is None,"STAGE20_NATIVE_TERMINAL_RETAINED_FAILURE_EXPECTED")
    core=ctx["old"]["core"]
    s=snapshot(core)
    stage=ctx["stages"][20]
    status,_=doc(STATE/"status.json",cap=MIB)
    reuse=[k for k in ctx["month61_new"] if stage["rows"][k]["task"]["resume_policy"]=="reuse_only"]
    validate_scope(s["rows"],status,stage["versions"],stage["rows"],allow_reuse=reuse)
    need(all(s["rows"][k]["receipt"] is not None and s["rows"][k]["result_identity"] is not None
             for k in ctx["month61_new"]),"MONTH61_CALCULATION_CHECK_RECEIPTS_REQUIRED")
    need(s["owner"]["pid"]==pid and ctx["stage"].owner_already_gone(core,s["owner"]) and
         ctx["recovery"].unowned(core,STATE),"STAGE20_OBSERVED_TERMINAL_MATCHES_LEDGER_OWNER")
    original_failure(ctx,s["rows"])
    archive_success(ctx,s["rows"])
    return dict(registered_records=20,passed_scopes=19,original_adapter_exit=1,frozen_core_native_exit=raw)


def watch(ctx,through,*,await_parent=wait14,rehearse=phase14,advance=phase20,clock=time.monotonic):
    save=ctx["recovery"].save
    deadline=clock()+SECONDS
    try:
        archive=await_parent(ctx,deadline)
        cert=rehearse(ctx,deadline,archive)
        outcome=dict(registered_records=14,passed_scopes=13,original_adapter_exit=1)
        if through==20:
            outcome=advance(ctx,deadline,cert)
        save(RUN/"completed.json",through=through,terminal_counts=outcome,automatic_retries=0)
        return 0
    except BaseException as exc:
        save(RUN/"halted.json",reason=repr(exc),automatic_retries=0,manual_review_required=True)
        raise


def authenticate(ctx,runtime_hash=None):
    intent,_=doc(RUN/"intent.json",runtime_hash,cap=MIB)
    expected=summary(ctx)
    need(intent["controls"]==expected and intent["code"]==current_code() and
         intent["through"] in (14,20) and intent["effects"] is False,"EXACT_ADOPTED_ONE_SHOT_SUCCESSOR")
    return intent


def signal_stop(signum,_frame):
    raise InterruptedError(f"FINITE_SUPERVISOR_SIGNAL_{signum}")


def managed_signals():
    for sig in (signal.SIGHUP,signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,signal_stop)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=("plan","dispatch","_watch","_rehearse","_stage14","_stage20","resume20"))
    p.add_argument("arg",nargs="?")
    p.add_argument("--through",type=int,choices=(14,20),default=20)
    a=p.parse_args()
    ctx=prepare()
    save=ctx["recovery"].save
    if a.mode=="plan":
        exp=summary(ctx)
        need(doc(HERE/"control_plan.json",cap=MIB)[0]==exp,"CONTROL_PLAN_REPRODUCIBILITY")
        print(json.dumps(exp,ensure_ascii=False,sort_keys=True))
        return 0
    if a.mode=="dispatch":
        start,_=doc(ARCHIVE_ROOT/"native_start.json",cap=MIB)
        need(type(start["pid"]) is int and start["pid"]>0 and start["effects"] is False and
             start["argv"]==[str(PYTHON),"-B","-u",str(ARCHIVE_DIR/"recovery_queue.py"),"_watch"],
             "ACTUALLY_DISPATCHED_ARCHIVE_SUPERVISOR")
        RUN.mkdir()
        pin=save(RUN/"intent.json",controls=summary(ctx),code=current_code(),through=a.through)
        cmd=phase_argv("_watch")+[pin["sha256"]]
        with (RUN/"successor.log").open("xb") as out:
            proc=subprocess.Popen(cmd,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
        save(RUN/"launched.json",pid=proc.pid,argv=cmd,detached_session=True)
        print(json.dumps(dict(pid=proc.pid,through=a.through,effects=False),ensure_ascii=False))
        return 0
    control=authenticate(ctx,a.arg if a.mode=="_watch" else None)
    if a.mode=="_watch":
        managed_signals()
        return watch(ctx,control["through"])
    if a.mode=="_rehearse":
        managed_signals()
        intent,_=doc(RUN/"14_intent.json",cap=MIB)
        need(intent["argv"]==phase_argv("_rehearse") and time.monotonic()<intent["deadline"],"EXACT_REHEARSAL_ONE_SHOT")
        return rehearsal.supervise(ctx,intent["parent"],intent["deadline"])
    if a.mode=="_stage14":
        need(a.arg in ("run","pause","resume"),"EXACT_LAUNCHED_REHEARSAL_ACTION")
        if a.arg=="pause":
            rehearsal.verify_pause_intent(ctx)
            return launch_core(ctx,14,a.arg)
        return launch_core(ctx,14,a.arg,admit=lambda db,owner: rehearsal.guard14(ctx,db,a.arg))
    if a.mode=="_stage20":
        intent,_=doc(RUN/"20_intent.json",cap=MIB)
        need(a.arg=="run" and control["through"]==20 and intent["argv"]==phase_argv("_stage20")+["run"] and
             time.monotonic()<intent["deadline"],"EXACT_AUTOMATIC_MONTH61_FIRST_START")
        return launch_core(ctx,20,"run",admit=lambda db,owner: admit20(ctx,db,owner,"run"))
    need(a.mode=="resume20" and control["through"]==20,"EXPLICIT_RESUME20_ONLY")
    return launch_core(ctx,20,"resume",admit=lambda db,owner: admit20(ctx,db,owner,"resume"))


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Exception as e:
        print(str(e),file=sys.stderr)
        raise SystemExit(2)
