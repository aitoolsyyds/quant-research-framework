"""One finite checkpoint rehearsal after the independently checked archive."""
from pathlib import Path
import copy
import os
import subprocess
import sys
import time

from archive_contract import (
    ARCHIVE, FAILED, HERE, MIB, PIPE, PYTHON, STATE, TARGET, doc, module, need, read,
)
from archive_evidence import (
    archive_success, original_failure, parent10, row_scope, settled, snapshot, validate_scope,
)

FROZEN=PIPE/"validation/finite_handover_supervisor_v2"
FROZEN_MAN="158bf0ce09d36440f30914a8d1e23e0e7f9de7c3d3d078d635be02b2c7542278"
FROZEN_LOGIC="7a13f924aa51448ca0d085ff588a40412b88e17b8c8ed1f983970d93fca56b30"
FROZEN_HOST="5005938e1fcac7c3d5c508f7e2acaea5fe4c69b533dfca4860211cd214367d6f"
RUN=HERE/"rehearsal_once"


def native_journal(ctx, root, name, **value):
    return ctx["recovery"].save(root/(name+".json"),**value)


def load_frozen():
    man,pin=doc(FROZEN/"delivery_manifest.json",FROZEN_MAN)
    need(all(read(Path(x["path"]))[0]==x for x in man["code_files"]),"FROZEN_CHECKPOINT_PROOF_IMPLEMENTATION")
    sys.path.insert(0,str(FROZEN))
    try:
        module("supervisor",FROZEN/"supervisor.py",FROZEN_LOGIC)
        env=module("_archive_successor_real_world",FROZEN/"real_world.py",FROZEN_HOST)
    finally:
        sys.path.remove(str(FROZEN))
    return env,pin,man["code_files"]


def argv(action):
    need(action in ("run","pause","resume"),"EXACT_REHEARSAL_ACTION")
    return [str(PYTHON),"-B","-u",str(HERE/"successor.py"),"_stage14",action]


def verify_pause_intent(ctx):
    marker,_=doc(RUN/"pause_intent.json",cap=MIB)
    actual=snapshot(ctx["old"]["core"])
    need(marker["owner"]==actual["owner"] and not actual["paused"] and
         marker["generation"]==actual["generation"] and
         marker["argv"]==argv("pause") and
         marker["rows_digest"]==ctx["old"]["core"].digest(actual["rows"]),
         "PAUSE_ONLY_THE_BOUND_ACTIVE_REHEARSAL")


def same_prior(ctx,rows,parent):
    need(all(settled(k,rows[k],ctx["prior"][FAILED]["identity"]) and rows[k]["identity"]==node["identity"]
             for k,node in ctx["prior"].items()),"UNCHANGED_ARCHIVED_PRIOR_ROWS")
    proof,pin=original_failure(ctx,rows)
    need(parent["failed_evidence"]==pin and proof["original_failed_terminal"]["native_exit"]==1 and
         parent["archive"]==archive_success(ctx,rows),"PRESERVE_ACTUAL_PRIOR_FAILURE_AND_ARCHIVE")
    return True


def certificate(root=RUN):
    report,ref=doc(root/"checkpoint_verified.json",cap=MIB)
    need(report["registered_records"]==14 and report["passed_scopes"]==13 and report["historical_failure"]==FAILED and
         report["original_adapter_exit"]==1 and report["resumed_frozen_core_exit"]==1 and
         report["checkpoint"]["commits"]==128 and report["checkpoint"]["structure_keys"]==739368 and
         report["checkpoint"]["prespecified_numeric_cases"]==5832 and report["effects"] is False,
         "EXACT_ARCHIVE_AWARE_CHECKPOINT_CERTIFICATE")
    events={}
    for name,pin in report["journal"].items():
        need(Path(pin["path"])==root/(name+".json"),"CHECKPOINT_RECEIPT_JOURNAL_PATH")
        events[name]=doc(Path(pin["path"]),pin,cap=8*MIB)[0]
    need(set(events)=={"archive_parent","first_started","pause_gate","first_terminal","prefix_frozen",
                       "resume_started","resume_terminal"} and
         events["first_terminal"]["native_exit"]==3 and events["resume_terminal"]["native_exit"]==1 and
         events["pause_gate"]["pause_command_exit"]==0 and
         events["first_started"]["owner"]["pid"]==events["first_terminal"]["pid"] and
         events["resume_started"]["owner"]["pid"]==events["resume_terminal"]["pid"] and
         events["resume_started"]["owner"]==report["owner"] and
         events["resume_started"]["argv"]==argv("resume") and events["first_started"]["argv"]==argv("run") and
         events["archive_parent"]["epoch"]==report["archive_parent"] and
         events["prefix_frozen"]["count"]==report["checkpoint"]["original_commits"]>0 and
         not (root/"halted.json").exists(),"ACTUAL_CHECKPOINT_PAUSE_AND_RESUME_CHAIN")
    return report,ref


def guard14(ctx,db,action):
    core=ctx["old"]["core"]
    access,_=doc(RUN/"archive_parent.json",cap=MIB)
    prior=access["epoch"]
    if action=="run":
        need(parent10(ctx,leased=True,db=db)==prior,"ARCHIVE_EPOCH_CHANGED_BEFORE_FIRST_CUTOVER")
        return
    gate,_=doc(RUN/"pause_gate.json",cap=MIB)
    first,_=doc(RUN/"first_terminal.json",cap=MIB)
    frozen,_=doc(RUN/"prefix_frozen.json",cap=8*MIB)
    begin,_=doc(RUN/"first_started.json",cap=MIB)
    rows=core.state.records(db)
    row_scope(rows,ctx["stages"][14]["rows"])
    same_prior(ctx,rows,prior)
    status,_=doc(STATE/"status.json",cap=MIB)
    target=rows[TARGET]
    need(core.state.read_owner(db)==begin["owner"] and first["pid"]==begin["owner"]["pid"] and
         ctx["stage"].owner_already_gone(core,begin["owner"]) and first["native_exit"]==3 and
         gate["pause_command_exit"]==0 and core.state.is_paused(db) and
         core.state.pause_generation(db)==gate["generation"]+1==frozen["paused_generation"] and
         status["versions"]==ctx["stages"][14]["versions"] and status["paused"] is True and
         target["state"]=="paused" and target["phase"]=="compute" and target["compute_attempts"]==1 and
         target["check_attempts"]==target["calculated"]==0 and
         all(settled(k,row,ctx["prior"][FAILED]["identity"]) for k,row in rows.items() if k!=TARGET),
         "RESUME_ONLY_THE_CERTIFIED_SINGLE_REHEARSAL_PAUSE")


class World:
    """Reuse the frozen bucket, worker and terminal proof readers."""
    def __init__(self,ctx):
        self.ctx=ctx
        env,pin,pins=load_frozen()
        self.env=env
        self.reader=env.Real()
        self.reader.adopt_supervisor_code(pin,pins)
        self.children=[]
        self.new=ctx["stages"][14]["rows"]

    def preflight(self):
        self.reader.preflight()
        for k in ("config","registry"):
            p=self.ctx["stages"][14][k]
            doc(Path(p["path"]),p)

    def spawn(self,action,root):
        child=self.env.NativeChild(argv(action),root/(action+".log"),self.reader.process)
        self.children.append(child)
        return child

    def pause(self, root, first, before):
        core=self.ctx["old"]["core"]
        with core.state.conductor(STATE):
            self.preflight()
            fresh=snapshot(core)
            need(fresh==before and first.poll() is None and self.reader.worker_live(fresh["rows"][TARGET]),
                 "UNAFFECTED_SCOPED_PAUSE_GATE")
            native_journal(self.ctx,root,"pause_intent",owner=fresh["owner"],generation=fresh["generation"],
                 rows_digest=core.digest(fresh["rows"]),argv=argv("pause"))
            with (root/"pause.log").open("xb") as log:
                reply=subprocess.run(argv("pause"),stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,timeout=20)
        return reply.returncode

    def stop_owned(self):
        errors=[]
        for child in self.children:
            try:
                o=child.identity
                if child.child.poll() is None and self.reader.process(o["pid"])==(o["pgid"],o["start_identity"]):
                    child.child.terminate()
                    child.child.wait(timeout=15)
            except Exception as exc:
                errors.append(dict(pid=child.pid,reason=repr(exc)))
        return errors


def active_gate(world,s,first,parent):
    ctx=world.ctx
    rows=s["rows"]
    need(set(rows) in (set(ctx["prior"]),set(world.new)),"ATOMIC_STAGE14_ADOPTION")
    if set(rows)==set(ctx["prior"]):
        need(s["owner"] in (parent["owner"],first.identity) and not s["paused"],"NO_UNRELATED_OWNER_OR_PAUSE")
        return False
    row_scope(rows,world.new)
    need(s["owner"]==first.identity and not s["paused"] and s["generation"]==parent["pause_generation"] and
         failed_expected(ctx,rows),"STAGE14_SOLE_OWNER_AND_NO_NEW_FAILURE")
    target=rows[TARGET]
    need(target["state"]!="passed" and not target["calculated"],"TARGET_ALREADY_FINISHED_WITHOUT_REHEARSAL")
    active={k for k,v in rows.items() if v["state"] in {"running","checking"}}
    return (active=={TARGET} and target["state"]=="running" and target["phase"]=="compute" and
          target["mode"]=="fresh" and target["compute_attempts"]==1 and target["check_attempts"]==0 and
          all(settled(k,row,ctx["prior"][FAILED]["identity"]) for k,row in rows.items() if k!=TARGET))


def failed_expected(ctx,rows):
    return (settled(FAILED,rows[FAILED],ctx["prior"][FAILED]["identity"]) and
            all(r["state"] not in {"failed","paused","blocked","interrupted","reused"}
                for k,r in rows.items() if k!=FAILED))


def supervise(ctx,parent,deadline,*,root=RUN,build_world=World,clock=time.monotonic,sleep=time.sleep):
    root.mkdir()
    J={}
    stamp=lambda n,**r: J.update({n:native_journal(ctx,root,n,**r)})
    stamp("archive_parent",epoch=parent)
    world=None
    core=ctx["old"]["core"]
    try:
        world=build_world(ctx)
        world.preflight()
        need(parent10(ctx)==parent and not world.reader.out.exists(),"CURRENT_ARCHIVE_PARENT_OR_TARGET_CONFLICT")
        first=world.spawn("run",root)
        stamp("first_started",owner=first.identity,argv=first.argv)
        before={}
        gated=None
        while clock()<deadline:
            need(first.poll() is None,"EARLY_FIRST_SCHEDULER_EXIT")
            s=snapshot(core)
            if active_gate(world,s,first,parent):
                before=world.reader.bucket_pins(hash_payload=False)
                need(len(before)<128,"NO_PARTIAL_CHECKPOINT_PAUSE_REMAINS")
                if before and world.reader.worker_live(s["rows"][TARGET]):
                    gated=s
                    break
            sleep(min(2,max(0,deadline-clock())))
        need(gated is not None,"FINITE_CHECKPOINT_WINDOW_TIMEOUT")
        pause_code=world.pause(root,first,gated)
        stamp("pause_gate",owner=first.identity,generation=gated["generation"],prefix=len(before),pause_command_exit=pause_code)
        need(pause_code==0,"CHECKPOINT_PAUSE_NATIVE_COMMAND_FAILED")
        code=first.wait(deadline)
        stamp("first_terminal",pid=first.pid,native_exit=code)
        need(code==3 and ctx["recovery"].unowned(core,STATE),"SCOPED_PAUSE_MUST_SETTLE_AND_RELEASE")
        paused=snapshot(core)
        target=paused["rows"][TARGET]
        need(paused["owner"]==first.identity and paused["paused"] is True and
             paused["generation"]==gated["generation"]+1 and target["state"]=="paused" and
             target["compute_attempts"]==1 and target["check_attempts"]==target["calculated"]==0,
             "EXACTLY_ONE_REAL_REHEARSAL_PAUSE")
        frozen=world.reader.bucket_pins(hash_payload=True)
        need(0<len(before)<=len(frozen)<128 and all(frozen.get(k,{}).get("commit")==v["commit"] for k,v in before.items()),
             "PREEXISTING_CHECKPOINT_PREFIX_PRESERVED")
        stamp("prefix_frozen",count=len(frozen),buckets=frozen,paused_generation=paused["generation"],
              native_producer=world.reader.paused_proof(target),retained_partial=world.reader.pending())
        world.preflight()
        need(snapshot(core)==paused and ctx["recovery"].unowned(core,STATE),"NO_CONFLICT_BEFORE_REHEARSAL_RESUME")
        second=world.spawn("resume",root)
        stamp("resume_started",owner=second.identity,argv=second.argv)
        raw=second.wait(deadline)
        stamp("resume_terminal",pid=second.pid,native_exit=raw)
        need(raw==1 and ctx["recovery"].unowned(core,STATE),"STAGE14_NATIVE_EXIT_MUST_REFLECT_RETAINED_FAILURE")
        finished=snapshot(core)
        status,_=doc(STATE/"status.json",cap=MIB)
        validate_scope(finished["rows"],status,ctx["stages"][14]["versions"],world.new)
        need(finished["owner"]==second.identity and not finished["paused"] and
             finished["generation"]==paused["generation"] and same_prior(ctx,finished["rows"],parent),
             "STAGE14_NATIVE_OWNER_AND_ORIGINAL_ARCHIVE_MUST_MATCH")
        checkpoint=world.reader.final_result(finished["rows"],frozen)
        need(checkpoint.pop("all_tasks_passed")==13,"EXACT_ORIGINAL_CHECKPOINT_LOGICAL_SCOPE")
        stamp("checkpoint_verified",registered_records=14,passed_scopes=13,historical_failure=FAILED,
              original_adapter_exit=1,resumed_frozen_core_exit=raw,owner=second.identity,
              archive_parent=parent,checkpoint=checkpoint,journal=copy.copy(J),
              pause_generation=finished["generation"])
        return 0
    except BaseException as exc:
        stop=[] if world is None else world.stop_owned()
        stamp("halted",reason=repr(exc),retries=0,child_stop_errors=stop)
        raise
