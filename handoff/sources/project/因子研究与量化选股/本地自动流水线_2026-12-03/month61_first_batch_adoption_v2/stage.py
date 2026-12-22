"""MONTH61 next-stage runner with recoverable, native-attested ownership transfer."""
import argparse
import json
import os
from pathlib import Path
import re
import sys

HOME=Path(__file__).resolve().parent
V1=HOME.parent/"month61_first_batch_adoption_v1"
sys.path.insert(0,str(V1))
from common import ADOPTION_PATH,PIPE,STATE,STAGE,bound,doc,module,need,publish,read

V1_SHA="9934f0a9e2a7e15ac5ea02437b6a4223ac54a21816b0d8bec262c4ed3d510c45"
V1_SOURCE_SHA="c5fa8f25ac2dcf936563e72a461224e20cd76a08e8469de119c845eeb9580976"
previous=module("_month61_frozen_previous_stage",V1/"stage.py",V1_SOURCE_SHA,include=V1)
SUPERVISOR=PIPE/"validation/finite_handover_supervisor_v2"
SUPERVISOR_MANIFEST_SHA="158bf0ce09d36440f30914a8d1e23e0e7f9de7c3d3d078d635be02b2c7542278"
SUPERVISOR_ROOT_SHA="c3775edb84c098def92f0a2959cc45a00d37fd105f37a73bf65bb62d6ca26951"
SUPERVISOR_START_SHA="71e7769209ee164ae5fc504044d669ac549dc5e52f3f0cfec57063d81d649a27"
TARGET="fiscal162cp.201210.201211"
STAMP=re.compile(r"[0-9a-f]{64}")


def ensure_frozen_v1():
    need(Path(previous.__file__)==V1/"stage.py" and read(V1/"stage.py")[0]["sha256"]==V1_SOURCE_SHA,
         "FROZEN_PREVIOUS_STAGE_ENTRY")


def identity_ok(owner):
    return (isinstance(owner,dict) and set(owner)=={"pid","pgid","start_identity"}
            and type(owner["pid"]) is int and owner["pid"]>0 and type(owner["pgid"]) is int and owner["pgid"]>0
            and isinstance(owner["start_identity"],str) and STAMP.fullmatch(owner["start_identity"]) is not None)


def pause_snapshot(db):
    data=dict(db.execute("SELECT key,value FROM settings WHERE key IN ('paused','pause_generation')"))
    need(set(data)=={"paused","pause_generation"} and data["paused"] in ("0","1") and
         str(data["pause_generation"]).isdecimal(),"EXACT_PAUSE_GENERATION")
    return data["paused"]=="1",int(data["pause_generation"])


def validate_handoff(status,rows,paused,identities,added,old_versions,new_versions,action,attested):
    previous_ids=set(identities)
    following=previous_ids|set(added)
    versions=status.get("versions")
    need(versions in (old_versions,new_versions),"LEDGER_VERSION_NOT_AT_PARENT_OR_THIS_BATCH")
    present=set(rows)
    need(present in (previous_ids,following),"UNEXPECTED_LIVE_LEDGER_TASK_SET")
    identities=identities|added
    need(all(r["identity"]==identities[k] for k,r in rows.items()),"LIVE_TASK_IDENTITY_DRIFT")
    need(all(rows[k]["state"]=="passed" and rows[k]["pid"] is None for k in previous_ids),
         "PARENT_13_NOT_NATURALLY_COMPLETE")
    counts=status["counts"]
    n=counts["total"]
    need(type(status["paused"]) is bool and n in (13,19) and n<=len(present) and
         all(x["id"] in added for x in status["active_tasks"]),"STATUS_CANNOT_EXCEED_ATTESTED_LEDGER")
    if n==13:
        need(counts["passed"]==13 and counts["reused"]==0 and not status["active_tasks"] and status["pending_queue_total"]==0,
             "PARENT_13_PROJECTION_NOT_SETTLED")
    else:
        need(counts["passed"]>=13,"REGISTERED_STATUS_LOST_PARENT_SUCCESS")
    if not attested:
        need(present==previous_ids and versions==old_versions and n==13 and
             status["paused"] is False and not paused and action=="run",
             "FIRST_ADOPTION_REQUIRES_NATURALLY_SETTLED_RUN")
        return "settled_parent"
    resumable=paused or any(rows[k]["state"] in {"paused","interrupted"} for k in added if k in present)
    need(action==("resume" if resumable else "run"),"SELECT_RUN_OR_RESUME_FROM_ACTUAL_LEDGER")
    if present==previous_ids:
        return "attested_before_registration"
    if versions==old_versions:
        return "registered_before_snapshot"
    return "same_batch_restart"


def native_success(core,root,task_id,row,task):
    """Validate persisted success metadata against native launch/wait and check receipt."""
    need(row["calculated"]==1 and all(row[k] is None for k in ("pid","pgid","start_identity")) and
         json.loads(row["outputs"])==task["outputs"] and row["mode"] in {"fresh","checkpoint"},
         "PARENT_SETTLED_TASK_OUTPUT_AND_MODE")
    proof={}
    for phase in ("compute","check"):
        attempt=row[f"{phase}_attempts"]
        need(type(attempt) is int and attempt>0,"PARENT_NATIVE_ATTEMPT_REQUIRED")
        folder=root/"attempts"/task_id/f"{phase}-{attempt:03}"
        terminal,exit_ref=doc(folder/"exit.json",cap=4096)
        command=task["command" if phase=="compute" else "check_command"]
        argv=core.digest(command)
        names={"worker_launched","adapter_launched","worker_completed"}
        need(terminal["schema_version"]==2 and terminal["phase"]==phase and terminal["mode"]==row["mode"] and
             terminal["reason"] is None and type(terminal["native_exit"]) is int and terminal["native_exit"]==0 and
             type(terminal["supervisor_exit"]) is int and terminal["supervisor_exit"]==0 and
             terminal["pid"]==terminal["adapter_pid"] and type(terminal["pid"]) is int and terminal["pid"]>0 and
             isinstance(terminal["claim_token"],str) and re.fullmatch(r"[0-9a-f]{32}",terminal["claim_token"]) and
             set(terminal["proofs"])==names,"PARENT_NATIVE_COMMAND_DID_NOT_EXIT_ZERO")
        stamps={}
        for k in sorted(names):
            stamps[k],_=doc(folder/f"{k}.json",terminal["proofs"][k],cap=4096)
            p=stamps[k]
            need(p["argv_sha256"]==argv and p["claim_token"]==terminal["claim_token"] and
                 p["pid"]==p["pgid"]==terminal["supervisor_pid"]==terminal["supervisor_pgid"] and
                 p["start_identity"]==terminal["supervisor_start_identity"] and STAMP.fullmatch(p["start_identity"]),
                 "PARENT_NATIVE_PHASE_OWNER_AND_ARGV")
        a,w=stamps["adapter_launched"],stamps["worker_completed"]
        need(a["adapter_pid"]==w["adapter_pid"]==terminal["pid"] and w["native_exit"]==0 and
             a["adapter_start_identity"]==terminal["adapter_start_identity"] and STAMP.fullmatch(a["adapter_start_identity"]),
             "PARENT_NATIVE_ADAPTER_EXIT_PROOF")
        proof[phase]=dict(exit=exit_ref,proofs=terminal["proofs"],pid=terminal["pid"],argv_sha256=argv)
    receipt_path=folder/"receipt.json"
    receipt,receipt_ref=doc(receipt_path,cap=2**20)
    need(row["claim_token"]==terminal["claim_token"] and row["claim_argv_sha256"]==argv and
         row["receipt"]==str(receipt_path) and isinstance(row["result_identity"],str) and STAMP.fullmatch(row["result_identity"])
         and receipt["task_id"]==task_id and receipt["task_identity"]==row["identity"] and
         receipt["status"]=="passed" and receipt["complete"] is True and
         receipt["scope"]["stage"]==STAGE and receipt["scope"]["efficacy_authorized"] is False,
         "PARENT_INDEPENDENT_RECEIPT_REQUIRED")
    return proof|dict(receipt=receipt_ref,result_identity=row["result_identity"],task_identity=row["identity"])


def supervisor_terminal(base, configuration, old_ids, task_proofs):
    """Consume the finite supervisor's actual child wait and final recovery evidence."""
    root_review,review_pin=doc(PIPE/"controller_checks/supervisor_v2_root_acceptance.json",SUPERVISOR_ROOT_SHA)
    manifest,manifest_pin=doc(SUPERVISOR/"delivery_manifest.json",SUPERVISOR_MANIFEST_SHA)
    need(root_review["code_manifest"]==manifest_pin and root_review["status"]==
         "ROOT_ACCEPTED_FOR_ONE_FINITE_HANDOVER_AND_CHECKPOINT_REHEARSAL" and
         root_review["efficacy"] is False,"SIGNED_FINITE_SUPERVISOR_SOURCE")
    pins=manifest["code_files"]
    need({Path(p["path"]) for p in pins}=={SUPERVISOR/name for name in ("entry.py","real_world.py","supervisor.py")}
         and all(read(Path(pin["path"]))[0]==pin for pin in pins),"FINITE_SUPERVISOR_SOURCE_DRIFT")
    events={}
    frozen={}
    for n,name in ((1,"started"),(2,"old_nine_settled"),(8,"resume_scheduler_launched"),
                   (9,"resume_scheduler_terminal"),(10,"recovery_verified")):
        file=base/f"{n:03}_{name}.json"
        need(file.is_file(),"WAIT_FOR_NATIVE_PARENT_"+name.upper())
        events[name],frozen[name]=doc(file,SUPERVISOR_START_SHA if name=="started" else None)
        need(events[name]["event"]==name,"FINITE_SUPERVISOR_EVENT_IDENTITY")
    need(not list(base.glob("*_halted.json")),"FINITE_SUPERVISOR_REPORTED_HALT")
    began=events["started"]
    owner=events["resume_scheduler_launched"]["identity"]
    pid=events["resume_scheduler_launched"]["pid"]
    terminal=events["resume_scheduler_terminal"]
    parent_old=events["old_nine_settled"]
    final=events["recovery_verified"]
    native_argv=events["resume_scheduler_launched"]["argv"]
    need(began["real_transition_authorized"] is True and began["scope"]["bundle"]==configuration and
         began["scope"]["next_tasks"]==old_ids and began["scope"]["target"]==TARGET and
         set(began["scope"]["old_task_ids"])==set(parent_old["native_tasks"]) and
         all(old_ids[k]==v for k,v in began["scope"]["old_task_ids"].items()) and
         parent_old["scheduler_exit_code"] is None and
         parent_old["code_status"]=="UNKNOWN_NON_CHILD_EXIT_STATUS" and
         parent_old["original_process_gone"] is parent_old["owner_lock_free"] is True,
         "FINITE_SUPERVISOR_EXACT_PARENT_SCOPE")
    need(identity_ok(owner) and owner["pid"]==owner["pgid"]==pid==terminal["pid"] and
         type(terminal["exit"]) is int and terminal["exit"]==0 and
         native_argv[1:]==["-B","-u",str(PIPE/"runtime_multifamily_v2/pipeline.py"),"resume",
                           "--adopt-bundle-sha256",configuration["sha256"]] and
         Path(native_argv[0])==PIPE.parents[1]/".venv-qlib/bin/python" and
         began["at"]<events["resume_scheduler_launched"]["at"]<=terminal["at"]<=final["at"],
         "FINITE_SUPERVISOR_CHILD_ZERO_EXIT_AND_IDENTITY")
    need(final["all_tasks_passed"]==13 and final["effects"] is False and
         final["check_receipt"]==task_proofs[TARGET]["receipt"] and
         final["compute"]["exit"]==task_proofs[TARGET]["compute"]["exit"] and
         final["independent_check"]["exit"]==task_proofs[TARGET]["check"]["exit"],
         "FINITE_SUPERVISOR_RECOVERY_VERIFIED_IDENTITY")
    for task,r in parent_old["native_tasks"].items():
        current=task_proofs[task]
        need(all(r[phase]==current[phase] for phase in ("compute","check")) and
             r["result_identity"]==current["result_identity"],"PARENT_NINE_NATIVE_PROOF_DRIFT")
    return dict(supervisor_manifest=manifest_pin,root_review=review_pin,events=frozen,owner=owner,
                child_scheduler_exit=terminal["exit"],older_nonchild_scheduler_exit=None)


def owner_already_gone(core, owner):
    need(identity_ok(owner),"OWNERSHIP_IDENTITY_REQUIRED")
    return core.process_identity(owner["pid"])!=(owner["pgid"],owner["start_identity"])



def sync_directory(path):
    directory=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def persist_control(path, value):
    pin=publish(path,value)
    sync_directory(path.parent)
    return pin


def marks_location(root, owner):
    need(identity_ok(owner),"EXACT_MARKED_SCHEDULER_IDENTITY")
    return root/"owner_attempts"/f'{owner["pid"]}-{owner["start_identity"]}.json'


def admit_locked(core,db,root,journal,status,new_owner,old_plan,proof,bundle_ref,parent_binding,action,
                 supervisor_evidence):
    """Called by the core only inside both its conductor and owner leases."""
    rows=core.state.records(db)
    paused,generation=pause_snapshot(db)
    identities=proof["unchanged"]
    adds={k:v["identity"] for k,v in proof["added"].items()}
    durable=journal/"accepted_parent.json"
    earlier=durable.is_file()
    mode=validate_handoff(status,rows,paused,identities,adds,proof["old_versions"],proof["versions"],action,earlier)
    parent_proofs={k:native_success(core,root,k,rows[k],old_plan[k]["task"]) for k in identities}
    parent=supervisor_evidence(parent_binding,identities,parent_proofs)
    need(type(parent["child_scheduler_exit"]) is int and parent["child_scheduler_exit"]==0 and
         parent["older_nonchild_scheduler_exit"] is None and owner_already_gone(core,parent["owner"]),
         "NATIVE_PARENT_EXIT_OR_PROCESS_LIVENESS")
    prior=core.state.read_owner(db)
    if earlier:
        content,pin=doc(durable)
        need(content["status"]=="ATTESTED_PARENT_AWAITS_OR_CONTINUES_19_TASKS" and
             content["bundle"]==bundle_ref and content["parent"]==parent and content["parent_tasks"]==parent_proofs
             and generation>=content["pause_generation"],"DURABLE_PARENT_ATTESTATION_DRIFT")
        if prior!=parent["owner"]:
            attempt,_=doc(marks_location(journal,prior))
            need(attempt["owner"]==prior and attempt["accepted_parent"]==pin and
                 attempt["bundle"]==bundle_ref and generation>=attempt["pause_generation"] and
                 owner_already_gone(core,prior),"STALE_OR_UNATTESTED_BATCH_OWNER")
    else:
        need(prior==parent["owner"],"FINISHED_PARENT_OWNER_DOES_NOT_OWN_LEDGER")
        journal.mkdir(exist_ok=True)
        sync_directory(journal.parent)
        pin=persist_control(durable,dict(status="ATTESTED_PARENT_AWAITS_OR_CONTINUES_19_TASKS",
            bundle=bundle_ref,parent=parent,parent_tasks=parent_proofs,pause_generation=generation,effects=False))
    need(identity_ok(new_owner) and core.process_identity(new_owner["pid"])==
         (new_owner["pgid"],new_owner["start_identity"]),"NEW_OWNER_PROCESS_IDENTITY")
    (journal/"owner_attempts").mkdir(exist_ok=True)
    sync_directory(journal)
    persist_control(marks_location(journal,new_owner),dict(bundle=bundle_ref,accepted_parent=pin,owner=new_owner,
            observed_prior_owner=prior,pause_generation=generation,action=action,effects=False))
    return dict(stage=STAGE,handoff=mode,prior_successful=13,pause_generation=generation,
                accepted_parent=pin,native_parent_exit=parent["child_scheduler_exit"])


def start(action,binding,v2_ref,v1_bundle,proof,core,priority):
    final=v1_bundle["future_adoption"]
    need(Path(final["path"])==ADOPTION_PATH and ADOPTION_PATH.is_file() and read(ADOPTION_PATH)[0]==final and
         (STATE/"pipeline.sqlite3").is_file() and (STATE/"status.json").is_file(),"SAME_BATCH_ADOPTION_AND_LEDGER")
    scope=bound(final)
    need(scope["first_batch_limit"] is True and len(scope["annual"])==1 and len(scope["archives"])==5 and
         scope["effects"] is False and scope["requires_settled_parent"]==v1_bundle["parent"],
         "UNCHANGED_CANDIDATE_ACTIVATION_SCOPE")
    parent=bound(binding["parent"])
    _,_,old_plan,_=core.load_plan(Path(parent["config"]["path"]),Path(parent["registry"]["path"]),verify_inputs=False)
    original=core.state.publish_owner
    def publish_owner(db,process):
        status,_=doc(STATE/"status.json")
        report=admit_locked(core,db,STATE,HOME/"handoff_journal",status,process,old_plan,proof,
            v2_ref,binding["parent"],action,
            lambda cfg,ids,proofs: supervisor_terminal(SUPERVISOR/"real_once",cfg,ids,proofs))
        print(json.dumps(report,ensure_ascii=False),flush=True)
        return original(db,process)
    core.state.publish_owner=publish_owner
    return priority.launch(core,Path(v1_bundle["config"]["path"]),Path(v1_bundle["registry"]["path"]),action)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("plan","run","resume"))
    p.add_argument("--bundle-sha256",required=True)
    opt=p.parse_args()
    ensure_frozen_v1()
    binding,pin=doc(HOME/"binding.json",opt.bundle_sha256)
    need(binding["status"]=="MONTH61_FIRST_BATCH_V2_CANDIDATE_ONLY" and binding["effect"] is False
         and binding["previous"]["sha256"]==V1_SHA and binding["state"]==str(STATE) and
         binding["entry"]==read(Path(__file__).resolve())[0],"FROZEN_V2_HANDOFF_BINDING")
    first,_,_,proof,core,priority=previous.checked_bundle(V1_SHA)
    need(first["parent"]==binding["parent"] and first["config"]==binding["config"] and first["registry"]==binding["registry"],
         "ALL_NINETEEN_TASKS_AND_RESOURCES_UNCHANGED")
    if opt.action=="plan":
        target=SUPERVISOR/"real_once/010_recovery_verified.json"
        print(json.dumps(dict(status="PLAN_ONLY",binding=pin,source_v1=V1_SHA,task_count=len(proof["queue"]),
            prior_unchanged=13,all_identities_unchanged=True,real_runs_started=0,live_state_reads=0,effects=False,
            parent_terminal_expected=str(target),parent_terminal_present=target.is_file()),ensure_ascii=False))
        return 0
    return start(opt.action,binding,pin,first,proof,core,priority)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except (KeyError,TypeError,ValueError,OSError,RuntimeError) as exc:
        print(json.dumps(dict(status="REJECTED",reason=str(exc),effects=False),ensure_ascii=False),file=sys.stderr)
        raise SystemExit(2)
