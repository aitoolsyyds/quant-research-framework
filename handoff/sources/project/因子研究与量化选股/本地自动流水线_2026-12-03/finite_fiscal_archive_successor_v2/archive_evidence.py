"""Validate the retained failure and the separately proved archival result."""
from pathlib import Path
import json
import os
import sqlite3
from contextlib import closing

from archive_contract import (
    ARCHIVE, ARCHIVE_DIR, ARCHIVE_ROOT, FAILED, MIB, REASON, STATE, TARGET, doc, need, read,
)


def failed_row(row, original):
    return (
        row.get("identity")==original and row.get("state")=="failed" and row.get("reason")==REASON and
        row.get("phase")=="compute" and row.get("compute_attempts")==row.get("compute_failures")==1 and
        row.get("check_attempts")==row.get("calculated")==0 and
        all(row.get(k) is None for k in ("pid","pgid","start_identity","receipt","result_identity"))
    )


def settled(key,row,original):
    if key==FAILED:
        return failed_row(row,original)
    return row["state"]=="passed" and row["pid"] is None and row["pgid"] is None and row["start_identity"] is None


def row_scope(rows,nodes):
    need(set(rows)==set(nodes) and all(row["identity"]==nodes[k]["identity"] for k,row in rows.items()),
         "EXACT_LIVE_TASK_IDENTITIES")


def validate_scope(rows,status,versions,nodes,*,allow_reuse=()):
    row_scope(rows,nodes)
    need(all(settled(k,r,nodes[FAILED]["identity"]) or
             (k in allow_reuse and r["state"]=="reused" and r["pid"] is None and r["receipt"] is not None)
             for k,r in rows.items()),"ONLY_BOUND_FAILURE_AND_VERIFIED_TASKS")
    c=status["counts"]
    need(status["versions"]==versions and status["paused"] is False and not status["active_tasks"] and
         status["pending_queue_total"]==0 and c["total"]==len(nodes) and c["failed"]==1 and
         c["passed"]+c["reused"]==len(nodes)-1,"EXACT_SETTLED_STATE_PROJECTION")


def snapshot(core, root=STATE):
    database=root/"pipeline.sqlite3"
    need(database.resolve()==database and database.is_file(),"EXACT_SINGLE_LEDGER")
    with closing(sqlite3.connect(database.as_uri()+"?mode=ro",uri=True,timeout=4)) as db:
        db.execute("PRAGMA query_only=ON")
        db.row_factory=sqlite3.Row
        db.execute("BEGIN")
        return dict(rows=core.state.records(db),owner=core.state.read_owner(db),
                    paused=core.state.is_paused(db),generation=core.state.pause_generation(db))


def original_failure(ctx,rows,root=STATE):
    original=rows[FAILED]
    entry=ctx["prior"][FAILED]
    need(failed_row(original,entry["identity"]),"EXACT_RETAINED_ORIGINAL_FAILURE_ROW")
    core=ctx["old"]["core"]
    recovery=ctx["recovery"]
    portrait,pin=doc(ARCHIVE_ROOT/"original_failure_preserved.json",cap=MIB)
    saved=portrait["original_failed_terminal"]
    folder=root/"attempts"/FAILED/"compute-001"
    launch,completed=core.worker_evidence(root,original)
    need(launch is not None and completed is not None,"ORIGINAL_NATIVE_FAILURE_MISSING")
    proof=core.terminal_proof(folder,launch,completed)
    need(saved==proof and proof["native_exit"]==1 and proof["pid"]==recovery.ADAPTER["pid"] and
         proof["supervisor_pid"]==recovery.WORKER["pid"] and proof["claim_token"]==recovery.TOKEN and
         launch["argv_sha256"]==original["claim_argv_sha256"]==core.digest(entry["task"]["command"]) and
         portrait["archive_task"]==ARCHIVE and portrait["scheduler_wait"] is None and portrait["effects"] is False and
         not (folder/"exit.json").exists(),"ORIGINAL_NATIVE_EXIT_ONE_EVIDENCE_UNCHANGED")
    return portrait,pin


def archive_success(ctx,rows,root=STATE):
    core=ctx["old"]["core"]
    a=ctx["stage"]
    node=ctx["prior"][ARCHIVE]
    row=rows[ARCHIVE]
    need(settled(ARCHIVE,row,node["identity"]) and row["identity"]==node["identity"] and
         row["compute_attempts"]==row["check_attempts"]==1,"ARCHIVE_NEW_TASK_GENUINE_SUCCESS")
    proof=a.native_success(core,root,ARCHIVE,row,node["task"])
    receipt,rp=doc(Path(row["receipt"]),proof["receipt"],cap=MIB)
    expected={
      "structure":{"mode":"full","checked":761076,"expected":761076,"differences":0},
      "numeric":{"mode":"prespecified_sample","checked":5832,"expected":5832,"differences":0}}
    scope=receipt["scope"]
    obs=receipt["observed"]
    measured=obs["metrics"]
    need(scope["family"]=="FISCAL162" and scope["scope"]==ARCHIVE and scope["periods"]==["201202","201203"] and
         obs["counts"]==expected and measured["flow"]=="archive_original_commits" and
         measured["original_adapter_exit"]==1 and measured["original_scheduler_wait"] is measured["original_wrapper_wait"] is None and
         measured["actual_formula_calls"]==measured["original_input_reopens"]==0 and
         measured["io"]==dict(outputs=896,output_bytes=86468044,oracle_files=2,oracle_bytes=2656819,total_bytes=89124863),
         "REQUIRE_COMPLETE_INDEPENDENT_ARCHIVE_PROOF")
    archive_pin,=receipt["artifacts"]
    root_output=Path(node["task"]["outputs"][0])
    archive,ap=doc(root_output/"ARCHIVE_FINALIZED.json",archive_pin["sha256"],cap=MIB)
    need(archive_pin["path"]==ap["path"] and archive["original_task"]==FAILED and archive["task"]==ARCHIVE and
         archive["original_adapter_exit"]==1 and archive["original_wrapper_wait"] is None and
         archive["keys"]==761076 and archive["actual_formula_calls"]==0 and archive["effects"] is False and
         core.checked_receipt(Path(row["receipt"]),node)==row["result_identity"],"ARCHIVE_SLOT_LINK_AND_ARTIFACT_CLOSURE")
    return proof|{"artifact":ap,"verified_receipt":rp}


def old_wait_proof(ctx,root=ARCHIVE_ROOT):
    done,q=doc(root/"queue_result.json",cap=MIB)
    nt,np=doc(root/"native_terminal.json",cap=MIB)
    intended,ip=doc(root/"intent.json",cap=MIB)
    preserved,fp=doc(root/"original_failure_preserved.json",cap=MIB)
    owner=preserved["own_scheduler"]
    expected={k:("failed" if k==FAILED else "passed") for k in ctx["prior"]}
    need(ctx["stage"].identity_ok(owner) and owner["pid"]==owner["pgid"]==nt["pid"] and
         type(nt["native_exit"]) is int and nt["native_exit"]==0 and nt["source"]=="OWN_SUBPROCESS_WAIT" and
         nt["wait_stop"] is None and nt["original_adapter_exit"]==1 and nt["effects"] is False and
         done["frozen_core_return_code"]==1 and done["scope_complete_with_original_failure_retained"] is True and
         done["states"]==expected and done["completion_by_archive_task"]==ARCHIVE and done["original_adapter_exit"]==1 and
         done["old_failed_producer_restarts"]==0 and done["queue_formula_scopes_eligible"]==3 and done["effects"] is False and
         intended["queue_controls"]==ctx["prior_controls"] and intended["fixed_scope"]==ARCHIVE and
         intended["queue_entry"]==read(ARCHIVE_DIR/"recovery_queue.py")[0] and intended["at"]<=preserved["at"]<=done["at"]<=nt["at"],
         "ARCHIVE_QUEUE_ACTUAL_CHILD_TERMINAL_AND_ORIGINAL_FAILURE")
    return dict(owner=owner,terminal=np,queue_result=q,intent=ip,failed_evidence=fp,
         frozen_core_return_code=1,actual_archive_queue_native_exit=0,original_adapter_exit=1)


def parent10(ctx,*,leased=False,db=None):
    witness=old_wait_proof(ctx)
    core=ctx["old"]["core"]
    if leased:
        s=dict(rows=core.state.records(db),owner=core.state.read_owner(db),
               paused=core.state.is_paused(db),generation=core.state.pause_generation(db))
    else:
        s=snapshot(core)
    status,_=doc(STATE/"status.json",cap=MIB)
    validate_scope(s["rows"],status,ctx["prior_versions"],ctx["prior"])
    need(s["owner"]==witness["owner"] and not s["paused"] and s["generation"]==0 and
         ctx["stage"].owner_already_gone(core,witness["owner"]),"ARCHIVE_PRIOR_OWNER_GONE_AND_NO_PAUSE")
    if not leased:
        need(ctx["recovery"].unowned(core,STATE),"ARCHIVE_PRIOR_CONDUCTOR_AND_OWNER_LOCKS_MUST_RELEASE")
    failure,fp=original_failure(ctx,s["rows"])
    archive=archive_success(ctx,s["rows"])
    need(fp==witness["failed_evidence"],"RETAINED_FAILURE_PIN")
    proofs={k:ctx["stage"].native_success(core,STATE,k,row,ctx["prior"][k]["task"])
            for k,row in s["rows"].items() if k not in (FAILED,ARCHIVE)}
    proofs[ARCHIVE]=archive
    return witness|{"archive":archive,"native_tasks":proofs,"historical_failure":FAILED,"passed_scopes":9,
                    "registered_records":10,"pause_generation":0}
