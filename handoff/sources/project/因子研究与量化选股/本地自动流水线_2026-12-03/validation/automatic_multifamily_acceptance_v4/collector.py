"""Publish the 14/20-record continuation with the one historical failure retained."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
V2 = HERE.with_name("automatic_multifamily_acceptance_v2")
A = PIPE / "finite_fiscal_archive_successor_v2"
FOLLOW = HERE.with_name("fiscal_archive_follow_v2")
SOURCE_MANIFEST = "714e4bd7155a3487e4b45a8052d95f81e9ab6d17891a69bc038f7e00f225cd6e"
V2_MANIFEST = "ca420068d09a2b3f7486b64994a93dadfad799e367fb88fbfa2f9a32bea36557"
FOLLOW_MANIFEST = "b9215c4a4badeda1bf16d72133f55c6cb140cf555309dc502379a27adf6cf596"
MONTH_SHA = "48a229e9bf355b8338b04fdc0686005e43ab57415d5e85329f8c8278303bf266"
FAILED = "fiscal162.201202.201203"
ARCHIVE = "fiscal162_archive.201202.201203"
REASON = "ORIGINAL_NATIVE_EXIT_1_COMMIT_ARCHIVE_CHECK_SEPARATE"
STAGES = {
    14: ("c6cd8c7cf2f8d9630e02acda27b40c05a8a7640b7ffa70a9b97d522c86bfb930",
         "3163bb236fa06c206ee059ef5f782ac549dc18d71b9de4960883a9024cc91118"),
    20: ("8af6383ec7b34de457fdefe1ccfb4a1bdc08a119be2737a0cc5b753084297a40",
         "4d38841cb9e434b2b091359e0655e8d1af5d363c3f0097db84a848c3b2210a60"),
}
ARCHIVE_BINDING = "99d98a934ce0d2782094f835ccfbb006001b148dbadfc3c138aa53a4cfcf051f"
ORIGINAL_MARKER = "6d338255b4ea588310c895317eda31fc8ef1904dbab690412d4d22bf2d460d13"
ARCHIVE_ACCEPTANCE = "34d38f30a955f5b64a32c76c7f699b1f454c24c139e6f489bd638b858f30a4bd"
INITIAL_ARCHIVE_EXPORT = "ab5f50357d9613d1d20e2422c24541f76f6428ad80374f4da89cd5e2bd826db2"
EXTENSION = "multifamily_acceptance_archive_v4"
EVENT = "AUTOMATIC_MULTIFAMILY_ARCHIVE_STAGE_ACCEPTED_V4"


def need(ok, message):
    if not ok:
        raise ValueError(message)


def pinned(path, digest, cap=8<<20):
    need(path.is_absolute() and path.resolve()==path and 0<path.stat().st_size<=cap, "CONTROL_PATH_OR_SIZE")
    with path.open("rb") as f:
        b=f.read(cap+1)
    need(len(b)<=cap and sha256(b).hexdigest()==digest, f"CONTROL_SHA_DRIFT:{path.name}")
    return b, dict(path=str(path),bytes=len(b),sha256=digest)


def verify_manifest(path, digest, root, *, key="files"):
    raw, pin = pinned(path,digest)
    files=json.loads(raw)[key]
    need(len(files)==len({r["path"] for r in files}), "DUPLICATE_FROZEN_FILE")
    for r in files:
        p=Path(r["path"])
        need(p.parent==root and pinned(p,r["sha256"])[1]==r, "FROZEN_MEMBER_DRIFT")
    return pin, {Path(r["path"]).name:r for r in files}


verify_manifest(V2/"delivery_manifest.json",V2_MANIFEST,V2,key="code_files")
sys.path.insert(0,str(V2))
try:
    import observations as obs
    spec=importlib.util.spec_from_file_location("_multifamily_v2_pinned",V2/"collector.py")
    base=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(base)
finally:
    sys.path.pop(0)
need(Path(obs.__file__)==V2/"observations.py" and Path(base.__file__)==V2/"collector.py","EXACT_V2_MODULES")
ledger=base.ledger
CTL=base.CTL
WORK=base.WORK
ADOPTION=CTL/"自动多家族归档接续验收采用_v4.json"
_project=base.with_global(base.projection,EXTENSION=EXTENSION,EVENT=EVENT)
change=base.with_global(base.changes,EXTENSION=EXTENSION,EVENT=EVENT)
publish=base.with_global(base.publish,changes=change)


def project(ctl, scope):
    current=_project(ctl,scope)
    need(not current["index"].get(base.EXTENSION,{}).get("records"), "PRIOR_MULTIFAMILY_WRITER_ALREADY_POSTED")
    return current


def load():
    cache=obs.Cache()
    original=obs.load(MONTH_SHA)
    core=original["core"]
    a_manifest, files=verify_manifest(A/"delivery_manifest.json",SOURCE_MANIFEST,A)
    bound={}
    for n,(cfg_sha,reg_sha) in STAGES.items():
        config=files[f"config_{n}.json"]
        registry=files[f"registry_{n}.json"]
        need(config["sha256"]==cfg_sha and registry["sha256"]==reg_sha,"EXACT_A_EPOCH_CONTROL_FILES")
        r,limits,nodes,versions=core.load_plan(Path(config["path"]),Path(registry["path"]),verify_inputs=False)
        standard=original["parent_nodes" if n==14 else "nodes"]
        need(r==original["root"] and len(nodes)==n and set(nodes)==set(standard)|{ARCHIVE}
             and all(nodes[k]==v for k,v in standard.items()) and (limits["production_slots"],
             limits["comparison_slots"],limits["memory_budget_bytes"],limits["min_free_disk_bytes"])
             ==(2,1,9<<30,8<<30),"ONLY_ACTUAL_ARCHIVE_ADDITION_TO_EXISTING_TASKS")
        controls=dict(config=config,registry=registry,versions=versions)
        bound[n]=original|dict(nodes=nodes,parent=a_manifest|{"stage14_controls":[
                                  files["config_14.json"],files["registry_14.json"]]},
                               month=controls if n==20 else None,versions=versions,cache=cache,controls=controls)
    need(bound[14]["nodes"][ARCHIVE]==bound[20]["nodes"][ARCHIVE], "ARCHIVE_IDENTITY_CHANGED_AT_MONTH_CUTOVER")
    initial, ip=pinned(PIPE/"controller_checks/fiscal_archive_acceptance_root_export.json",INITIAL_ARCHIVE_EXPORT)
    receipt=json.loads(initial)
    need(receipt["added"]==[FAILED] and receipt["archive_validated"] is True and receipt["exceptions"]==[],
         "EXACT_ORIGINAL_ARCHIVE_PUBLICATION_RECEIPT")
    origin,= (x for x in receipt["verified"] if x["task_id"]==FAILED)
    return dict(epochs=bound,base=original["base"],core=core,root=original["root"],cache=cache,
                producer=a_manifest,archive_record=origin,archive_publication=ip,
                follow_manifest_sha=FOLLOW_MANIFEST)


def classify(ctx, rows, paused):
    seen=set(rows)
    p14,p20=(ctx["epochs"][n]["nodes"] for n in (14,20))
    prior=set(ctx["base"]["nodes"])|{ARCHIVE}
    by_set={frozenset(prior):10,frozenset(p14):14,frozenset(p20):20}
    need(frozenset(seen) in by_set,"EXACT_TEN_FOURTEEN_OR_TWENTY_ROWS")
    epoch=by_set[frozenset(seen)]
    need(all(r["identity"]==p20[k]["identity"] for k,r in rows.items()),"PHYSICAL_QUEUE_IDENTITY_DRIFT")
    original=rows[FAILED]
    need((original["state"],original["reason"],original["phase"],original["compute_attempts"],
          original["compute_failures"],original["check_attempts"],original["calculated"])==
         ("failed",REASON,"compute",1,1,0,0)
         and all(original[k] is None for k in ("pid","pgid","start_identity","receipt","result_identity")),
         "ORIGINAL_NATIVE_ONE_MUST_REMAIN_FAILED")
    for k,r in rows.items():
        if k==FAILED:
            continue
        expected="reused" if k in obs.ARCHIVES else "passed"
        need(r["state"] in obs.WAIT|{expected},f"UNEXPECTED_PHYSICAL_TASK_STATE:{k}:{r['state']}")
    goals=[14,20] if epoch==20 else [14] if epoch==14 else []
    ready=[]
    for n in goals:
        if not paused and all(rows[k]["state"]==("reused" if k in obs.ARCHIVES else "passed")
                              for k in ctx["epochs"][n]["nodes"] if k!=FAILED):
            ready.append(n)
    return dict(epoch=epoch,ready=max(ready,default=None),paused=paused,
                active=sorted(k for k,r in rows.items() if r["state"] in {"running","checking"}),
                successful=sum(r["state"] in {"passed","reused"} for r in rows.values()),
                historical_failures={FAILED:1})


def validate_legacy(ctx, rows, official, *, metadata=True):
    old=ctx["base"]["nodes"]
    pairs=official["index"]["pairs"]
    cached=ctx["archive_record"]
    need(set(pairs)==set(old)-{obs.legacy.FIRST} and pairs[FAILED]==cached,
         "NINE_LOGICAL_SLOTS_AND_EXACT_ARCHIVE_MAPPING")
    actual=rows[ARCHIVE]
    accepted=cached["recovery"]
    need(cached["identity"]==old[FAILED]["identity"] and accepted["task_id"]==ARCHIVE
         and accepted["task_identity"]==actual["identity"]
         and cached["sqlite_result_identity"]==accepted["scheduler_result_identity"]==actual["result_identity"]
         and accepted["original_native_exit"]==1 and accepted["original_scheduler_wait"] is accepted["original_wrapper_wait"] is None
         and actual["state"]=="passed" and actual["compute_attempts"]==actual["check_attempts"]==1,
         "CHECKED_ARCHIVE_MUST_MATCH_ORIGINAL_FORMAL_SLOT")
    for k,n in old.items():
        if k not in {FAILED,obs.legacy.FIRST}:
            need(rows[k]["state"]=="passed" and pairs[k]["identity"]==n["identity"]
                 and pairs[k]["sqlite_result_identity"]==rows[k]["result_identity"], "ORIGINAL_ACCEPTANCE_DRIFT:"+k)
    if not metadata:
        return
    for line in official["raw"][ledger.EVENTS].splitlines():
        item=json.loads(line)
        if item.get("event")==ledger.EVENT and item.get("task_id")==FAILED:
            need(item["recovery"]==accepted,"ORIGINAL_ARCHIVE_INDEX_EVENT_DRIFT")
            break
    else:
        raise ValueError("ORIGINAL_ARCHIVE_EVENT_ABSENT")
    cache=ctx["cache"]
    marker=cache.bound(accepted["original_worker_completion"])
    need(accepted["original_worker_completion"]["sha256"]==ORIGINAL_MARKER
         and type(marker["native_exit"]) is int and marker["native_exit"]==1
         and rows[FAILED]["claim_token"]==marker["claim_token"] and
         rows[FAILED]["claim_argv_sha256"]==marker["argv_sha256"],"ORIGINAL_NATIVE_FAILURE_MARKER_DRIFT")
    node=ctx["epochs"][14]["nodes"][ARCHIVE]
    for phase in ("compute","check"):
        p=obs.native(ctx,node["task"],actual,phase,"fresh")
        need(all(p[k]==accepted["native"][phase][k] for k in ("exit","proofs","pid")), "ARCHIVE_ACTUAL_EXIT_DRIFT")
        status=cache.bound(p["exit"])
        need(type(status["supervisor_exit"]) is int and status["supervisor_exit"]==0
             and status["reconciled_orphan"] is False,"ARCHIVE_REAL_PARENT_WAIT_REQUIRED")
    independent=cache.bound(accepted["independent_receipt"],Path(actual["receipt"]))
    obs.coverage(independent,(761076,5832))
    pilot=ctx["base"]["pilot"]["independent_receipt"]
    need(rows[obs.legacy.FIRST]["state"]=="passed" and rows[obs.legacy.FIRST]["receipt"]==pilot["path"],
         "ORIGINAL_PILOT_RECEIPT_DRIFT")
    cache.bound(pilot)


def follow_terminal(ctx):
    root=PIPE/"controller_checks/fiscal_follow_v2_root_adoption.json"
    follow,fp=ctx["cache"].doc(root)
    run=FOLLOW/"run_once"
    verify_manifest(FOLLOW/"delivery_manifest.json",FOLLOW_MANIFEST,FOLLOW,key="code_files")
    start,sp=ctx["cache"].doc(run/"watch_started.json")
    end,ep=ctx["cache"].doc(run/"watch_terminal.json")
    dispatch,dp=ctx["cache"].doc(run/"dispatch.json")
    intent,ip=ctx["cache"].doc(run/"intent.json")
    pid=follow["actual_dispatch"]["pid"]
    wanted={"fiscal162.201204.201205","fiscal162.201206.201207","fiscal162.201208.201209"}
    need(follow["status"]=="ROOT_ADOPTED_FINITE_REMAINING3_EXPORT_FOLLOW"
         and follow["manifest_sha256"]==FOLLOW_MANIFEST and follow["same_writer_adoption_sha"]==ARCHIVE_ACCEPTANCE
         and follow["actual_dispatch"]["run_once"]==str(run) and follow["actual_dispatch"]["native_dispatch_exit"]==0
         and pid==start["pid"]==end["pid"]==dispatch["pid"] and type(pid) is int and pid>0
         and start["argv"]==dispatch["argv"]==intent["argv"]
         and start["argv"][1:5]==["-B","-u",str(FOLLOW/"follow.py"),"_watch"]
         and intent["adoption_sha"]==ARCHIVE_ACCEPTANCE and dispatch["detached"] is True
         and end["status"]=="ALL_THREE_FISCAL_PAIRS_ACCEPTED" and type(end["native_exit"]) is int and end["native_exit"]==0
         and set(end["state"]["accepted_targets"])==wanted
         and all(x["effects"] is False for x in (follow,start,end,dispatch,intent))
         and ctx["core"].process_identity(pid) is None,"PRIOR_FOLLOW_MUST_BE_TERMINAL_AND_GONE")
    return dict(adoption=fp,start=sp,terminal=ep,dispatch=dp,intent=ip,terminal_source="DETACHED_SELF_RECEIPT_AND_GONE")


def certificate14(ctx, cp, terminal, selected):
    compute=selected["compute"]
    check=selected["check"]
    checkpoint=cp["checkpoint"]
    need(cp["registered_records"]==14 and cp["passed_scopes"]==13 and cp["historical_failure"]==FAILED
         and cp["original_adapter_exit"]==1 and cp["resumed_frozen_core_exit"]==1
         and cp["effects"] is terminal["effects"] is False
         and terminal["source"]=="OWN_SUBPROCESS_WAIT" and type(terminal["native_exit"]) is int
         and terminal["native_exit"]==0 and terminal["wait_stop"] is None
         and checkpoint["structure_keys"]==739368 and checkpoint["prespecified_numeric_cases"]==5832
         and checkpoint["commits"]==128 and 0<checkpoint["original_commits"]<128
         and checkpoint["original_commits"]==selected["details"]["prior_commits"]
         and checkpoint["compute"]["exit"]==compute["exit"] and checkpoint["independent_check"]["exit"]==check["exit"]
         and checkpoint["check_receipt"]==selected["receipt"],"ACTUAL_CHECKPOINT_REHEARSAL_EVIDENCE")


def producer_terminal(ctx, stage, records):
    run=A/"detached_once"
    cache=ctx["cache"]
    cp,cp_pin=cache.doc(A/"rehearsal_once/checkpoint_verified.json")
    t,tp=cache.doc(run/"14_native_terminal.json")
    need(t["checkpoint"]==cp_pin and not (A/"rehearsal_once/halted.json").exists(),"FROZEN_REHEARSAL_CERTIFICATE_PIN")
    certificate14(ctx,cp,t,records[obs.FISCAL])
    required={"archive_parent","first_started","pause_gate","first_terminal","prefix_frozen","resume_started","resume_terminal"}
    need(set(cp["journal"])==required,"REHEARSAL_JOURNAL_SET")
    rehearsal=A/"rehearsal_once"
    j={n:cache.bound(ref,rehearsal/(n+".json")) for n,ref in cp["journal"].items()}
    expected_prefix=cp["checkpoint"]["original_commits"]
    prefix=j["prefix_frozen"]
    need(j["archive_parent"]["epoch"]==cp["archive_parent"] and
         j["first_terminal"]["native_exit"]==3 and j["resume_terminal"]["native_exit"]==1
         and j["pause_gate"]["pause_command_exit"]==0 and j["first_started"]["owner"]["pid"]==j["first_terminal"]["pid"]
         and j["resume_started"]["owner"]==cp["owner"] and cp["owner"]["pid"]==j["resume_terminal"]["pid"]
         and prefix["count"]==expected_prefix==len(prefix["buckets"]), "ACTUAL_PAUSE_AND_PREFIX_NATIVE_EVIDENCE")
    details=records[obs.FISCAL]
    out=Path(ctx["epochs"][14]["nodes"][obs.FISCAL]["task"]["outputs"][0])
    checker=cache.bound(details["receipt"])
    artifact,=checker["artifacts"]
    complete=cache.bound(artifact,out/"producer_attempts/002/complete.json")
    for label,partial in prefix["buckets"].items():
        period, bucket=label.split(":")
        need(complete["commits"][period][str(int(bucket))]==partial["commit"],"PRE_PAUSE_COMMIT_CHANGED")
    if stage==20:
        done,dp=cache.doc(run/"completed.json")
        finish,np=cache.doc(run/"20_native_terminal.json")
        need(done["through"]==20 and done["terminal_counts"]==
             dict(registered_records=20,passed_scopes=19,original_adapter_exit=1,frozen_core_native_exit=1)
             and done["effects"] is finish["effects"] is False and finish["source"]=="OWN_SUBPROCESS_WAIT"
             and type(finish["native_exit"]) is int and finish["native_exit"]==1 and finish["wait_stop"] is None
             and finish["original_adapter_exit"]==1 and not (run/"halted.json").exists(),
             "ACTUAL_STAGE20_TERMINAL_WITH_RETAINED_FAILURE")
        return dict(checkpoint=cp_pin,phase14=tp,phase20=np,completed=dp)
    return dict(checkpoint=cp_pin,phase14=tp)


def observe(ctx, stage, *, reader=obs.snapshot, verifier=obs.verify, official_reader=project,
            verify_history=validate_legacy, verify_producer=producer_terminal):
    rows,paused=reader(ctx)
    state=classify(ctx,rows,paused)
    if state["ready"] is None or state["ready"]<stage:
        return dict(state=state,ready=False,records=[],effects=False)
    if verify_producer is producer_terminal:
        run=A/"detached_once"
        need(not (A/"rehearsal_once/halted.json").exists() and not (run/"halted.json").exists(),
             "ACTUAL_SUCCESSOR_HALT_FOUND")
        if not (run/"14_native_terminal.json").is_file() or (stage==20 and not (run/"completed.json").is_file()):
            return dict(state=state,ready=False,records=[],waiting="ACTUAL_STAGE_NATIVE_TERMINAL",effects=False)
    use=ctx["epochs"][stage]
    official=official_reader(CTL,use)
    verify_history(ctx,rows,official)
    new=set(use["nodes"])-set(use["base"]["nodes"])-{ARCHIVE}
    records={k:verifier(use,use["nodes"][k],rows[k]) for k in sorted(new)}
    fresh,new_paused=reader(ctx)
    classify(ctx,fresh,new_paused)
    need(not new_paused and all(fresh.get(k)==rows[k] for k in use["nodes"]),
         "SELECTED_PHYSICAL_ROWS_MOVED_DURING_VERIFICATION")
    native=verify_producer(ctx,stage,records)
    return dict(state=state,ready=True,records=list(records.values()),stamp=native,effects=False)


def authority(ctx, sha):
    data,pin=ctx["cache"].doc(ADOPTION,{"sha256":sha})
    manifest,own=ctx["cache"].doc(HERE/"delivery_manifest.json")
    follow=follow_terminal(ctx)
    need(data==dict(status="ROOT_ADOPTED_ARCHIVE_MULTIFAMILY_V4",stage=obs.STAGE,effects=False,collector=own,
                    producer=ctx["producer"],prior_follow=follow,shared_work=str(WORK),
                    allowed_outputs=[str(CTL/n) for n in ledger.NAMES]),"EXACT_ARCHIVE_SUCCESSOR_WRITE_ADOPTION")
    (code,)=manifest["code_files"]
    need(code["path"]==str(HERE/"collector.py") and pinned(Path(code["path"]),code["sha256"])[1]==code,
         "ADOPTED_COLLECTOR_V4_CODE_DRIFT")
    return pin


def export(ctx,stage,sha):
    authority(ctx,sha)
    with ledger.writer(WORK):
        authority(ctx,sha)
        recovered=ledger.recover(CTL,WORK)
        report=observe(ctx,stage)
        if not report["ready"]:
            return report | dict(added=[],recovered=recovered or [])
        current=project(CTL,ctx["epochs"][stage])
        # All previously published v4 items must occur in this readback, including in a 14->20 replay.
        need(set(current["records"]) <= {r["task_id"] for r in report["records"]}, "PREVIOUS_V4_RECORD_MISSING")
        added=publish(CTL,WORK,ctx["epochs"][stage],current,report["records"])
        return report | dict(added=added,recovered=recovered or [])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=("plan","dry-run","export"))
    p.add_argument("--stage",type=int,choices=(14,20),default=20)
    p.add_argument("--adoption-sha")
    a=p.parse_args()
    try:
        ctx=load()
        if a.command=="plan":
            view=dict(pid=os.getpid(),scope="controls_only",effects=False,body_opens=0,formal_definitions=527,
                      producer=ctx["producer"],archive=ARCHIVE,retained_failure={FAILED:1},
                      stages={n:dict(controls=e["controls"],identities={k:v["identity"] for k,v in e["nodes"].items()})
                              for n,e in ctx["epochs"].items()},shared_writer=str(WORK))
        elif a.command=="dry-run":
            need(a.adoption_sha is None,"WRITE_ADOPTION_UNUSED_IN_DRY_RUN")
            view=observe(ctx,a.stage)
        else:
            need(a.adoption_sha,"EXACT_ROOT_ADOPTION_REQUIRED")
            view=export(ctx,a.stage,a.adoption_sha)
        print(json.dumps(view,ensure_ascii=False,sort_keys=True))
        return 0
    except (OSError,ValueError,TypeError,KeyError,AttributeError,sqlite3.Error,RuntimeError) as exc:
        print(json.dumps(dict(status="REJECTED",reason=str(exc),effects=False),ensure_ascii=False))
        return 2


if __name__=="__main__":
    raise SystemExit(main())
