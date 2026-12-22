"""Plan or, after explicit batch adoption, continue the same scheduler-v2 ledger."""
import argparse
import json
from pathlib import Path
import sys

from common import (ADOPTION_PATH,CANDIDATE_STATUS,HOME,STATE,STAGE,bound,doc,load_core,need,read,sources)


def validate_handoff(status,rows,paused,identities,added,old_versions,new_versions,action):
    previous=set(identities)
    following=previous|set(added)
    versions=status.get("versions")
    need(versions in (old_versions,new_versions),"LEDGER_VERSION_NOT_AT_PARENT_OR_THIS_BATCH")
    present=set(rows)
    need(present in (previous,following),"UNEXPECTED_LIVE_LEDGER_TASK_SET")
    target=identities|added
    need(all(r["identity"]==target[k] for k,r in rows.items()),"LIVE_TASK_IDENTITY_DRIFT")
    need(all(rows[k]["state"] in {"passed","reused"} for k in previous),"PARENT_13_NOT_NATURALLY_COMPLETE")
    old_status=versions==old_versions
    if present==previous:
        need(old_status,"NEXT_STAGE_STATUS_BEFORE_REGISTRATION")
    if old_status:
        counts=status["counts"]
        need(counts["total"]==13 and counts["passed"]+counts["reused"]==13 and
             status["active_tasks"]==[] and status["pending_queue_total"]==0 and status["paused"] is False,
             "PARENT_13_STATUS_NOT_SETTLED")
    if present==previous:
        need(not paused and action=="run","FIRST_ADOPTION_REQUIRES_NATURALLY_SETTLED_RUN")
        return "settled_parent"
    resumable=paused or any(rows[k]["state"] in {"paused","interrupted"} for k in added)
    need(action==("resume" if resumable else "run"),"SELECT_RUN_OR_RESUME_FROM_ACTUAL_LEDGER")
    return "registered_before_snapshot" if old_status else "same_batch_restart"


def checked_bundle(expected):
    binding,pin=doc(HOME/"binding.json",expected)
    need(binding["status"]==CANDIDATE_STATUS and binding["stage"]==STAGE and
         binding["adopted"] is binding["effects"] is False and binding["state"]==str(STATE),
         "EXACT_NEXT_STAGE_CANDIDATE")
    parent,parent_pin,root_pin,_,real_pin=sources()
    need(binding["parent"]==parent_pin and binding["root_acceptance"]==root_pin and binding["real_proof"]==real_pin and
         all(read(Path(p["path"]))[0]==p for p in binding["entry_sources"]),"FROZEN_BUNDLE_ENTRY_AND_PROOF")
    config,registry=bound(binding["config"]),bound(binding["registry"])
    proof=bound(binding["identity_diff"])
    own_preflight=bound(binding["metadata_preflight"])
    core,priority=load_core(parent)
    state,limits,items,versions=core.load_plan(Path(binding["config"]["path"]),Path(binding["registry"]["path"]),
                                               verify_inputs=False)
    need(state==STATE and registry["state_dir"]==str(STATE) and config["scope"]==proof["formal_scope"] and
         config["scope"]["definitions"]==527 and len(items)==19 and len(proof["unchanged"])==13 and
         list(items)==proof["queue"] and limits==proof["resource_limits"] and versions==proof["versions"] and
         {k:node["identity"] for k,node in items.items()}==
         proof["unchanged"]|{k:v["identity"] for k,v in proof["added"].items()} and
         own_preflight["quote_or_result_body_opens"]==own_preflight["formula_calls"]==0,
         "EXACT_19_CONFIGURATION_AND_SCOPE")
    return binding,pin,parent,proof,core,priority


def launch_after_natural_finish(action,binding,proof,core,priority):
    final=binding["future_adoption"]
    need(Path(final["path"])==ADOPTION_PATH and ADOPTION_PATH.is_file() and
         read(ADOPTION_PATH)[0]==final and
         (STATE/"pipeline.sqlite3").is_file() and (STATE/"status.json").is_file(),"EXACT_BATCH_ADOPTION_AND_EXISTING_LEDGER")
    need(binding["candidate_adoption"]["sha256"]==final["sha256"],"REVIEWED_ADOPTION_BYTES")
    settings=bound(final)
    need(settings["first_batch_limit"] is True and len(settings["annual"])==1 and len(settings["archives"])==5 and
         settings["effects"] is False and settings["requires_settled_parent"]==binding["parent"],
         "EXACT_SIX_TASKS_AND_NATURAL_HANDOFF")
    original_publish=core.state.publish_owner
    identities=proof["unchanged"]
    added={k:v["identity"] for k,v in proof["added"].items()}

    def verify_before_ownership(db,process):
        # Core calls this only after acquiring the conductor and owner locks. A
        # stale status projection alone cannot authorize changes to the ledger.
        status,_=doc(STATE/"status.json")
        rows=core.state.records(db)
        gate=validate_handoff(status,rows,core.state.is_paused(db),identities,added,
                              proof["old_versions"],proof["versions"],action)
        print(json.dumps(dict(stage=STAGE,handoff=gate,prior_successful=len(identities),
                              new_task_count=len(added)),ensure_ascii=False),flush=True)
        return original_publish(db,process)

    core.state.publish_owner=verify_before_ownership
    return priority.launch(core,Path(binding["config"]["path"]),Path(binding["registry"]["path"]),action)


def plan(binding,pin,proof):
    destination=binding["future_adoption"]
    adopt_path=Path(destination["path"])
    adopted=adopt_path.is_file() and read(adopt_path)[0]==destination
    report=dict(stage=STAGE,dry_run=True,real_processes_started=0,live_state_reads=0,ledger=binding["state"],
                verified_candidate=pin,task_count=len(proof["queue"]),previous_unchanged=13,
                new_tasks=proof["added"],fixed_formal_scope=proof["formal_scope"],limits=proof["resource_limits"],
                allowed_fields=proof["versions"],operator_authority_file_present_and_exact=adopted,
                pending_old_paused_years=27,effects=False)
    print(json.dumps(report,ensure_ascii=False,sort_keys=True))
    return 0


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("plan","run","resume"))
    parser.add_argument("--bundle-sha256",required=True)
    args=parser.parse_args()
    binding,pin,_,proof,core,priority=checked_bundle(args.bundle_sha256)
    if args.action=="plan":
        return plan(binding,pin,proof)
    return launch_after_natural_finish(args.action,binding,proof,core,priority)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except (KeyError,TypeError,ValueError,OSError,RuntimeError) as exc:
        print(json.dumps(dict(status="REJECTED",reason=str(exc),effects=False),ensure_ascii=False),file=sys.stderr)
        raise SystemExit(2)
