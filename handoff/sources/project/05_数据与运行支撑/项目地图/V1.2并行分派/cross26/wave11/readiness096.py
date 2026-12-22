"""Bounded readback of the six retained segments and the next four frozen plans."""

import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"wave10"))
import stage080 as previous

base,prior,metadata = previous.base,previous.prior,previous.metadata
pin,doc,need = previous.pin,previous.doc,previous.need
ROOT = metadata.ROOT_QUEUE
FISCAL = prior.PARALLEL/"fiscal/wave17"
FISCAL_SCOPE = "fiscal162.201812.201901"
OLD_PARENT = previous.HERE/"moderator_080_088_launch"
NEXT = ("096_104","112_120","128_136","144_152")
COUNTS = ((16224,20),(16276,20),(16380,16),(16640,16))


def owner(segment):
    return prior.FACTOR/f"V1.2全量验收/cross26_wave11_2016_00_offsets{segment}_run_001"


def prefix_rows():
    r = doc(pin(previous.RESULT))
    q = doc(r["queue"])
    return previous.prefix() + [(q["jobs"][-1],r["completion"])]


def accepted_prefix(frozen,live):
    ref = pin(previous.RESULT)
    r = doc(ref)
    wait_ref = pin(OLD_PARENT/"WAIT.json")
    wait = doc(wait_ref)
    raw = doc(wait["original_wait"])
    acquired,leaving = (doc(r[k]) for k in ("acquisition","leaving"))
    need(wait["source"] == raw["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == raw["native_exit"] == 0
         and all(wait[k] == raw[k] for k in ("scope","pid","at","stdout","stderr"))
         and wait["pid"] == acquired["pid"] == leaving["pid"] == doc(wait["launch"])["pid"]
         and wait["result"] == ref and doc(wait["launch"])["slot"] == acquired["slot"]
         and r["task"] == previous.TASK and r["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and r["isolated_combined_keys"] == 95706 and r["isolated_combined_state_samples"] == 118
         and r["formal_credit"] == r["formal_writes"] == 0
         and leaving["acquisition"] == r["acquisition"]
         and all(acquired[k] == leaving[k] == live[k] == r["lock_after"][k] for k in ("device","inode"))
         and r["lock_after"]["path"] == live["path"] and not r["lock_after"]["observed_open_pids"]
         and prior.process_identity(wait["pid"]) != tuple(acquired["identity"])
         and wait["pid"] not in live["observed_open_pids"],"080_088_ACTUAL_TERMINAL_OR_RELEASE_CHANGED")
    for s in ("stdout","stderr"):
        need(wait[s] == pin(OLD_PARENT/f"native.{s}"),"080_088_ACTUAL_STREAM_DRIFT")
    prior.verify_completion(dict(completion_evidence=ref,native_terminals=r["native_terminals"]))
    rows = prefix_rows()
    actual_queue = doc(r["queue"])
    need(actual_queue["jobs"] == [job for job,_ in rows] and len(rows) == 6
         and actual_queue["scope"] == frozen["scope"] and actual_queue["request"] == frozen["request"]
         and actual_queue["gold"] == frozen["gold"],"080_088_ACTUAL_CONTINUATION_QUEUE_DRIFT")
    old = previous.validate_prefix(actual_queue,rows[:-1])
    corroborated = previous.checked_result(actual_queue,rows[:-1])
    need(all(r[k] == v for k,v in corroborated.items()),"080_088_CURRENT_NATIVE_B_DRIFT")
    item = doc(r["completion"])["validated_group"]
    old.append((item,base.ORIGINAL.validated_job(actual_queue,rows[-1][0],item)))
    files = [f for _,p in old for f in p["pairs"]]
    need(len(files) == len({f["path"] for f in files}) == 24
         and [i for _,p in old for i in p["offsets"]] == list(range(0,96,8))
         and sum(p["keys"] for _,p in old) == 95706
         and sum(j["sample_count"] for j,_ in rows) == 118,"SIX_EXACT_SEGMENTS_SCOPE_GAP")
    for (actual,_),spec in zip(rows,frozen["jobs"][:6],strict=True):
        need(all(actual[k] == spec[k] for k in ("id","offsets","expected_keys","sample_count")),
             "SIX_RETAINED_JOBS_DIFFER_FROM_ORIGINAL")
    return rows,old,files,dict(result=ref,actual_parent_wait=wait_ref,actual_source_wait=wait["original_wait"],
        native_terminals=r["native_terminals"],native_B=r["comparison"],lock_release=r["leaving"])


def history(frozen):
    offsets = {i for job in frozen["jobs"][6:] for i in job["offsets"]}
    scope = frozen["scope"]
    roots = sorted(p for p in prior.GOAL.glob("cross26*") if p.is_dir())
    roots += sorted(p for p in (prior.FACTOR/"V1.2全量验收").glob("cross26*") if p.is_dir())
    roots += [HERE.parent]
    found = {i:[] for i in offsets}
    unbound = []
    seen = 0
    for root in roots:
        for folder,_,files in os.walk(root):
            if Path(folder).is_relative_to(HERE):
                continue
            matches = [(name,m) for name in files if (m:=re.fullmatch(r"(part|ranks)(\d{3})\.jsonl?\.gz",name))
                       and int(m[2]) in offsets]
            if not matches:
                continue
            seen += len(matches)
            parent = Path(folder)
            candidates = [p/name for p in (parent,parent.parent) for name in
                ("SEGMENT_READY.json","RESULT_READY.json","COMPOSITE_COLLECTION.json") if (p/name).is_file()]
            explicit = False
            for marker in candidates:
                ready = doc(pin(marker))
                ready = ready.get("ready",ready.get("composite",ready))
                info = ready.get("output_scope",ready.get("scope"))
                if not isinstance(info,dict) and isinstance(ready.get("request"),dict):
                    info = doc(ready["request"]).get("scope")
                if isinstance(info,dict) and str(info.get("year")) == "2016" and info.get("bucket") == 0:
                    explicit = True
                    break
            likely = bool(re.search(r"(^|[/_.])2016([/_.]|$)",str(parent)))
            if explicit:
                for name,m in matches:
                    found[int(m[2])].append(dict(path=str(parent/name),member=m[1],marker=pin(marker)))
            elif likely:
                unbound.extend(str(parent/name) for name,_ in matches)
    jobs = []
    for job in frozen["jobs"][6:]:
        old = doc(job["plan"])
        out = Path(old["execution_invocation"]["target"])
        members = [x for offset in job["offsets"] for x in found[offset]]
        jobs.append(dict(segment=job["id"],offsets=job["offsets"],original_archive_target=str(out),
            original_archive_output_present=out.exists(),committed_marker_present=(out/"SEGMENT_READY.json").is_file(),
            validated_completion_present=(out.parent/"COMPLETED.json").is_file(),bound_historical_members=members,
            exact_native_historical=[
                str(p) for root in roots if "2016_independent" in root.name
                for p in root.glob(f"**/native/{scope}.segment.{job['id']}/compute.launch.json")],
            decision="NO_AUTHORIZED_RETAINED_PAIR_OR_PREFIX_FOUND" if not members else "REVIEW_FIRST_NO_RECOMPUTE"))
    return dict(scanned_roots=[str(p) for p in roots],candidate_named_members=seen,
                unbound_2016_candidate_names=unbound,remaining_jobs=jobs,
                admitted_historical_reuse_beyond_six=False)


def preflight():
    live = prior.lock_state()
    qref = pin(metadata.QUEUE)
    frozen = doc(qref)
    rows,groups,files,terminal = accepted_prefix(frozen,live)
    adopted_ref = pin(ROOT/"sources/2016/INPUT_SOURCE_BINDING.json")
    adopted = doc(adopted_ref)
    need(adopted == prior.binding.adoption("2016"),"FROZEN_2016_INPUT_PERMISSION_CHANGED")
    source_anchor = doc(pin(previous.PLAN))["source_pins"]
    details = []
    for index,(segment,counts) in enumerate(zip(NEXT,COUNTS,strict=True),start=6):
        j = frozen["jobs"][index]
        ref = j["plan"]
        plan = doc(ref)
        need(j["id"] == segment and (j["expected_keys"],j["sample_count"]) == counts
             and plan["source_pins"] == source_anchor and len(source_anchor) == 204
             and plan["request"] == adopted["request"] and plan["gold"] == adopted["gold"]
             and plan["shared_manifest"] == adopted["capsule"],"ORIGINAL_NEXT_SCOPE_OR_READSET_CHANGED")
        req,gold,capsule = prior.context(plan)
        keys,states = previous.dates_and_keys(plan,req,gold)
        need((len(keys),len(states)) == counts and capsule["actual_published_at"] is capsule["actual_available_at"] is None,
             "FROZEN_KEYS_STATES_OR_ACTUAL_CLOCK_CHANGED")
        argv = prior.segment_invocation(plan,ref)
        new_owner = owner(segment)
        need(not new_owner.exists() and new_owner.resolve() == new_owner,"PROPOSED_ISOLATED_OWNER_NOT_FRESH")
        details.append(dict(segment=segment,ordinal=index+1,original_plan=ref,keys=len(keys),fixed_states=len(states),
            offsets=j["offsets"],dates=plan["selected_endpoint_dates"],state="HELD",finite_numeric_samples=0,
            reference=previous.reference_condition(plan,req),original_argv_contract=argv,proposed_owner=str(new_owner),
            consume_only_after=[s["id"] for s in frozen["jobs"][:index]],
            prepared_only=index!=6, eligibility_readset=adopted_ref))
    scan = history(frozen)
    need(not scan["unbound_2016_candidate_names"] and all(
        not r["bound_historical_members"] and not r["committed_marker_present"]
        and not r["validated_completion_present"] for r in scan["remaining_jobs"]),
        "POSSIBLE_OLD_RESULT_CANDIDATE_MUST_BE_REVIEWED_BEFORE_RECOMPUTE")
    ref = pin(FISCAL/"moderator_native_launch/MODERATOR_LIVE_READBACK.json")
    fiscal = doc(ref)
    staged = pin(FISCAL/"STAGING.json")
    stage = doc(staged)
    last = doc(doc(pin(previous.RESULT))["acquisition"])
    need(fiscal["scope"] == stage["scope"] == FISCAL_SCOPE
         and stage["shared_lock"] == {k:live[k] for k in ("path","device","inode")}
         and last["inode"] == live["inode"],"REGISTERED_FISCAL_SCOPE_OR_LOCK_CHANGED")
    state = prior.reconcile(prior.S.snapshot(prior.OFFICIAL))[0][prior.AXIS]
    need(frozen["scope"] not in state["accepted_scopes"],"WHOLE_YEAR_ALREADY_ACCEPTED")
    return dict(status="SIX_RETAINED_AND_FOUR_FROZEN_CANDIDATES_READ_ONLY",at=prior.now(),queue=qref,
        previous_080=terminal,retained=[dict(job=j,completion=c,B=i["proof"],partial_check=p["partial_check"],
            payload=p["pairs"]) for (j,c),(i,p) in zip(rows,groups,strict=True)],
        retained_keys=95706,retained_fixed_states=118,previous_output_budget=prior.full_scope_output_budget(req,files),
        candidates=details,history=scan,remaining_now=10,remaining_after_next=9,remaining_keys_after_next=143910,
        remaining_samples_after_next=174,whole_bucket_credit=0,
        official_axis={"bucket_years":state["accepted_bucket_years"],"keys":state["accepted_keys"]},
        fiscal_registration=ref,fiscal_staging=staged,fiscal_parent=fiscal["parent_pid"],
        fiscal_compute=fiscal["compute_pid"],fiscal_currently_on_inode=fiscal["parent_pid"] in live["observed_open_pids"],
        lock_observation=live,production_started=False,formal_writes=0,lock_opened=False)


if __name__ == "__main__":
    import json
    sys.addaudithook(metadata.prevent_effects)
    print(json.dumps(preflight(),ensure_ascii=False))
