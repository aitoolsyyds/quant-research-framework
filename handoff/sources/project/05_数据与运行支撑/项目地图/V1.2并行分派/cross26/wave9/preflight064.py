"""Read-only check of the next frozen Cross26 2016 B00 continuation."""

from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave8"))
import board048 as previous

prior = previous.prior
pin, doc, need = previous.pin, previous.doc, previous.need
ROOT_QUEUE = prior.GOAL / "cross26_2013_2023_segmented_production_queue_v1"
QUEUE = ROOT_QUEUE / "plans/2016/QUEUE.json"
MATCH = "064_072"
TASK = f"{previous.SCOPE}.segment.{MATCH}"
OWNER = prior.FACTOR / "V1.2全量验收/cross26_wave9_2016_00_offsets064_072_run_001"
FISCAL = prior.PARALLEL / "fiscal/wave15"
EXPECTED = (16042, 17)


def prevent_effects(event, args):
    if event == "fcntl.flock":
        raise PermissionError("READ_ONLY_PREFLIGHT_NO_FLOCK")
    if event == "subprocess.Popen" and Path(os.fsdecode(args[0])).name not in {"ps","lsof"}:
        raise PermissionError("READ_ONLY_PREFLIGHT_NO_NATIVE_SUBPROCESS")
    if event == "open" and isinstance(args[0], (str,bytes)):
        path = Path(os.path.abspath(os.fsdecode(args[0])))
        if (path == prior.LOCK or path.suffix in {".npy",".parquet",".zip"}
                or args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC)):
            raise PermissionError(f"READ_ONLY_PREFLIGHT_EXCLUDED_ACCESS: {path}")


def open_mask(ref):
    path = Path(ref["path"])
    need(pin(path) == ref, "FROZEN_MASK_DRIFT")
    return np.load(path, allow_pickle=False)


def prefix(frozen_queue, live):
    result_ref = pin(previous.RESULT)
    result = doc(result_ref)
    moderator_ref = pin(previous.HERE / "moderator_live_v3/MODERATOR_CROSS26_ACCEPTANCE.json")
    moderator = doc(moderator_ref)
    need(moderator["status"] == "PASS_NATIVE_CROSS26_048_056_STATE_ONLY" and moderator["native_result"] == result_ref
         and moderator["native_terminals"] == result["native_terminals"]
         and moderator["payload_sha256_verified"] == result["files"]
         and moderator["productive_rows"] == result["keys"] == 15808
         and moderator["fixed_states_checked"] == result["fixed_state_samples"] == 14
         and not result["whole_year_complete"] and result["formal_credit"] == 0,
         "048_056_NOT_INDEPENDENTLY_ACCEPTED")
    prior.verify_completion(dict(completion_evidence=result_ref,native_terminals=result["native_terminals"]))
    acquired = doc(result["acquisition"])
    leaving = doc(result["leaving"])
    parent_wait = doc(moderator["parent_wait"])
    same_lock = moderator["same_lock"]
    need(leaving["acquisition"] == result["acquisition"]
         and parent_wait["source"] == "ACTUAL_PARENT_WAIT" and parent_wait["native_exit"] == 0
         and parent_wait["pid"] == leaving["pid"] == acquired["pid"]
         and all(same_lock[k] == acquired[k] == leaving[k] == live[k] for k in ("device","inode"))
         and same_lock["path"] == live["path"] and same_lock["same_inode_reacquired_and_closed"]
         and prior.process_identity(acquired["pid"]) != tuple(acquired["identity"])
         and acquired["pid"] not in live["observed_open_pids"], "048_056_ORIGINAL_OWNER_OR_RELEASE_CHANGED")
    actual_queue = doc(result["queue"])
    first_three = previous.prefix()
    need(actual_queue["jobs"][:3] == [job for job,_ in first_three]
         and actual_queue["jobs"][3]["id"] == "048_056" and len(actual_queue["jobs"]) == 4
         and actual_queue["scope"] == frozen_queue["scope"]
         and actual_queue["request"] == frozen_queue["request"]
         and actual_queue["gold"] == frozen_queue["gold"], "048_056_DURABLE_QUEUE_CHANGED")
    proofs = previous.validate_prefix(actual_queue,first_three)
    final = previous.checked_result(actual_queue,first_three)
    need(all(result[k] == value for k,value in final.items()), "048_056_NATIVE_CHECK_DRIFT")
    group = doc(result["completion"])["validated_group"]
    proofs.append((group,previous.ORIGINAL.validated_job(actual_queue,actual_queue["jobs"][3],group)))
    all_rows = first_three + [(actual_queue["jobs"][3],result["completion"])]
    rows = []
    for (job,completion), (item,proof), expected in zip(all_rows,proofs,frozen_queue["jobs"][:4],strict=True):
        need(all(job[k] == expected[k] for k in ("id","offsets","expected_keys","sample_count")),
             "DURABLE_PART_OUTSIDE_ORIGINAL_ORDER")
        plan = doc(job["plan"])
        original = doc(expected["plan"])
        need(all(plan[k] == original[k] for k in ("selected_endpoint_dates","prespecified_sample_keys","request","gold")),
             "DURABLE_PART_EXPECTATIONS_CHANGED")
        states = doc(proof["partial_check"])
        need(proof["keys"] == job["expected_keys"] and states["independent_samples"] == job["sample_count"]
             and states["differences"] == 0 and states["states"] == {"HELD":proof["keys"]},
             "DURABLE_PART_KEYS_STATES_OR_SAMPLES_CHANGED")
        rows.append(dict(job=job,completion=completion,B=item["proof"],B_readback=proof["partial_check"],
                         native_compute=proof["exit"],native_B=item["check_exit"],payload=proof["pairs"]))
    files = [ref for row in rows for ref in row["payload"]]
    need([i for row in rows for i in row["job"]["offsets"]] == list(range(0,64,8))
         and len({ref["path"] for ref in files}) == len(files) == 16
         and sum(s["job"]["expected_keys"] for s in rows) == moderator["prefix_keys"] == 63440
         and sum(s["job"]["sample_count"] for s in rows) == moderator["prefix_fixed_state_samples"] == 89,
         "DURABLE_PREFIX_OVERLAP_GAP_OR_TOTAL_DRIFT")
    return rows, result_ref, moderator_ref, files


def frozen_membership(plan, request, gold):
    refs = request["input"]
    selected = plan["selected_endpoint_dates"]
    formal = {tuple(item["key"]):item for item in gold["values"] if item["key"][0] in selected}
    need(set(formal) == set(map(tuple,plan["prespecified_sample_keys"])) and len(formal) == EXPECTED[1]
         and all(item["state"] == "HELD" and item["exact"] is item["raw"] is None for item in formal.values()),
         "NEXT_ORIGINAL_FIXED_STATE_SET_CHANGED")
    inputs = {name:refs[name] for name in ("output_mask","reference_mask","node_proofs","calendar")}
    with open_mask(inputs["output_mask"]) as output:
        in_bucket = output["native"] % 64 == 0
        count_by_date = {day:int(np.count_nonzero(row[in_bucket] == 1))
                         for day,row in zip(output["observations"].tolist(),output["state"],strict=True)}
    output_dates = [day for day,count in count_by_date.items() if count]
    need(len(output_dates) == 252 and output_dates[64:80] == selected
         and sum(count_by_date[d] for d in selected) * 26 == EXPECTED[0], "NEXT_FROZEN_OUTPUT_GRID_CHANGED")
    calendar = {row["period_id"]:row for row in doc(inputs["calendar"])["calendar"]}
    proofs = {row["period"]:row for row in doc(inputs["node_proofs"])["nodes"]}
    fixed_reference = {}
    with open_mask(inputs["reference_mask"]) as reference:
        dates = reference["dates"].tolist()
        need(len(reference["native"]) == 21052 and len(set(dates)) == len(dates), "EXACT_REFERENCE_NATIVE_AXIS")
        for day in selected:
            row = reference["state"][dates.index(day)]
            counts = [int(np.count_nonzero(row == value)) for value in (0,1,2)]
            node = proofs[day]
            close = calendar[day]["close_at"]
            need(sum(counts) == 21052 and node["complete"] and node["asof_at"] == close and node["known_at"]
                 and datetime.fromisoformat(node["known_at"]) <= datetime.fromisoformat(close)
                 and node["locator"].startswith("C136_DECISION_ROW:"), "MODEL_REFERENCE_NOT_OWN_ASOF")
            fixed_reference[day] = dict(excluded=counts[0],eligible=counts[1],unknown=counts[2],
                                        own_close=close,model_known_at=node["known_at"],locator=node["locator"])
    unknown = [row["unknown"] for row in fixed_reference.values()]
    need(all(value > 0 for value in unknown), "STRICT_REFERENCE_STATE_CHANGED_REQUIRES_REVIEW")
    return dict(inputs=inputs, by_target_date=fixed_reference, unknown_range=[min(unknown),max(unknown)],
                fixed_samples=dict(states={"HELD":len(formal)},finite=0),
                complete_rank_reference_dates=0, actual_supply_or_project_clock_proven=False,
                output_qualified_security_dates=sum(count_by_date[d] for d in selected))


def queue_context(lock):
    observed = lock["observed_open_pids"]
    pids = ",".join(map(str,observed))
    processes = subprocess.run(["/bin/ps","-ww","-p",pids,"-o","pid=,ppid=,stat=,command="],
                               text=True,capture_output=True).stdout.splitlines() if pids else []
    admission = pin(FISCAL / "run-001/admission.json")
    launch = pin(FISCAL / "run-001/compute.launch.json")
    fiscal = doc(admission)
    pid = doc(launch)["pid"]
    need((fiscal["lock_device"],fiscal["lock_inode"]) == (lock["device"],lock["inode"]),
         "FISCAL_EXACT_SHARED_INODE_CHANGED")
    return dict(scope="fiscal162.201808.201809",admission=admission,compute_launch=launch,
                original_order=pin(FISCAL / "CONTROLLER_ORDER.json"),
                observed_compute_pid=pid, observed_compute_holding_same_inode=pid in observed,
                observed_processes=processes, shared_lock=lock, next_reservation_confirmed=False)


def preflight():
    queue_ref = pin(QUEUE)
    queue = doc(queue_ref)
    live = prior.lock_state()
    rows, native, moderator, files = prefix(queue,live)
    candidate = queue["jobs"][len(rows)]
    need(candidate["id"] == MATCH and candidate["offsets"] == [64,72]
         and (candidate["expected_keys"],candidate["sample_count"]) == EXPECTED,
         "NEXT_ORIGINAL_FROZEN_ORDER_DIFFERS")
    plan = doc(candidate["plan"])
    source = pin(ROOT_QUEUE / "sources/2016/INPUT_SOURCE_BINDING.json")
    adoption = doc(source)
    need(adoption == prior.binding.adoption("2016") and plan["request"] == adoption["request"]
         and plan["gold"] == adoption["gold"] and plan["shared_manifest"] == adoption["capsule"]
         and plan["source_pins"] == doc(pin(previous.PLAN))["source_pins"] and len(plan["source_pins"]) == 204,
         "EXACT_FROZEN_INPUT_PERMISSION_OR_PINS_CHANGED")
    request, gold, capsule = prior.context(plan)
    need(plan["scope"] == request["scope"] == gold["scope"] and len({r["source_id"] for r in request["sources"]}) == 26
         and capsule["actual_available_at"] is capsule["actual_published_at"] is None,
         "ORIGINAL_FACTOR_OR_PIT_CONTRACT_CHANGED")
    reference = frozen_membership(plan,request,gold)
    argv = prior.segment_invocation(plan,candidate["plan"])
    historical_output = Path(plan["execution_invocation"]["target"])
    need(OWNER.resolve() == OWNER and not OWNER.exists() and not historical_output.exists(),
         "NEXT_CANDIDATE_ALREADY_HAS_OUTPUT")
    state = prior.reconcile(prior.S.snapshot(prior.OFFICIAL))[0][prior.AXIS]
    need(previous.SCOPE not in state["accepted_scopes"], "BUCKET_YEAR_ALREADY_FORMALLY_ACCEPTED")
    return dict(status="READ_ONLY_064_072_ORIGINAL_CONTINUATION_PRECHECK_PASSED",
                at=prior.now(),task=TASK,frozen_queue=queue_ref,frozen_plan=candidate["plan"],
                proposed_future_owner=str(OWNER),original_historical_argv_prechecked=argv,
                adopted_source=source,source_pins=plan["source_pins"],target_dates=plan["selected_endpoint_dates"],
                target_offsets=plan["offsets"],target_keys=EXPECTED[0],target_fixed_states=EXPECTED[1],
                retained_jobs_no_recompute=rows,retained_keys=63440,retained_state_samples=89,
                covered_keys_if_next_passes=63440+EXPECTED[0],covered_state_samples_if_next_passes=89+EXPECTED[1],
                remaining_keys_if_next_passes=queue["keys"]-63440-EXPECTED[0],
                remaining_state_samples_if_next_passes=queue["sample_count"]-89-EXPECTED[1],
                actual_048_056_terminal=native,independent_048_056_acceptance=moderator,
                fixed_reference=reference,resource_caps=request["caps"],
                verified_current_compressed_output_budget=prior.full_scope_output_budget(request,files),
                formal_bucket_years=state["accepted_bucket_years"],formal_keys=state["accepted_keys"],
                queue_observation=queue_context(live), current_production_authorization=None,
                production_launched=False,shared_lock_opened=False,formal_writes=0)


if __name__ == "__main__":
    sys.addaudithook(prevent_effects)
    print(json.dumps(preflight(), ensure_ascii=False, indent=2))
