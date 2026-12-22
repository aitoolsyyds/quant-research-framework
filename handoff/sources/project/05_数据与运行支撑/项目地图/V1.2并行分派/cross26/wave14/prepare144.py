"""Read-only native preflight of the exact next Cross26 segment."""

from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys


HERE = Path(__file__).resolve().parent
WAVE13 = HERE.with_name("wave13")
sys.path.insert(0, str(WAVE13))
import prepare128 as frozen
import board128
from execution import inventory


base, prior = frozen.base, frozen.prior
doc, need, pin, publish = frozen.doc, frozen.need, frozen.pin, board128.publish
reader = frozen.previous.reader
frozen_grid = reader.previous.dates_and_keys
reference_condition = reader.previous.reference_condition
SEGMENT = "144_152"
OFFSETS = [144, 152]
TASK = f"{frozen.SCOPE}.segment.{SEGMENT}"
OWNER = prior.FACTOR / "V1.2全量验收/cross26_wave14_2016_00_offsets144_152_run_001"
NATIVE = HERE / "native" / TASK
PLAN = HERE / "PREPARED_PLAN.json"
RECEIPT = HERE / "NATIVE_PREFLIGHT.json"


def predecessor(lock):
    moderator_ref = pin(WAVE13 / "MODERATOR_ACTUAL_TERMINAL_READBACK.json")
    result_ref = pin(board128.RESULT)
    wait_ref = pin(WAVE13 / "continuation_wait/WAIT.json")
    release_ref = pin(prior.PARALLEL / "fiscal/wave20/CROSS128_ACTUAL_RELEASE.json")
    moderator, result, wait, release = map(doc, (moderator_ref, result_ref, wait_ref, release_ref))
    launch, acquired, leaving = map(doc, (wait["launch"], result["acquisition"], result["leaving"]))
    stamp = board128.clock
    stdout = Path(board128.exact(wait["stdout"])["path"]).read_bytes()
    board128.exact(wait["stderr"])
    need(moderator["status"] == "CROSS128_ACTUAL_OUTPUT_AND_FROZEN_STATE_COMPARISON_READBACK_PASSED"
         and moderator["native_result"] == release["verification"] == result_ref
         and moderator["actual_parent_wait"] == release["native_parent_wait"] == wait_ref
         and moderator["same_inode_release"] == release_ref and moderator["physical"] == result["files"]
         and json.loads(stdout) == result
         and result["task"] == board128.TASK and result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
         and wait["pid"] == launch["pid"] == acquired["pid"] == leaving["pid"]
         and wait["pid"] not in lock["observed_open_pids"]
         and acquired["slot"] == launch["slot"] and acquired["launcher"] == pin(WAVE13 / "board128.py")
         and leaving["acquisition"] == result["acquisition"]
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and all(release[k] == result["lock_after"][k] == lock[k] for k in ("path", "device", "inode"))
         and all(acquired[k] == leaving[k] == lock[k] for k in ("device", "inode"))
         and stamp(launch["at"]) <= stamp(acquired["at"]) <= stamp(leaving["at"]) <= stamp(wait["at"])
         <= stamp(release["acquired_at"]) <= stamp(release["closed_at"])
         and result["formal_credit"] == result["formal_writes"] == 0 and not result["whole_year_complete"],
         "WAVE13_ACTUAL_TERMINAL_OR_SAME_INODE_RELEASE_DRIFT")
    prior.verify_completion({"completion_evidence": result_ref, "native_terminals": result["native_terminals"]})
    return result, {"native_result": result_ref, "moderator": moderator_ref, "parent_wait": wait_ref,
                    "native_terminals": result["native_terminals"], "same_inode_release": release_ref}


def prefix(queue, result):
    rows = board128.prefix()
    produced_queue = doc(result["queue"])
    jobs = produced_queue["jobs"]
    need(len(rows) == 8 and len(jobs) == 9 and jobs[:-1] == [job for job, _ in rows]
         and jobs[-1]["id"] == board128.SEGMENT
         and all(produced_queue[k] == queue[k] for k in ("scope", "request", "gold", "full_output_endpoints")),
         "WAVE13_ACTUAL_QUEUE_NOT_EXACT_FROZEN_PREFIX")
    proofs = board128.validate_prefix(queue, rows)
    terminal = board128.checked_result(produced_queue, rows)
    need(all(result[k] == value for k, value in terminal.items()), "WAVE13_ORIGINAL_B_READBACK_DRIFT")
    last_check = doc(result["completion"])["validated_group"]
    proofs.append((last_check, base.ORIGINAL.validated_job(queue, jobs[-1], last_check)))
    all_keys, all_samples, paths, digests, readbacks = set(), set(), set(), set(), []
    for job, original, (_, proof) in zip(jobs, queue["jobs"][:9], proofs, strict=True):
        need(all(job[k] == original[k] for k in ("id", "offsets", "expected_keys", "sample_count")),
             "PREFIX_JOB_FROZEN_SHAPE_DRIFT")
        plan = doc(job["plan"])
        original_plan = doc(original["plan"])
        need(all(plan[k] == original_plan[k] for k in ("selected_endpoint_dates", "prespecified_sample_keys",
                                                        "request", "gold", "source_pins")),
             "PREFIX_PLAN_FROZEN_DOMAIN_DRIFT")
        expected, fixed = frozen_grid(plan, doc(plan["request"]), doc(plan["gold"]))
        found, sampled, digest = set(), {}, sha256()
        for item in proof["pairs"]:
            member = Path(board128.exact(item)["path"])
            need(member not in paths and item["sha256"] not in digests, "PREFIX_DUPLICATE_PAYLOAD")
            paths.add(member)
            digests.add(item["sha256"])
            if not member.name.startswith("part"):
                continue
            with gzip.open(member, "rt", encoding="utf-8") as stream:
                for line in stream:
                    row = json.loads(line)
                    key = (row["period"], row["native"], row["source_id"], row["component"])
                    state = (row["state"], row["raw"], row["exact"])
                    need(key in expected and key not in found and key not in all_keys
                         and state == ("HELD", None, None), "PHYSICAL_PREFIX_DUPLICATE_OR_INVALID_ROW")
                    found.add(key)
                    digest.update(json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
                    if key in fixed:
                        sampled[key] = state
        ready_ref = pin(Path(job["directory"]) / "output/SEGMENT_READY.json")
        ready = doc(ready_ref)
        need(found == expected and sampled == fixed and not (all_samples & sampled.keys())
             and digest.hexdigest() == ready["key_sha256"]
             and (len(found), len(sampled)) == (job["expected_keys"], job["sample_count"]),
             "PHYSICAL_PREFIX_FROZEN_GRID_OR_DIGEST_MISMATCH")
        all_keys.update(found)
        all_samples.update(sampled)
        readbacks.append({"segment": job["id"], "offsets": job["offsets"], "keys": len(found),
                          "samples": len(sampled), "ready": ready_ref, "payload": proof["pairs"],
                          "native_comparison": proof["partial_check"]})
    need([offset for row in readbacks for offset in row["offsets"]] == list(range(0, 144, 8))
         and len(paths) == 36 and len(all_keys) == result["isolated_combined_keys"] == 144586
         and len(all_samples) == result["isolated_combined_state_samples"] == 174,
         "EXACT_NINE_SEGMENT_COUNTS_OR_OFFSETS_DRIFT")
    return all_keys, all_samples, readbacks


def preflight():
    base.fresh_owner(OWNER, NATIVE)
    need(OWNER.resolve() == OWNER and NATIVE.resolve() == NATIVE, "NONCANONICAL_PROPOSED_OWNER")
    live = prior.lock_state()
    result, terminal = predecessor(live)
    queue_ref = pin(reader.metadata.QUEUE)
    queue = doc(queue_ref)
    prior_keys, prior_samples, physical = prefix(queue, result)
    job = queue["jobs"][len(physical)]
    need((job["id"], job["offsets"], job["expected_keys"], job["sample_count"]) ==
         (SEGMENT, OFFSETS, 16640, 16), "NEXT_FROZEN_SEGMENT_DRIFT")
    original = doc(job["plan"])
    adopted = doc(queue["input_source_binding"])
    need(adopted == prior.binding.adoption("2016")
         and original["request"] == queue["request"] == adopted["request"]
         and original["gold"] == queue["gold"] == adopted["gold"]
         and original["shared_manifest"] == adopted["capsule"], "ADOPTED_SOURCE_BINDING_DRIFT")
    anchor = doc(pin(frozen.PLAN))
    need(original["source_pins"] == anchor["source_pins"]
         and len({ref["path"] for ref in original["source_pins"]}) == 204, "FROZEN_SOURCE_SET_DRIFT")
    invocation = original["execution_invocation"]
    native_argv = prior.segment_invocation(original, job["plan"])
    need(str(Path(inventory.__code__.co_filename).resolve().parent) == str(Path(invocation["program"]["path"]).parent)
         and str(Path(prior.context.__code__.co_filename).resolve()) == invocation["program"]["path"],
         "ORIGINAL_NATIVE_ADAPTER_IDENTITY_DRIFT")
    staged = base.rebind(original, OWNER)
    request, gold, capsule = prior.context(staged)
    blocks, endpoints = inventory(request, OFFSETS)
    keys, samples = frozen_grid(staged, request, gold)
    dates = staged["selected_endpoint_dates"]
    unique_fixed = {tuple(row["key"]) for row in gold["values"] if row["key"][0] in dates}
    need(len(dates) == len(set(dates)) == 16 and dates == [day for offset in OFFSETS for day in blocks[offset]]
         and endpoints == queue["full_output_endpoints"] == 252
         and len(keys) == 16640 and len(samples) == len(unique_fixed) == 16
         and len(staged["prespecified_sample_keys"]) == 16
         and sum(row["key"][0] in dates for row in gold["values"]) == 16
         and not prior_keys & keys and not prior_samples & samples.keys()
         and not ({key[0] for key in prior_keys} & set(dates))
         and capsule["actual_available_at"] is capsule["actual_published_at"] is None,
         "TARGET_GRID_DUPLICATE_OVERLAP_OR_PIT_DRIFT")
    history = reader.history(queue)
    earlier = next(row for row in history["remaining_jobs"] if row["segment"] == SEGMENT)
    target_names = {f"{prefix}{offset:03d}.{suffix}.gz" for offset in OFFSETS
                    for prefix, suffix in (("part", "jsonl"), ("ranks", "json"))}
    unbound = [path for path in history["unbound_2016_candidate_names"] if Path(path).name in target_names]
    need(not any(earlier[field] for field in ("bound_historical_members", "exact_native_historical",
                                               "validated_completion_present", "committed_marker_present",
                                               "original_archive_output_present")) and not unbound,
         "TARGET_POSSIBLE_PRIOR_OWNER_OR_PAYLOAD_REQUIRES_REVIEW")
    payload = [ref for row in physical for ref in row["payload"]]
    budget = prior.full_scope_output_budget(request, payload)
    disk_free = shutil.disk_usage(OWNER.parent).free
    minimum = request["caps"]["disk_floor"] + request["caps"]["output_bytes"]
    need(disk_free >= minimum, "ORIGINAL_DISK_FLOOR")
    formal = prior.reconcile(prior.S.snapshot(prior.OFFICIAL))[0][prior.AXIS]
    need(frozen.SCOPE not in formal["accepted_scopes"], "WHOLE_SCOPE_ALREADY_FORMALLY_ACCEPTED")
    stable = {"status": "ORIGINAL_NATIVE_READ_ONLY_PREFLIGHT_PASSED", "task": TASK, "segment": SEGMENT,
              "original_queue": queue_ref, "adopted_input": queue["input_source_binding"],
              "original_plan": job["plan"], "original_native_argv": native_argv,
              "original_native_program": invocation["program"], "original_native_release": invocation["release"],
              "predecessor": terminal, "prefix": physical, "prefix_keys": len(prior_keys),
              "prefix_samples": len(prior_samples), "target_keys": len(keys), "target_samples": len(samples),
              "target_dates": dates, "target_keys_by_date": dict(sorted(Counter(key[0] for key in keys).items())),
              "target_offsets": OFFSETS, "target_reference": reference_condition(staged, request),
              "target_historical_scan": earlier, "source_pins_verified": 204, "frozen_sources": len(request["sources"]),
              "physical_prefix_payloads": len(payload), "duplicate_physical_keys": 0, "target_prefix_overlap_keys": 0,
              "target_prefix_overlap_dates": 0, "target_prefix_overlap_samples": 0, "unbound_target_payloads": unbound,
              "expected_isolated_combined_keys": len(prior_keys) + len(keys),
              "expected_isolated_combined_samples": len(prior_samples) + len(samples),
              "remaining_segments_if_target_passes": len(queue["jobs"]) - len(physical) - 1,
              "original_annual_output_budget_for_retained_prefix": budget, "disk_floor_with_output": minimum,
              "owner": str(OWNER), "native_owner": str(NATIVE), "status_only_fixed_samples": True,
              "finite_numeric_samples": 0, "formal_credit": 0, "production_lock_opened": False,
              "production_started": False, "coordinator_slot_issued": False}
    observed = {"at": prior.now(), "production_lock_metadata_and_lsof": live, "disk_free_bytes": disk_free}
    return staged, stable, observed


def main():
    need(__debug__ and sys.argv[1:] in (["stage"], ["verify"]), "USE_STAGE_OR_VERIFY")
    staged, stable, observed = preflight()
    if sys.argv[1] == "stage":
        need(not PLAN.exists() and not RECEIPT.exists(), "ISOLATED_PREFLIGHT_ALREADY_EXISTS")
        publish(PLAN, staged)
    else:
        need(doc(pin(PLAN)) == staged, "STAGED_PLAN_DRIFT")
    stable["staged_plan"] = pin(PLAN)
    if sys.argv[1] == "stage":
        publish(RECEIPT, {"checks": stable, "observation": observed})
    else:
        need(doc(pin(RECEIPT))["checks"] == stable, "SEALED_PREFLIGHT_CHECK_DRIFT")
    print(json.dumps({"status": stable["status"], "receipt": pin(RECEIPT), "task": TASK,
                      "target_keys": stable["target_keys"], "target_samples": stable["target_samples"],
                      "observed": observed}, ensure_ascii=False))


if __name__ == "__main__":
    main()
