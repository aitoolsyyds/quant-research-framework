"""Verify the next Cross26 segment using the eight completed native segments."""
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.with_name("wave12")
sys.path.insert(0, str(PREVIOUS))
import board112 as previous

base, prior = previous.base, previous.prior
doc, need, pin = previous.doc, previous.need, previous.pin
SCOPE = "cross26.00.2016"
SEGMENT = "128_136"
OWNER = prior.FACTOR / "V1.2全量验收/cross26_wave13_2016_00_offsets128_136_run_001"
NATIVE = HERE / "native" / f"{SCOPE}.segment.{SEGMENT}"
PLAN = HERE / "PREPARED_PLAN.json"
EVIDENCE = HERE / "MODERATOR_NEXT_FROZEN_SCOPE.json"


def prepare():
    base.fresh_owner(OWNER, NATIVE)
    queue_ref = pin(previous.reader.metadata.QUEUE)
    queue = doc(queue_ref)
    closure_ref = pin(PREVIOUS / "MODERATOR_CROSS112_FINAL_READBACK.json")
    closure = doc(closure_ref)
    result_ref = pin(PREVIOUS / "NATIVE_RESULT.json")
    result = doc(result_ref)
    wait = doc(closure["actual_parent_wait"])
    release = doc(closure["same_inode_release"])
    locks = prior.lock_state()
    need(closure["review"]["original_result"] == wait["verification"] == result_ref
         and wait["native_exit"] == 0
         and release["native_parent_wait"] == closure["actual_parent_wait"]
         and release["acquired"] is release["closed"] is True and wait["pid"] not in locks["observed_open_pids"]
         and {key: release[key] for key in ("path", "device", "inode")} ==
             {key: locks[key] for key in ("path", "device", "inode")}, "PREVIOUS_ACTUAL_CROSS_CUSTODY")
    prior.verify_completion({"completion_evidence": result_ref, "native_terminals": result["native_terminals"]})
    jobs = doc(result["queue"])["jobs"]
    rows = previous.prefix()
    proofs = previous.validate_prefix(queue, rows)
    need(jobs[:-1] == [job for job, _ in rows] and jobs[-1]["id"] == "112_120", "EIGHT_FROZEN_PREFIX_JOBS")
    completion = doc(result["completion"])
    eighth = base.ORIGINAL.validated_job(queue, jobs[-1], completion["validated_group"])
    checked = doc(eighth["partial_check"])
    need(eighth["pairs"] == result["files"] and checked["differences"] == 0
         and checked["states"] == {"HELD": 16276} and checked["independent_samples"] == 20,
         "EIGHTH_FROZEN_RESULT_CHANGED")
    proofs.append((completion["validated_group"], eighth))
    need([x for _, member in proofs for x in member["offsets"]] == list(range(0, 128, 8))
         and sum(member["keys"] for _, member in proofs) == 128206
         and sum(job["sample_count"] for job in jobs) == 158, "CROSS_PREFIX_TOTALS_CHANGED")

    job = queue["jobs"][len(proofs)]
    need((job["id"], job["offsets"], job["expected_keys"], job["sample_count"]) ==
         (SEGMENT, [128, 136], 16380, 16), "NEXT_FROZEN_SEGMENT_CHANGED")
    original = doc(job["plan"])
    earlier = next(row for row in previous.reader.history(queue)["remaining_jobs"] if row["segment"] == SEGMENT)
    need(not earlier["bound_historical_members"] and not earlier["validated_completion_present"]
         and not earlier["original_archive_output_present"], "EXISTING_OWNER_REQUIRES_REVIEW")
    staged = base.rebind(original, OWNER)
    request, gold, capsule = prior.context(staged)
    expected = set(map(tuple, staged["prespecified_sample_keys"]))
    fixed = {tuple(row["key"]): row["state"] for row in gold["values"]
             if row["key"][0] in staged["selected_endpoint_dates"]}
    need(set(fixed.keys()) == expected and len(expected) == 16 and set(fixed.values()) == {"HELD"}
         and len(request["sources"]) == 26 and capsule["actual_available_at"] is None,
         "FROZEN_STATE_SAMPLE_OR_CLOCK_DRIFT")
    for reference in original["source_pins"]:
        path = Path(reference["path"])
        need(pin(path) == reference, "FROZEN_INPUT_HASH_CHANGED")
    caps = doc(staged["request"])["caps"]
    need(shutil.disk_usage(OWNER.parent).free >= caps["disk_floor"] + caps["output_bytes"],
         "ORIGINAL_DISK_FLOOR")
    return staged, {"scope": SCOPE, "segment": SEGMENT, "original_queue": queue_ref,
                    "previous_closure": closure_ref, "original_plan": job["plan"],
                    "prefix_segments": 8, "prefix_keys": 128206, "prefix_fixed_states": 158,
                    "target_keys": 16380, "planned_state_samples": 16, "sources": 26,
                    "source_hashes": len(original["source_pins"]), "owner": str(OWNER),
                    "no_reusable_production_found": True, "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in (["stage"], ["verify"])
    stage, evidence = prepare()
    if sys.argv[1] == "stage":
        need(not PLAN.exists() and not EVIDENCE.exists(), "PRIVATE_PREVIEW_ALREADY_SEALED")
        previous.publish(PLAN, stage)
    else:
        need(doc(pin(PLAN)) == stage, "PREPARED_PLAN_CHANGED")
    evidence["staged_plan"] = pin(PLAN)
    if sys.argv[1] == "stage":
        previous.publish(EVIDENCE, evidence)
    else:
        need(doc(pin(EVIDENCE)) == evidence, "PREVIEW_EVIDENCE_CHANGED")
    print(f"{SCOPE} {SEGMENT} prepared: {evidence['source_hashes']} pinned inputs")
