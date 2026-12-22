"""Run frozen Cross26 segment 112/120 after the actual fiscal and Wave29 pair."""
import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys


HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "wave11"
sys.path.insert(0, str(PREVIOUS))
import board096 as legacy


base, prior, reader = legacy.base, legacy.prior, legacy.ready
adapt, doc, need, pin, publish = legacy.adapt, legacy.doc, legacy.need, legacy.pin, legacy.publish
SCOPE, SEGMENT = legacy.SCOPE, "112_120"
TASK = f"{SCOPE}.segment.{SEGMENT}"
OFFSETS, KEYS, SAMPLES = [112, 120], 16276, 20
OWNER = prior.FACTOR / "V1.2全量验收/cross26_wave12_2016_00_offsets112_120_run_001"
NATIVE = HERE / "native" / TASK
ENTRY = Path(__file__).resolve()
PLAN, SLOT, RESULT = (HERE / n for n in ("PREPARED_PLAN.json", "COORDINATOR_SLOT.json", "NATIVE_RESULT.json"))
CONTRACT = HERE / "CONTINUATION.json"
FISCAL = "fiscal162.201902.201903"
PAIR = ["other39-daily6.60.2023", "month61.43.2016"]
ORDER = [FISCAL, PAIR]
WAVE29 = prior.PARALLEL / "monthly/wave29"
PAIR_JOB = WAVE29 / "pair_controller_candidate_v2/controller_runs/moderator-20261208-2133-recovery"


def predecessor():
    proof = doc(pin(PREVIOUS / "MODERATOR_WAVE11_FINAL_READBACK.json"))
    result = doc(proof["original_result"])
    native_wait = doc(proof["actual_parent_wait"])
    release = doc(proof["same_inode_released"])
    need(proof["original_result"] == pin(PREVIOUS / "NATIVE_RESULT.json")
         and native_wait["native_exit"] == 0 and native_wait["verification"] == proof["original_result"]
         and release["native_parent_wait"] == proof["actual_parent_wait"] and release["acquired"] and release["closed"]
         and result["task"] == legacy.TASK and result["isolated_combined_keys"] == 111930
         and result["isolated_combined_state_samples"] == 138, "PREVIOUS_CROSS_SEGMENT_CUSTODY")
    prior.verify_completion(dict(completion_evidence=proof["original_result"], native_terminals=result["native_terminals"]))
    return result, proof


def prefix():
    result, _ = predecessor()
    jobs = doc(result["queue"])["jobs"]
    need(jobs[:-1] == [j for j, _ in legacy.prefix()] and len(jobs) == 7 and jobs[-1]["id"] == legacy.TASK.split(".")[-1],
         "EXACT_SEVEN_RETAINED_JOBS")
    return legacy.prefix() + [(jobs[-1], result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix() and len(rows) == 7, "EXACT_SEVEN_CROSS_RECEIPTS")
    prior_proofs = legacy.validate_prefix(queue, rows[:-1])
    j, completion = rows[-1]
    item = doc(completion)["validated_group"]
    proof = base.ORIGINAL.validated_job(queue, j, item)
    result, _ = predecessor()
    actual = doc(proof["partial_check"])
    need(proof["keys"] == 16224 and proof["offsets"] == [96, 104] and proof["pairs"] == result["files"]
         and actual["independent_samples"] == 20 and actual["differences"] == 0, "PREVIOUS_CROSS_PRODUCT_DRIFT")
    return prior_proofs + [(item, proof)]


def pair_evidence(live):
    release_ref = pin(WAVE29 / "MODERATOR_V2_SAME_INODE_RELEASE.json")
    release = doc(release_ref)
    parent_ref, result_ref = (pin(PAIR_JOB / name) for name in ("WAIT.json", "RESULT.json"))
    parent, result = doc(parent_ref), doc(result_ref)
    claim = doc(pin(PAIR_JOB / "JOINT_SLOT.json"))
    acq = doc(result["acquisition"])
    gate_ref = pin(WAVE29 / "MODERATOR_V2_PATH_RECOVERY_PRECHECK.json")
    gate = doc(gate_ref)
    fiscal_ref = claim["fiscal_formal"]
    fiscal = doc(fiscal_ref)
    fiscal_release = doc(gate["actual"]["release"])
    formal_ref = pin(WAVE29 / "MODERATOR_RECOVERED_PAIR_FORMAL_POST.json")
    formal = doc(formal_ref)
    lock = {k: live[k] for k in ("path", "device", "inode")}
    need(claim["pair"] == PAIR and claim["issuer_chat"] == prior.COORDINATOR
         and claim["contract_sha256"] == gate["audit"]["contract_sha256"]
         and (PAIR_JOB / "JOINT_SLOT.sha256").read_text().strip() == pin(PAIR_JOB / "JOINT_SLOT.json")["sha256"]
         and parent["source"] == "ACTUAL_PARENT_WAIT" and parent["controller_result"] == result_ref
         and parent["pid"] == acq["pid"] == claim["controller_pid"] and parent["native_exit"] == 0
         and result["status"] == "PASS_PAIR" and result["shared_fd_closed"] and result["drain"]["all_other_openers_gone"]
         and release["parent_actual_wait"] == parent_ref and release["pair_result"] == result_ref
         and release["acquired"] and release["closed"] and {k: release[k] for k in lock} == lock
         and (acq["device"], acq["inode"]) == (lock["device"], lock["inode"]), "ACTUAL_WAVE29_PAIR_CUSTODY")
    for role, counts in (("daily", (70614, 72)), ("month", (25681, 1464))):
        wait = result["waits"][role]
        business = result["business"][role]
        observed = doc(business["receipt"])["observed"]["counts"]
        need(wait == doc(pin(PAIR_JOB / f"{role}.exit.json")) and wait["native_exit"] == 0
             and observed == business["coverage"]
             and (observed["structure"]["checked"], observed["numeric"]["checked"]) == counts
             and all(x["differences"] == 0 for x in observed.values())
             and all(doc(ref)["native_exit"] == doc(ref)["supervisor_exit"] == 0 for ref in business["exits"])
             and wait["pid"] not in live["observed_open_pids"], "ACTUAL_WAVE29_BRANCH_CUSTODY")
    need(fiscal_ref == gate["actual"]["formal"] and fiscal["task"] == FISCAL
         and (fiscal["official_months"], fiscal["official_keys"], fiscal["repeat_added"]) == (112, 43072236, 0)
         and fiscal_release["acquired"] and fiscal_release["closed"] and fiscal_release["inode"] == release["inode"]
         and doc(gate["actual"]["wait"])["native_exit"] == 0
         and datetime.fromisoformat(fiscal_release["closed_at"]) < datetime.fromisoformat(acq["at"])
         and datetime.fromisoformat(parent["at"]) <= datetime.fromisoformat(release["acquired_at"])
         <= datetime.fromisoformat(release["closed_at"]), "ACTUAL_WAVE18_TO_WAVE29_ORDER")
    need(formal["status"] == "PASS_WAVE29_FORMAL_POST" and formal["formal_written"]
         and [e["slots"] for e in formal["events"]] == [[PAIR[1]], [PAIR[0]]] and formal["repeated_additions"] == []
         and parent["pid"] not in live["observed_open_pids"], "ACTUAL_WAVE29_OFFICIAL_HANDOFF")
    books = Path(gate["actual"]["index"]["path"]).parent
    need(all(sha256((books / name).read_bytes()).hexdigest() == digest
             for name, digest in formal["after_hashes"].items()), "WAVE29_OFFICIAL_BOOKS_DRIFT")
    return {"release": release_ref, "actual_parent_wait": parent_ref, "pair_result": result_ref,
            "formal": formal_ref, "fiscal": fiscal_ref, "gate": gate_ref}


def prepare(write=False):
    base.fresh_owner(OWNER, NATIVE)
    source = pin(reader.metadata.QUEUE)
    frozen = doc(source)
    rows = prefix()
    validate_prefix(frozen, rows)
    frozen_job = frozen["jobs"][7]
    need((frozen_job["id"], frozen_job["offsets"], frozen_job["expected_keys"], frozen_job["sample_count"])
         == (SEGMENT, OFFSETS, KEYS, SAMPLES), "EXACT_ORIGINAL_112_120")
    original = doc(frozen_job["plan"])
    released = doc(pin(PREVIOUS / "PREFLIGHT_FOUR_SCOPES_V2.json"))["candidates"][1]
    need(released["original_plan"] == frozen_job["plan"] and len(original["source_pins"]) == 204
         and not Path(original["execution_invocation"]["target"]).exists(), "ORIGINAL_FROZEN_INPUT_OR_OWNER_DRIFT")
    history = next(x for x in reader.history(frozen)["remaining_jobs"] if x["segment"] == SEGMENT)
    need(not history["bound_historical_members"] and not history["validated_completion_present"],
         "SCOPE_ALREADY_OWNED")
    prereq = pair_evidence(prior.lock_state())
    plan = base.rebind(original, OWNER)
    budget = doc(plan["request"])["caps"]
    need(shutil.disk_usage(OWNER.parent).free >= budget["disk_floor"] + budget["output_bytes"], "ORIGINAL_DISK_FLOOR")
    if write:
        publish(PLAN, plan)
    need(doc(pin(PLAN)) == plan, "PREPARED_FROZEN_PLAN_DRIFT")
    binding = {"launcher": pin(ENTRY), "task": TASK, "owner": str(OWNER), "original_queue": source, "prepared_plan": pin(PLAN),
               "previous": pin(PREVIOUS / "MODERATOR_WAVE11_FINAL_READBACK.json"),
               "prefix": [r for _, r in rows], "prerequisites": prereq}
    if write:
        publish(CONTRACT, binding)
    need(doc(pin(CONTRACT)) == binding, "CONTINUATION_CONTRACT_DRIFT")
    return binding | {"continuation_contract": pin(CONTRACT), "slot_present": SLOT.is_file(),
                      "expected_keys": KEYS, "fixed_state_samples": SAMPLES, "formal_credit": 0}


def authorize(expected_sha):
    need(SLOT.is_file() and SLOT.resolve() == SLOT and pin(SLOT)["sha256"] == expected_sha, "EXACT_COORDINATOR_SLOT_REQUIRED")
    slot = doc(pin(SLOT))
    start = adapt(base.slot_header, __file__=str(ENTRY), OWNER=OWNER, TASK=TASK, QUEUE_ORDER=ORDER)(
        slot, datetime.fromisoformat(prior.now()), pin(PLAN))
    need(slot["continuation_contract"] == pin(CONTRACT), "EXACT_CONTINUATION_CONTRACT_REQUIRED")
    live = prior.lock_state()
    receipts = pair_evidence(live)
    need(receipts == doc(pin(CONTRACT))["prerequisites"] == slot["prerequisites"]
         and datetime.fromisoformat(doc(receipts["release"])["closed_at"]) <= start,
         "EXACT_CROSS_PREDECESSOR_REQUIRED")
    return live


def job(plan):
    return dict(id=SEGMENT, directory=str(OWNER), plan=plan, offsets=OFFSETS, expected_keys=KEYS, sample_count=SAMPLES)


def checked_result(queue, rows):
    result = adapt(base.checked_result, OWNER=OWNER, OFFSETS=OFFSETS, KEYS=KEYS, SAMPLES=SAMPLES,
                   validate_prefix=validate_prefix)(queue, rows)
    return result | dict(isolated_combined_keys=111930 + KEYS, isolated_combined_state_samples=138 + SAMPLES)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("stage", "preflight", "run", "review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    if args.action == "run":
        result = adapt(base.run, HERE=HERE, OWNER=OWNER, TASK=TASK, NATIVE=NATIVE, PLAN=PLAN, SLOT=SLOT, RESULT=RESULT,
            __file__=str(ENTRY), authorize=authorize, prepare=prepare, prefix=prefix, job=job,
            validate_prefix=validate_prefix, checked_result=checked_result,
            selected_supervisor=adapt(base.selected_supervisor, HERE=HERE, OWNER=OWNER, TASK=TASK))(args.slot_sha256)
    elif args.action == "review":
        result = adapt(base.review, HERE=HERE, OWNER=OWNER, PLAN=PLAN, RESULT=RESULT, prefix=prefix,
                       checked_result=checked_result)()
        result.update(remaining_segments=8, remaining_keys=127634, remaining_state_samples=154)
    else:
        result = prepare(args.action == "stage")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
