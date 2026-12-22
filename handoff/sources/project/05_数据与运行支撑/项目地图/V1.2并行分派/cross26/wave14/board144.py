"""Adapt the original managed Cross26 entry to the next exact Wave14 slot."""

import argparse
import json
import os
from pathlib import Path
import subprocess

import handoff144 as handoff
import prepare144 as frozen


base, prior, previous = frozen.base, frozen.prior, frozen.board128
doc, need, pin, publish = frozen.doc, frozen.need, frozen.pin, frozen.publish
HERE, OWNER, NATIVE, PLAN, TASK = frozen.HERE, frozen.OWNER, frozen.NATIVE, frozen.PLAN, frozen.TASK
ENTRY = Path(__file__).resolve()
CONTRACT, SLOT, RESULT = (HERE / name for name in ("CONTINUATION.json", "COORDINATOR_SLOT.json", "NATIVE_RESULT.json"))
ORDER = handoff.ORDER
KEYS, SAMPLES = 16640, 16
PREFIX_KEYS, PREFIX_SAMPLES = 144586, 174


def prefix():
    seal = doc(pin(frozen.RECEIPT))["checks"]
    result = doc(seal["predecessor"]["native_result"])
    return previous.prefix() + [(doc(result["queue"])["jobs"][-1], result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix() and len(rows) == 9, "EXACT_NINE_RETAINED_SEGMENTS_REQUIRED")
    proofs = previous.validate_prefix(queue, rows[:-1])
    job, completion = rows[-1]
    group = doc(completion)["validated_group"]
    proof = base.ORIGINAL.validated_job(queue, job, group)
    moderator = doc(pin(previous.HERE / "MODERATOR_ACTUAL_TERMINAL_READBACK.json"))
    need(job["id"] == previous.SEGMENT and job["offsets"] == previous.OFFSETS
         and proof["pairs"] == moderator["physical"] and proof["keys"] == moderator["keys"] == 16380
         and doc(proof["partial_check"])["independent_samples"] == moderator["fixed_state_samples"] == 16,
         "NINTH_ACTUAL_NATIVE_RESULT_DRIFT")
    proofs.append((group, proof))
    need([offset for _, proof in proofs for offset in proof["offsets"]] == list(range(0, 144, 8))
         and sum(proof["keys"] for _, proof in proofs) == PREFIX_KEYS
         and sum(row["sample_count"] for row, _ in rows) == PREFIX_SAMPLES, "RETAINED_PREFIX_TOTAL_DRIFT")
    return proofs


def prepare(write=False):
    prereq, _ = handoff.prerequisites()
    staged, stable, _ = frozen.preflight()
    stable["staged_plan"] = pin(PLAN)
    need(doc(stable["staged_plan"]) == staged and doc(pin(frozen.RECEIPT))["checks"] == stable,
         "SEALED_WAVE14_NATIVE_PREFLIGHT_DRIFT")
    if prior.lock_state()["observed_open_pids"]:
        raise prior.NotReady("WAITING_FOR_SHARED_PRODUCTION_DESCRIPTOR_CLOSE")
    contract = {"task": TASK, "owner": str(OWNER), "launcher": pin(ENTRY), "prepared_plan": pin(PLAN),
                "frozen_preparation": pin(frozen.RECEIPT), "original_queue": stable["original_queue"],
                "prefix": [receipt for _, receipt in prefix()], "queue_order": ORDER, "prerequisites": prereq}
    if write and not CONTRACT.exists():
        publish(CONTRACT, contract)
    if CONTRACT.is_file():
        need(doc(pin(CONTRACT)) == contract, "WAVE14_CONTINUATION_CONTRACT_DRIFT")
    return {**contract, "continuation_contract": pin(CONTRACT) if CONTRACT.is_file() else None,
            "slot_present": SLOT.is_file(), "expected_keys": KEYS, "fixed_state_samples": SAMPLES,
            "production_started": False, "formal_credit": 0}


def slot_template():
    prepared = prepare(write=True)
    return {"issuer_chat": prior.COORDINATOR, "decision": "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE", "task": TASK,
            "output_owner": str(OWNER), "prepared_plan": prepared["prepared_plan"], "launcher": prepared["launcher"],
            "continuation_contract": prepared["continuation_contract"], "prerequisites": prepared["prerequisites"],
            "queue_order": ORDER}


def authorize(expected_sha):
    need(expected_sha and SLOT.is_file() and SLOT.resolve() == SLOT and pin(SLOT)["sha256"] == expected_sha,
         "EXACT_WAVE14_COORDINATOR_SLOT_REQUIRED")
    need(os.environ.get("CODEX_THREAD_ID") == prior.COORDINATOR, "WAVE14_COORDINATOR_CHAT_REQUIRED")
    slot = doc(pin(SLOT))
    start = previous.adapt(base.slot_header, __file__=str(ENTRY), OWNER=OWNER, TASK=TASK, QUEUE_ORDER=ORDER)(
        slot, previous.clock(prior.now()), pin(PLAN))
    prereq, live = handoff.prerequisites(allow_self=True)
    need(slot["continuation_contract"] == pin(CONTRACT) and prereq == doc(pin(CONTRACT))["prerequisites"]
         == slot["prerequisites"] and previous.clock(prereq["coordinator_start_after"]) <= start,
         "EXACT_FISCAL116_AND_TECH_WAVE19_PREREQUISITES_REQUIRED")
    return live


def job(plan):
    return {"id": frozen.SEGMENT, "directory": str(OWNER), "plan": plan, "offsets": frozen.OFFSETS,
            "expected_keys": KEYS, "sample_count": SAMPLES}


def checked_result(queue, rows):
    observed = previous.adapt(base.checked_result, OWNER=OWNER, OFFSETS=frozen.OFFSETS, KEYS=KEYS, SAMPLES=SAMPLES,
                              validate_prefix=validate_prefix)(queue, rows)
    return observed | {"isolated_combined_keys": PREFIX_KEYS + KEYS,
                       "isolated_combined_state_samples": PREFIX_SAMPLES + SAMPLES}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "stage", "slot-template", "run", "review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = previous.adapt(base.run, HERE=HERE, OWNER=OWNER, TASK=TASK, NATIVE=NATIVE, PLAN=PLAN,
                SLOT=SLOT, RESULT=RESULT, __file__=str(ENTRY), authorize=authorize, prepare=prepare, prefix=prefix,
                job=job, validate_prefix=validate_prefix, checked_result=checked_result,
                selected_supervisor=previous.adapt(base.selected_supervisor, HERE=HERE, OWNER=OWNER, TASK=TASK))(
                    args.slot_sha256)
        elif args.action == "review":
            result = previous.adapt(base.review, HERE=HERE, OWNER=OWNER, PLAN=PLAN, RESULT=RESULT, prefix=prefix,
                                    checked_result=checked_result)()
            result.update(remaining_segments=6, remaining_keys=94614, remaining_state_samples=122)
        elif args.action == "slot-template":
            result = slot_template()
        else:
            result = prepare(write=args.action == "stage")
    except prior.NotReady as error:
        print(json.dumps({"status": "PENDING_NO_COMPUTE", "reason": str(error)}, ensure_ascii=False))
        return 1 if (HERE / "ATTEMPT_FAILURE.json").is_file() else 75
    except (AssertionError, OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_OR_FAILED", "reason": str(error)}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
