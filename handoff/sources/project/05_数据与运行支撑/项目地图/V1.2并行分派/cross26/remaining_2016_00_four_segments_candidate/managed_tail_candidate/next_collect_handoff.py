"""Prepare the next collector handoff from a real terminal without writing its directory."""
import json
from pathlib import Path
import sys

import managed_tail as M

A, C = M.A, M.C


def handoff(name):
    C.need(name in ("attempt-001", "attempt-002"), "EXACT_REAL_TAIL_OWNER_REQUIRED")
    attempt = M.HERE / name
    evidence = attempt / "SAME_INODE_RELEASE.json"
    if not evidence.is_file():
        return {"status": "PENDING", "reason": "WAIT_FOR_ACTUAL_TAIL_RELEASE", "formal_credit": 0}, 75
    wait_ref, wait, launch = M.checked_parent(attempt)
    slot = C.read(launch["slot"], M.HERE / f"SLOT-{name}.json")
    result_ref = C.pin(attempt / "RESULT.json")
    result = C.read(result_ref)
    released_ref = C.pin(evidence)
    release = C.read(released_ref, evidence)
    lock = {key: release[key] for key in ("path", "device", "inode")}
    request = C.read(result["tail_completions"], attempt / "TAIL_COMPLETIONS.json")
    pre, frozen_ref, frozen, plans = C.archive()
    technical = M.technical_proof(lock)
    C.need(wait["native_exit"] == 0 and result == C.read(wait["stdout"])
           and result["status"] == "FOUR_TAIL_SEGMENTS_ORIGINAL_A_B_PASSED"
           and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
           and release["acquired"] is release["closed"] is result["descriptor_closed"] is True
           and release["parent_wait"] == wait_ref and release["result"] == result_ref
           and release["tail_completions"] == result["tail_completions"]
           and request["queue"] == frozen_ref and tuple(row["segment"] for row in request["segments"]) == C.PLANNED
           and request["scope"] == result["scope"] == slot["scope"] == C.SCOPE
           and technical == slot["predecessor"] and M.lock_identity() == lock,
           "EXACT_ORIGINAL_TAIL_AND_198060_RECEPTION_REQUIRED")
    C.ordered(technical["closed_by"], launch["at"], result["at"], wait["at"], release["acquired_at"], release["closed_at"])
    receipts, _, members, offsets, keys, samples = C.check_segments(
        frozen, plans, pre["retained_physical"]["jobs"] + request["segments"])
    C.need((len(receipts), len(members), offsets, keys, samples) == (16, 64, C.OFFSETS, C.KEYS, C.SAMPLES),
           "COMPLETE_16_ORIGINAL_PAIRED_GROUPS_REQUIRED")
    return {"status": "READ_ONLY_COLLECTOR_HANDOFF_READY", "scope": C.SCOPE,
            "tail_parent_wait": wait_ref, "tail_same_inode_release": released_ref, "technical": technical,
            "source_completion_manifest": result["tail_completions"], "collector_copy_payload": request,
            "collector_destination": str(M.WHOLE / "TAIL_COMPLETIONS.json"),
            "collect_plan_entry": str(M.WHOLE / "custody.py"), "formal_credit": 0, "official_writes": 0}, 0


if __name__ == "__main__":
    C.need(__debug__ and len(sys.argv) == 2, "EXACT_ATTEMPT_NAME_REQUIRED")
    value, code = handoff(sys.argv[1])
    print(json.dumps(value, ensure_ascii=False, indent=2))
    raise SystemExit(code)
