"""Read live handles and checked original outputs for the first managed tail attempt."""

import json
from pathlib import Path

import managed_tail as original


C = original.C
ATTEMPT = original.HERE / "attempt-001"


def progress():
    _, queue_ref, queue, _ = C.archive()
    reader = C.original()
    launch = C.pin(ATTEMPT / "LAUNCH.json")
    parent = C.read(launch, ATTEMPT / "LAUNCH.json")
    actual_slots = {job["id"]: job for job in queue["jobs"] if job["id"] in C.PLANNED}
    rows = []
    for segment in C.PLANNED:
        output = original.owns(ATTEMPT.name, segment)
        completed = output / "COMPLETED.json"
        native = ATTEMPT / "native" / (C.SCOPE + ".segment." + segment)
        if completed.is_file():
            completion = C.pin(completed)
            checked = original.actual_job(reader, queue, actual_slots[segment], completion, output)
            comparison = C.pin(output / "validation_output/PARTIAL_CHECK.json")
            facts = C.read(comparison)
            a, b = (C.pin(native / name) for name in ("compute.exit.json", "check.exit.json"))
            C.need(C.read(a)["native_exit"] == C.read(b)["native_exit"] == 0
                   and facts["full_keys"] == checked["expected_keys"]
                   and facts["independent_samples"] == checked["sample_count"],
                   "CROSS26_LIVE_TAIL_ACTUAL_AB_OR_SAMPLE_COUNT_CHANGED")
            rows.append({"segment": segment, "status": "ORIGINAL_AB_PASSED", "completion": completion,
                         "stage_a_wait": a, "stage_b_wait": b, "independent": comparison,
                         "keys": facts["full_keys"], "fixed_state_samples": facts["independent_samples"]})
            continue
        for label in ("check", "compute"):
            file = native / f"{label}.launch.json"
            if file.is_file():
                ref = C.pin(file)
                identity = C.read(ref)
                have_wait = (native / f"{label}.exit.json").is_file()
                rows.append({"segment": segment, "status": "WAIT_FOR_ORIGINAL_PAIRED_TERMINAL",
                             "phase": label, "launch": ref, "pid": identity["pid"],
                             "matching_live_handle": original.A.process_identity(identity["pid"]) ==
                             tuple(identity["identity"]), "native_wait_present": have_wait})
                break
        else:
            rows.append({"segment": segment, "status": "NOT_YET_DISPATCHED"})

    terminal = None
    if (ATTEMPT / "WAIT.json").is_file():
        ref, wait, actual_launch = original.checked_parent(ATTEMPT)
        C.need(actual_launch == parent, "CROSS26_TAIL_PARENT_LAUNCH_CHANGED_DURING_READ")
        terminal = {"receipt": ref, "native_exit": wait["native_exit"]}
    through = [row for row in rows if row["status"] == "ORIGINAL_AB_PASSED"]
    C.need([row["segment"] for row in through] == list(C.PLANNED)[:len(through)],
           "CROSS26_TAIL_ACCEPTED_PREFIX_NOT_CONTIGUOUS")
    return {"status": "ORIGINAL_CROSS26_TAIL_PROGRESS_READBACK", "at": original.A.L.now(),
            "scope": C.SCOPE, "queue": queue_ref, "controller_launch": launch,
            "matching_live_parent_handle": original.A.process_identity(parent["pid"]) == tuple(parent["identity"]),
            "controller_wait": terminal, "segments": rows, "segments_passed": len(through),
            "verified_keys": sum(row["keys"] for row in through),
            "verified_fixed_state_samples": sum(row["fixed_state_samples"] for row in through),
            "finite_arithmetic_samples": 0, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(progress(), ensure_ascii=False, indent=2))
