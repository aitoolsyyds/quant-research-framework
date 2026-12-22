"""Read the successor fiscal pair's released inputs before its predecessor posts."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from time import time_ns

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave20")))
import preflight20 as proven

PERIODS = ["201908", "201909"]
SCOPE = "fiscal162." + ".".join(PERIODS)


def preview():
    a, frozen = proven.A, proven.R.frozen
    previous = a.read(proven.PRECHECK)
    queue_ref = previous["frozen_scheduler"]["frozen_queue"]
    queue = proven.checked(queue_ref)
    targets = [row["id"] for row in queue["tasks"]]
    position = targets.index(SCOPE)
    assert targets[position - 1] == proven.SCOPE
    record = queue["tasks"][position]
    state = a.scheduler_capture()["tasks"][SCOPE]
    assert state["state"] == "pending" and state["phase"] == "compute"
    assert state["compute_attempts"] == state["check_attempts"] == state["calculated"] == 0
    assert all(state[key] is None for key in ("pid", "claim_token", "receipt", "result_identity"))
    output = Path(record["outputs"][0])
    original_attempt = a.LIVE / "attempts" / SCOPE
    assert output.resolve() == output and original_attempt.resolve() == original_attempt
    assert not output.exists() and not original_attempt.exists()
    native_inputs = [a.pin(Path(row["path"])) for row in record["inputs"]]
    assert all(all(pinned[key] == value for key, value in declared.items())
               for pinned, declared in zip(native_inputs, record["inputs"], strict=True))

    _, policy, factory = frozen.context()
    _, _, _, _, _, current = factory(policy, PERIODS, execution=True)
    keys = current["calculation_plan"]["month_keys"]
    assert not current["effects"] and keys > 0
    proven.PERIODS, proven.SCOPE, proven.KEYS = PERIODS, SCOPE, keys
    frozen_inputs, native = proven.inputs()
    assert sum(row["frozen_sample_count"] for row in frozen_inputs["expected"].values()) == 5832
    assert not output.exists() and not original_attempt.exists()
    predecessor_source = a.pin(proven.PRECHECK)
    return {"status": "SUCCESSOR_NATIVE_SOURCES_READ_ONLY_PRECHECK_PASSED_AWAITING_FORMAL_PREDECESSOR",
            "at": datetime.now(timezone.utc).astimezone().isoformat(),
            "scope": SCOPE, "frozen_queue_predecessor": previous["scope"],
            "previous_preview": predecessor_source, "queue": queue_ref,
            "queue_index_zero_based": position, "original_scheduler_state": state,
            "original_owner_absent": True, "original_output": str(output), "native_input_refs": native_inputs,
            "keys": keys, "fixed_samples": 5832, "calendar": frozen_inputs["calendar"],
            "license_policy": frozen_inputs["policy"], "native_preflight": native,
            "prepared_parts": len(frozen_inputs["prepared_manifest"]),
            "current_predecessor_formally_verified": False, "production_started": False}


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 1
    result = preview()
    target = HERE / f"MODERATOR_SUCCESSOR_READ_ONLY_{time_ns()}.json"
    with target.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert json.loads(target.read_bytes()) == result
    print(result["status"], result["scope"], result["keys"], result["fixed_samples"], result["prepared_parts"])
    print(target)
