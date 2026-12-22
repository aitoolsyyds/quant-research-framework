"""Test exact local boundaries and inherited rejection using the real, already used prior slot."""
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from contract import HERE, MONTHLY, PAIR, REAL_LOCK, need, read
from controller import DECISION, verify_slot
from fiscal_gate import CONTROL, no_shared_access
from scope_preview import frozen

PRIOR_SLOT = (MONTHLY / "after_day906_month664_original_queue_candidate/managed_wiring/controller_runs"
              / "day04-month43-after-cross048-056/JOINT_SLOT.json")


def refuse(function, reason):
    try:
        function()
    except (ValueError, OSError) as error:
        need(reason in str(error), "PRIVATE_WRONG_REFUSAL_REASON:" + str(error))
        return str(error)
    raise AssertionError("Private negative case did not refuse: " + reason)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_PAIR_REFUSALS_REQUIRED")
    no_shared_access()
    plan = frozen()
    old = read(PRIOR_SLOT)
    results = {"actual_old_joint_slot": refuse(
        lambda: verify_slot(old, {"pair": PAIR, "decision": DECISION}, None, None, None, None),
        "EXACT_SIGNED_PAIR_BINDING"),
        "outside_write": refuse(lambda: (CONTROL / "PRIVATE_WOULD_BE_OUTSIDE.json").open("x"), "NO_SHARED_WRITE_IN_PREVIEW"),
        "lease_open": refuse(lambda: REAL_LOCK.open("rb"), "NO_LOCK_OPEN_IN_PREVIEW"),
        "licensed_body": refuse(lambda: (HERE / "not_present.parquet").open("rb"), "NO_LICENSED_PAYLOAD_BODY_OPEN_IN_PREVIEW")}
    return {"status":"NATIVE_PAIR_PRIVATE_REFUSALS_PASSED", "cases": results, "pair": plan["pair"],
            "simulated_formal_receipts": 0, "issued": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
