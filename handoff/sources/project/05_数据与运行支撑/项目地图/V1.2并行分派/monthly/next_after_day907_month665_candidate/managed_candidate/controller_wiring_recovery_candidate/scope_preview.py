"""Bind the actual original plan-only evidence, with production paths still unclaimed."""
import json
from pathlib import Path

from contract import HERE, PAIR, need, pin, read_pin

META = HERE.parents[1]
HANDOFF_SHA = "5447ea7fcfc3288e2fa0c22a625f824145c97d938a32c9058f9f69bec5e58732"
SMALL_VERIFY_SHA = "607cf39127081afb893e40cdef5820bc2690ccbe36b8f7b6d2edb32fec0ab667"


def frozen():
    metadata_ref = pin(META / "HANDOFF.json")
    small_ref = pin(HERE.parent / "VERIFY.json")
    need(metadata_ref["sha256"] == HANDOFF_SHA and small_ref["sha256"] == SMALL_VERIFY_SHA,
         "ORIGINAL_PAIR_METADATA_OR_RESOURCE_CONTRACT_MOVED")
    metadata, small = read_pin(metadata_ref), read_pin(small_ref)
    scope = small["scope"]
    plans = {name: metadata[name]["preflight"] for name in ("day", "month")}
    day, month = (read_pin(plans[name]) for name in ("day", "month"))
    queue = read_pin(metadata["queue_scan"])
    need(small["status"] == "STATIC_NATIVE_PAIR_RESOURCE_CONTRACT_VERIFIED" and scope["pair"] == PAIR
         and (day["scope"], month["scope"]) == tuple(PAIR)
         and queue["daily"]["original_first_ordinal"] == 202
         and day["queue"] == month["queue"] == metadata["queue_scan"]
         and day["status"] == "PASS_ORIGINAL_DAILY_EXACT_READ_ONLY"
         and month["status"] == "PASS_ORIGINAL_MONTH_PLAN_AND_EXACT_ANNUAL_ADMISSION"
         and day["input_permission_passed"] and month["admission"]["body_open_count"] == 0,
         "EXACT_DAY05_MONTH29_NATIVE_METADATA_PREVIEWS_REQUIRED")
    return {"shared_lock": scope["baseline_inode_from_actual_prior_slot"], "prior_pair": metadata["prior_day04_month43_actual"],
            "plans": {"daily": plans["day"], "monthly": plans["month"]},
            "resources": scope["resources"], "pair": PAIR}


if __name__ == "__main__":
    from fiscal_gate import no_shared_access
    no_shared_access()
    print(json.dumps(frozen(), ensure_ascii=False))
