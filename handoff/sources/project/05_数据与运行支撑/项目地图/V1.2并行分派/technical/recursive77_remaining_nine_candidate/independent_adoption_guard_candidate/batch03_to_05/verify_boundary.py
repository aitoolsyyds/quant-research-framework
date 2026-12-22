"""Exercise successor drift against a real stage and the known singleton geometry."""
from copy import deepcopy
import json

from phase_chain import DATE, NINE, WAVE, admitted, compare_stage, frozen, guard_project, native, need, preview, read, seed, verify_pair_scope


def rejected(action, detail):
    try:
        action()
    except ValueError as error:
        need(str(error) == detail, "PRICE77_CHAIN_UNEXPECTED_BOUNDARY_REFUSAL")
        return str(error)
    raise ValueError("PRICE77_CHAIN_STAGE_BOUNDARY_ADMITTED_DRIFT")


def main():
    guard_project()
    fref, freeze, _, _ = frozen()
    out = preview()
    _, earlier, _ = seed()
    actual = admitted(WAVE[0], earlier["expected_stage"], freeze)
    current = read(native.managed.runtime(WAVE[0]).STAGE)[1]
    variant = deepcopy(current)
    variant["input"]["predecessor_old_pair"]["same_inode_release"] = current["input"]["predecessor_old_pair"]["fiscal126"]["same_inode_release"]
    other = deepcopy(current)
    other["input"]["scope"]["selection"] = [56, 13]
    wrong_scope = deepcopy(current)
    wrong_scope["input"]["scope"]["full_history"] = True
    singleton_bucket, = (r for r in freeze["buckets"] if r["bucket"] == 37)
    mock = current | {
        "scope": "PRICE77_FIXED_ENDPOINT_REMAINING_NINE_batch-05",
        "plan_path": str(NINE / "attempts/batch-05/buckets"),
        "input": current["input"] | {"scope": current["input"]["scope"] | {"selection": [37]}, "buckets": [singleton_bucket]},
    }
    verify_pair_scope(mock, "batch-05", freeze)
    protocol = native.managed.runtime("batch-05").unsigned(mock, {"path": "/isolated-fixture-stage", "sha256": "0"*64, "bytes": 0})
    need(protocol["buckets"] == [37] and protocol["ordered_after"][-1] == "batch-05"
         and protocol["raw_vendor_reads_allowed"] is False, "PRICE77_CHAIN_LAST_SINGLETON_NATIVE_PROTOCOL_DRIFT")
    return {"status": "ACTUAL_CURRENT_PRICE77_ADMISSION_AND_PRIVATE_SUCCESSOR_BOUNDARIES",
            "endpoint": DATE, "frozen": fref, "actual_batch03": actual, "plans": out["plans"],
            "old_release_substitution_refused": rejected(lambda: compare_stage(variant, current),
                                                        "PRICE77_CHAIN_NEXT_ACTUAL_STAGE_CHANGED_SCOPE_OR_CLOSED_PREDECESSOR"),
            "swapped_lanes_refused": rejected(lambda: verify_pair_scope(other, "batch-03", freeze),
                                             "PRICE77_NEXT_HANDOFF_EXACT_FIXED_ENDPOINT_STAGE_REQUIRED"),
            "whole_history_refused": rejected(lambda: verify_pair_scope(wrong_scope, "batch-03", freeze),
                                              "PRICE77_NEXT_HANDOFF_EXACT_FIXED_ENDPOINT_STAGE_REQUIRED"),
            "singleton_in_memory_fixture": {"buckets": protocol["buckets"],
                                           "original_order_tail": protocol["ordered_after"][-1], "actual_order_created": False},
            "production_lock_opened": False, "producer_body_reads": 0, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
