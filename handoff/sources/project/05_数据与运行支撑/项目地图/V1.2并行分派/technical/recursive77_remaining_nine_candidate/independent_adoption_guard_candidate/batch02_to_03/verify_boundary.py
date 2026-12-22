"""Test deterministic successor custody and fail closed on old prior and cross-lane scope."""
from copy import deepcopy
import json

from handoff import DATE, NEXT, NINE, PRIOR, compare_stage, expected_next_stage, frozen, guard_project, native, need, read, verify_pair_scope


def refusal(make, error):
    try:
        make()
    except ValueError as e:
        need(str(e) == error, "WRONG_SUCCESSOR_BOUNDARY_REJECTION")
        return str(e)
    raise ValueError("UNSAFE_STAGE_VARIANT_ADMITTED")


def main():
    guard_project()
    _, freeze, _, _ = frozen()
    old_ref, old_stage = read(NINE / "staged" / PRIOR / "STAGING.json")
    verify_pair_scope(old_stage, PRIOR, freeze)
    original_previous = old_stage["input"]["predecessor_old_pair"]
    # A contract fixture only, using a distinctive local sentinel for the not-yet-produced successor release.
    future = {"path": "/fixture/batch-02-release", "bytes": 1, "sha256": "f" * 64}
    constructed = expected_next_stage(old_stage, {"original_terminal": {"fixture_only": True},
                                                  "same_inode_release": future},
                                      {"closed_at": "2026-12-08T20:12:00+00:00"}, freeze)
    verify_pair_scope(constructed, NEXT, freeze)
    need(constructed["input"]["predecessor_old_pair"]["same_inode_release"] == future,
         "FIXTURE_OLD_RELEASE_WAS_NOT_REPLACED")
    stale, wrong, whole = deepcopy(constructed), deepcopy(constructed), deepcopy(constructed)
    stale["input"]["predecessor_old_pair"]["same_inode_release"] = original_previous["same_inode_release"]
    wrong["input"]["scope"]["selection"] = [56, 13]
    whole["input"]["scope"]["full_history"] = True
    order_ref, order = read(NINE / "staged" / PRIOR / "CONTROLLER_ORDER.json")
    runner = native.managed.runtime(PRIOR)
    _, lease = read(runner.BOARD / "LEASE.json")
    runtime_check = runner.check_order
    runtime_check(order, old_stage, old_ref, lease["at"])
    bad_order = order | {"previous_real_release": original_previous["fiscal126"]["same_inode_release"]}
    return {
        "status": "PRIVATE_STAGE_HANDOFF_BOUNDARIES_AND_EXISTING_NATIVE_ORDER_REPLAY_PASSED", "endpoint": DATE,
        "actual_current_stage": old_ref, "actual_current_order": order_ref, "authorizations_issued": 0,
        "future_receipt_fixture_only": True, "input_bodies_opened": 0, "production_lock_opened": False,
        "stale_prior_release_rejected": refusal(lambda: compare_stage(stale, constructed),
                                                "PRICE77_NEXT_HANDOFF_STAGE_OR_PREDECESSOR_DRIFT"),
        "swapped_lanes_rejected": refusal(lambda: verify_pair_scope(wrong, NEXT, freeze),
                                          "PRICE77_NEXT_HANDOFF_EXACT_FIXED_ENDPOINT_STAGE_REQUIRED"),
        "whole_history_relabel_rejected": refusal(lambda: verify_pair_scope(whole, NEXT, freeze),
                                                   "PRICE77_NEXT_HANDOFF_EXACT_FIXED_ENDPOINT_STAGE_REQUIRED"),
        "old_formal_release_substituted_into_actual_native_order_rejected": refusal(
            lambda: runtime_check(bad_order, old_stage, old_ref, lease["at"]), "PRICE77_FRESH_ORDER_SCOPE_OR_OWNER_DRIFT"),
    }


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
