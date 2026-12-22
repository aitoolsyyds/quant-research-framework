"""Verify Wave25 native bindings in memory against a private stage and actual current books."""
import json
from pathlib import Path
import sys
import tempfile

import managed as M


def main():
    require = M.P.require
    current, _ = M.live_preflight()
    p = current["wave24_actual"]
    fixture = {"current_bookkeeping": {"books": current["formal_books"], "fiscal_official": current["official"]},
               "queue": current["queue"], "wave24_fiscal_receipt": p["formal"], "wave24_native": p["native"],
               "wave24_release": p["same_inode_release"], "same_inode": current["shared_inode_observation"]["same_inode"],
               "cross_release_at": p["formal_event"]["at"], "explicit_private_predecessor_fixture": True}
    try:
        M.latest_same_inode(current)
    except M.readiness.Waiting as e:
        original_pending = str(e)
    else:
        original_pending = "PREDECESSOR_AVAILABLE_AFTER_READ_ONLY_CHECK"
    read_only = M.runtime()
    genuine, _, _ = M.baseline_view(fixture, read_only["GUARD"], M.F.older.JOURNAL)
    old_books = M.bound(p["final"])["formal_books"]
    require(genuine["fiscal_transaction_files"] == current["formal_books"], "MUST_CAPTURE_ACTUAL_CURRENT_BOOKS")
    try:
        M.baseline_view(fixture | {"current_bookkeeping": fixture["current_bookkeeping"] | {"books": old_books}},
                        read_only["GUARD"], M.F.older.JOURNAL)
    except (ValueError, AssertionError) as issue:
        legacy_refusal = str(issue)
    else:
        require(old_books == current["formal_books"], "OLDER_W24_BOOKS_MUST_FAIL_WHEN_CURRENT_BOOKS_MOVED")
        legacy_refusal = "NO_INTERVENING_SHARED_CHANGES_AT_TEST_TIME"
    old = M.P.exact(M.F.W24 / "FROZEN_PREFLIGHT.json", M.P.pin(M.F.W24 / "FROZEN_PREFLIGHT.json"))
    stamp, license_floor = old["frozen_anchor"], old["caps"]
    require(stamp["sha256"] == M.F.older.ANCHOR_SHA and license_floor["threads"] == 2,
            "W24_EXACT_ANCHOR_OR_RUNTIME_CAP_DRIFT")
    original_custody, stage_path, stage_home = M.latest_same_inode, M.STAGING, M.HOME
    try:
        with tempfile.TemporaryDirectory(prefix="private-wave25-", dir=M.HERE) as t:
            private_stage = Path(t) / "STAGING.json"
            M.latest_same_inode = lambda state: fixture
            M.STAGING = private_stage
            M.HOME = private_stage.parent
            M.runtime.cache_clear()
            actual = M.runtime()
            descriptor = actual["stage_value"]()
            require(descriptor["predecessors"]["explicit_private_predecessor_fixture"] is True
                 and descriptor["baseline"]["fiscal_transaction_files"] == current["formal_books"]
                 and descriptor["scope"] == "fiscal162.202004.202005"
                 and (descriptor["expected_keys"], descriptor["expected_samples"]) == (778896, 5832)
                 and [m["frozen_sample_count"] for m in descriptor["expected"].values()] == [2916, 2916]
                 and len(descriptor["prepared_manifest"]) == 709 and descriptor["caps"] == license_floor,
                 "CONTROLLED_ORIGINAL_STAGE_SHAPE_OR_NUMERIC_SCOPE_DRIFT")
            written = actual["save"](private_stage, descriptor)
            admitted = actual["order_binding"](descriptor, written)
            require(admitted["schema"] == "WAVE25_FISCAL_CONTROLLER_ORDER_V1"
                 and admitted["scope"] == descriptor["scope"] and admitted["formal_files"] == current["formal_books"]
                 and admitted["task_identity"] == current["queue"]["scheduler_row"]["identity"],
                 "ORIGINAL_ORDER_BINDING_BAD_SCOPE_OR_LIVE_BASELINE")
            # Original frozen_controls creates only the already-approved metadata plan.
            audit, opened = M.P.input_guard(M.bound(stamp), Path(M.bound(stamp)["prior_same_readset_trace"]["path"]))
            use_audit = True
            def guard(event, args):
                if use_audit:
                    M.P.guard(event, args)
                    audit(event, args)
            sys.addaudithook(guard)
            try:
                _, _, _, plan = actual["frozen_controls"]()
            finally:
                use_audit = False
            require(sum(d["total_keys"] for d in plan["calculation_plan"]["months"].values()) == 778896,
                    "ORIGINAL_CONTROLLER_FROZEN_PLAN_TOTAL")
    finally:
        M.latest_same_inode, M.STAGING, M.HOME = original_custody, stage_path, stage_home
        M.runtime.cache_clear()
    output = {"status": "PRIVATE_WAVE25_MANAGED_A_B_CONTRACT_REPLAYED", "scope": M.SCOPE,
              "actual_predecessor_observation": original_pending, "live_books": genuine["fiscal_transaction_files"],
              "older_wave24_snapshot_rejected": legacy_refusal, "original_A_B_months": list(plan["calculation_plan"]["months"]),
              "actual_original_2020_independent_b_pins": plan["independent_ready"],
              "audited_project_metadata_open_counts": dict(opened), "scope_keys": 778896, "fixed_samples": 5832,
              "private_stage_sha256": written["sha256"], "official_written": False, "production_lock_opened": False,
              "production_started": False, "issued": False}
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
