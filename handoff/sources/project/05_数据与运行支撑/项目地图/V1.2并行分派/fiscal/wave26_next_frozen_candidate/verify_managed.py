"""Use the original private lifecycle runner and rehearse the new custody gates."""
from copy import deepcopy
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import managed as M
import custody as C


def earlier_harness():
    path = M.BORROW.with_name("verify_managed_private.py")
    digest = "1558f9763295aa8818d7ba52fac9e08dd0ba7aa6a2805e86518d781dbc1feb85"
    M.need(M.P.pin(path)["sha256"] == digest, "ORIGINAL_PRIVATE_TEST_SOURCE_DRIFT")
    spec = spec_from_file_location("_wave26_bound_original_private_test", path)
    module = module_from_spec(spec)
    source = path.read_text().replace("WAVE23_", "WAVE26_").replace(
        '"technical_both_complete"', '"price77_formal_parent_wait_after_same_inode_release"')
    exec(compile(source, str(path), "exec"), vars(module))
    return module


def doc(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False))
    return M.P.pin(path)


def rejected(call, why):
    try:
        call()
    except (ValueError, AssertionError) as error:
        assert why in str(error), str(error)
    else:
        raise AssertionError("private guard accepted " + why)


def price_contract(older_receipt):
    real_fiscal = {"final": {"private": "original-current-126"}, "post_wait": {"private": "post"},
                   "release": {"private": "same inode"}}
    proof = {"prior": {"fiscal126": {"final": real_fiscal["final"], "post_wait": real_fiscal["post_wait"],
              "same_inode_release": real_fiscal["release"]}},
       "keys": 33170, "natives": 310, "finite": 319, "nonfinite": 301,
       "rows": [{"bucket": num} for num in C.NUMBERS],
       "batches": [{"batch": f"batch-{i:02}", "terminal": {"accepted": [{"bucket": n} for n in group]}}
                   for i, group in enumerate(C.GROUPS, 1)]}
    event = {"event": C.PRICE_EVENT, "task_id": C.PRICE_TASK, "period": "20201231", "evidence": proof,
        "fixed_endpoint_only": True, "fullhistory": False, "all77_independent_arithmetic": False, "effects": False,
        "buckets": C.NUMBERS, "accepted_keys": 277130, "added_keys": 33170, "independent_numeric_cases": 319,
        "independent_nonfinite_cases": 301}
    final = {"status": C.PRICE_STATUS, "scope": C.PRICE_SCHEMA, "formal_written": True, "fullhistory": False,
        "effects": False, "all77_independent_arithmetic": False, "accepted_buckets": 64, "accepted_keys": 277130,
        "added_keys": 33170, "numeric_samples": 319, "nonfinite_samples": 301, "formal_event": event}
    axis = {"accepted_buckets": list(range(64)), "accepted_keys": 277130, "accepted_natives": 2590,
        "planned_keys": 277130, "planned_natives": 2590, "independent_numeric_cases": 4000,
        "independent_nonfinite_cases": 1180, "all_dates_complete": False, "all77_independent_arithmetic": False}
    assert C.exact_price_scope(final, proof, axis, event, real_fiscal) == (64, 277130, 2590, 5180)
    wrong = "WAVE26_WRONG_PRICE77_64_QUADRUPLE_BUCKETS_OR_SAME_WAVE25_LINEAGE"
    rejected(lambda: C.exact_price_scope(final, proof, axis, event, real_fiscal | {"final": older_receipt}), wrong)
    rejected(lambda: C.exact_price_scope(final, proof, axis | {"accepted_buckets": list(range(1, 65))}, event, real_fiscal), wrong)
    rejected(lambda: C.exact_price_scope(final, proof, axis | {"accepted_keys": 243960}, event, real_fiscal), wrong)
    rejected(lambda: C.exact_price_scope(final, proof, axis | {"independent_nonfinite_cases": 1179}, event, real_fiscal), wrong)
    wrong_plan = deepcopy(proof)
    wrong_plan["batches"][0]["terminal"]["accepted"].reverse()
    bad_event = event | {"evidence": wrong_plan}
    rejected(lambda: C.exact_price_scope(final | {"formal_event": bad_event}, wrong_plan, axis, bad_event, real_fiscal),
             "WAVE26_WRONG_PRICE77_ORIGINAL_FIVE_BATCH_SEQUENCE")
    return {"four_tuple": [64, 277130, 2590, 5180], "old_fiscal_identity_rejected": True,
            "cross_bucket_in_full_axis_rejected": True, "wrong_original_lane_sequence_rejected": True,
            "old_55_and_wrong_fixed_case_total_rejected": True}


def freeze_original(fixture, state, ref):
    ready_paths = fixture / "native-signed-staging-fixture"
    ready_paths.mkdir()
    stage = ready_paths / "STAGING.json"
    empty_books = {"fixture_marker": True}
    original = M.runtime()
    ns_data = SimpleNamespace(GUARD=original["GUARD"], JOURNAL=ready_paths, ENGINE=original["ENGINE"])
    # In-memory injection keeps the history/shadow fixture away from CLI admission.
    with patch.object(M, "live_preflight", return_value=(state, ref)), \
         patch.object(C, "ready", return_value={"same_inode": {"private": True}, "private_proof": True}), \
         patch.object(M, "baseline_view", return_value=(empty_books, {}, {})), \
         patch.object(M, "code_pins", return_value={}), \
         patch.object(M, "STAGING", stage):
        M.runtime.cache_clear()
        ns = M.runtime()
        try:
            frozen = M.native_stage(ns_data)
            assert len(frozen["prepared_manifest"]) == 709 and frozen["expected_samples"] == 5832
            assert sum(month["frozen_sample_count"] for month in frozen["expected"].values()) == 5832
            doc(stage, frozen)
            anchor = M.bound(M.P.read(M.F.older.W24 / "FROZEN_PREFLIGHT.json")["frozen_anchor"])
            original_guard, opened = M.P.input_guard(anchor, Path(anchor["prior_same_readset_trace"]["path"]))
            observe = True
            def numeric_guard(event, args):
                if observe:
                    M.P.guard(event, args)
                    original_guard(event, args)
            sys.addaudithook(numeric_guard)
            try:
                _, _, _, plan = ns["frozen_controls"]()
            finally:
                observe = False
            wrong = deepcopy(frozen["calendar"])
            month = M.PERIODS[0]
            wrong[month]["keys_by_bucket"]["00"] += 162
            wrong[month]["keys_by_bucket"]["01"] -= 162
            rejected(lambda: M.verify_month_buckets(plan, wrong), "WAVE26_WRONG_FROZEN_BUCKET_OR_MONTH:202006")
            wrong = deepcopy(frozen["calendar"])
            wrong[M.PERIODS[1]], wrong[M.PERIODS[0]] = wrong[M.PERIODS[0]], wrong[M.PERIODS[1]]
            rejected(lambda: M.verify_month_buckets(plan, wrong), "WAVE26_WRONG_FROZEN_BUCKET_OR_MONTH:202006")
        finally:
            M.runtime.cache_clear()
    return {"native_original_plan_months": list(plan["calculation_plan"]["months"]), "keys": M.KEYS,
            "B_samples": M.SAMPLES, "buckets_per_month": [64, 64], "prepared_members": 709,
            "cross_bucket_same_total_rejected": True, "swapped_months_rejected": True,
            "audited_original_metadata_open_counts": dict(opened)}


def main():
    live, ref = M.live_preflight()
    try:
        C.ready(live)
    except C.Waiting as error:
        current = str(error)
    else:
        current = "EXACT_REAL_SCOPE_AND_CUSTODY_PRESENT"
    before = M.P.pin(M.F.older.W24 / "adoption_candidate/FINAL_READBACK.json")
    rejected(lambda: C.wave25_final({"status": "WAVE25_REAL_FORMAL126_AB_AND_SAME_INODE_OBSERVED", "final": before},
                                    live["active_production_openers"]["same_inode"]),
             "WAVE26_EXACT_RECEIPT_PATH_REQUIRED")
    contract = price_contract(before)
    old = earlier_harness()
    with TemporaryDirectory(dir=M.HERE, prefix="managed-private-") as tmp:
        folder = Path(tmp)
        lifecycle = old.run(folder)
        plan = freeze_original(folder, live, ref)
    result = {"status": "WAVE26_EXACT_ORIGINAL_A_B_PRIVATE_VERIFICATION_PASSED",
              "original_live_gate": current, "old_fiscal_actual_final_rejected_even_with_success_label": True,
              "price77_private_contract": contract, "private_original_A_B_lifecycle": lifecycle,
              "private_original_scope_plan": plan, "production_lock_opened": False,
              "production_started": False, "issued": False, "formal_written": False}
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
