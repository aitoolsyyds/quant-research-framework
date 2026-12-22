"""Exercise observed predecessor metadata and Wave29 native custody in disposable paths."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed as M

HARNESS = M.FAMILY.parent / "wave23_candidate/verify_managed_private.py"
HARNESS_SHA = "1558f9763295aa8818d7ba52fac9e08dd0ba7aa6a2805e86518d781dbc1feb85"


def private_harness():
    raw = HARNESS.read_bytes()
    M.need(sha256(raw).hexdigest() == HARNESS_SHA, "ORIGINAL_PRIVATE_TEST_HARNESS_DRIFT")
    ns = {"__name__": "_wave30_original_private_harness"}
    text = raw.decode().replace("WAVE23_", "WAVE30_").replace("technical_both_complete", "day04_month43_formal")
    exec(compile(text, str(HARNESS), "exec"), ns)
    return ns


def reject_day_month_fakes():
    recovery = M.load_source("_wave30_test_actual_predecessor", M.RECOVERY, M.RECOVERY_SHA)
    ns = recovery.load().__globals__
    report = json.loads((M.HERE / "ACTUAL_SELECTED_CHAIN.json").read_text())["unsigned_inputs"]
    helper = ns["original_pair_launch"]
    final = ns["exact"](report["day04_month43_formal"])
    wait = ns["exact"](final["native_wait"])
    start = ns["exact"](wait["launch"])
    params = final, report["wave29"], report["recorded_previous_inode"]
    assert helper(start, wait, *params)
    alternatives = (
        (start | {"pid": start["pid"] + 1}, wait),
        (start | {"argv": [*start["argv"][:-3], "wrong-contract", *start["argv"][-2:]]}, wait),
        (start, wait | {"source": "OTHER_WAIT"}),
        (start, wait | {"native_exit": 9}),
        (start, wait | {"stdout": wait["stderr"]}),
    )
    for forged_launch, forged_wait in alternatives:
        try:
            helper(forged_launch, forged_wait, *params)
        except ValueError as error:
            assert str(error) == "WAVE30_ACTUAL_DAY_MONTH_LAUNCH_WAIT_OR_LOGS_DRIFT"
        else:
            raise AssertionError("WRONG_DAY_MONTH_LAUNCH_OR_WAIT_ACCEPTED")
    return report, len(alternatives)


def staged_native(folder, selected, harness):
    previous = M.original_owner()
    value = M.stage_value(selected, previous)
    M.retained_refs(value["predecessors"])
    stage = folder / "scope-fixture-STAGING.json"
    ref = harness["file"](stage, value)
    M.runtime.cache_clear()
    with patch.object(M, "STAGING", stage), patch.object(M, "native_stage", return_value=value):
        ns = M.runtime()
        try:
            staged, staged_ref = ns["verify_stage"](ref["sha256"])
            draft = ns["order_binding"](staged, staged_ref)
            assert draft["schema"] == M.ORDER_SCHEMA and draft["scope"] == M.SCOPE and draft["queue_order"] == M.CHAIN
            assert draft["formal_files"] == selected["formal_books"] and draft["task_identity"] == M.OWNER
            harness["mark"](lambda: ns["verify_stage"]("0" * 64), "STAGING_SHA_MISMATCH")
            with patch.object(M, "real_terminal", return_value=({}, ref, {})),                  patch.object(M, "observed_release", return_value={"private_only": True}),                  patch.object(M, "BOARD", folder):
                terminal = M.collect(ns, False)
            assert terminal["wave30_scope"] == M.SCOPE and terminal["formal_posted"] is False
            assert not any(key in terminal for key in ("wave29_scope", "wave24_scope"))
            anchor = M.bound(M.bound(M.bound({"path": str(M.donor.F.PRIOR_PIN),
                "bytes": M.donor.F.PRIOR_PIN.stat().st_size, "sha256": M.donor.F.PRIOR_SHA})["approved_source_anchor"])["frozen_anchor"])
            original_guard, counts = M.P.input_guard(anchor, Path(anchor["prior_same_readset_trace"]["path"]))
            observe = True

            def no_bodies(event, args):
                if observe:
                    original_guard(event, args)
                    M.P.guard(event, args)

            sys.addaudithook(no_bodies)
            try:
                _, _, _, plan = ns["frozen_controls"]()
            finally:
                observe = False
            assert plan["calculation_plan"]["prepared"] == value["prepared_manifest"]
            assert plan["independent_ready"] == {period: row["ready"] for period, row in value["expected"].items()}
            wrong = deepcopy(value["calendar"])
            month = M.PERIODS[0]
            wrong[month]["keys_by_bucket"]["00"] += 162
            wrong[month]["keys_by_bucket"]["01"] -= 162
            message = "WAVE30_WRONG_FROZEN_BUCKET_OR_MONTH:202103"
            harness["mark"](lambda: M.verify_month_buckets(plan, wrong), message)
            wrong = {M.PERIODS[0]: value["calendar"][M.PERIODS[1]], M.PERIODS[1]: value["calendar"][M.PERIODS[0]]}
            harness["mark"](lambda: M.verify_month_buckets(plan, wrong), message)
        finally:
            M.runtime.cache_clear()
    return {"frozen_keys": [value["calendar"][period]["keys"] for period in M.PERIODS],
            "buckets": [len(value["calendar"][period]["keys_by_bucket"]) for period in M.PERIODS],
            "fixed_samples": [value["expected"][period]["frozen_sample_count"] for period in M.PERIODS],
            "original_prepared_members": len(value["prepared_manifest"]), "audited_metadata_opens": dict(counts),
            "wrong_bucket_same_total_and_swapped_month_refused": True, "invalid_stage_sha_refused": True,
            "retained_refs_valid_after_official_daily_month_appends": True, "terminal_schema": "wave30_scope",
            "unsigned_order_preview": draft | {"predecessors": "PINNED_IN_ACTUAL_REBOUND_PREVIEW.json"}}


def main():
    selected, rejected = reject_day_month_fakes()
    harness = private_harness()
    with TemporaryDirectory(dir=M.HERE, prefix="private-ab-") as tmp:
        folder = Path(tmp)
        lifecycle = harness["run"](folder)
        stage = staged_native(folder, selected, harness)
    print(json.dumps({"status": "WAVE30_PRIVATE_NATIVE_A_B_AND_REAL_METADATA_VERIFIED",
        "rejected_real_receipt_field_mutations": rejected, "lifecycle": lifecycle, "stage": stage,
        "production_lock_opened": False, "production_started": False, "issued": False, "formal_written": False}, indent=2))


if __name__ == "__main__":
    main()
