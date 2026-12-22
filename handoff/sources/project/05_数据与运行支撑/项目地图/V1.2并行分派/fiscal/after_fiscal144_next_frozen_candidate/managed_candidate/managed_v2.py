"""Run the proven Wave34 fiscal supervisor for D111 revised task 56."""
from collections import Counter
from datetime import datetime
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import FunctionType, SimpleNamespace

CODE = Path(__file__).resolve()
HERE = CODE.parent
FAMILY = HERE.parent
FISCAL = FAMILY.parent
W31 = FISCAL / "wave31_next_frozen_readonly_candidate/managed_retry003"
W32 = FISCAL / "wave32_202107_202108_readonly_candidate/managed_candidate"
W33 = FISCAL / "after_fiscal140_next_frozen_candidate/managed_candidate"
W34 = FISCAL / "after_fiscal142_next_frozen_candidate/managed_candidate"
DONOR = W34 / "managed.py"
DONOR_SHA = "c4a7927735769b49ac3db6b0e88a30e820df2086264cddc8f3e321deb8241990"
DONOR_STAGE = W34 / "attempt-001/STAGING.json"
DONOR_STAGE_SHA = "de83f83c55005ab7e59d9afd636843ad2e80908ca911662117212c35baa21336"
FROZEN = FAMILY / "ACTUAL_PREFLIGHT_002.json"
FROZEN_SHA = "d9ef1ad2d6bb35fbf15e0069292f2420392008337e5d7b88b0fe8edbb1883cce"
PRECHECK = FAMILY / "preflight.py"
PRECHECK_SHA = "306e922c136fe5e63aac2d27cf171100dd88262fede6c6faf86f49a52f2dd6a7"
CHAIN_ENTRY = HERE / "chain_v2.py"
CHAIN_SHA = "3f26ff61a67f567661ff2152fb00c418da0af4ff2bd2db2654139fe05fd5ebf1"
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS = "fiscal162.202201.202202", ["202201", "202202"]
EXPECTED, KEYS, SAMPLES = {"202201": 526176, "202202": 530550}, 1056726, 5832
PREVIOUS, BASELINE = "fiscal162.202111.202112", (144, 56659500)
DAY, MONTH = "other39-daily6.10.2024", "month61.43.2019"
CHAIN = [PREVIOUS, "cross26.00.2017.segment.128_136", DAY, MONTH, SCOPE]
OWNER = "a9515c60ae96a75e8b9004c49e5c87ccedc7b5d05de8d0bb5ace1f0f19c3dbca"
ORDER_SCHEMA = "WAVE35_FISCAL_CONTROLLER_ORDER_V1"


def pinned_module(name, path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE35_ORIGINAL_CODE_SHA_CHANGED:" + path.name)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


D = pinned_module("_wave35_verified_wave34_supervisor", DONOR, DONOR_SHA)
P, W = D.P, D.W
for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(D, name)


def reuse(fn):
    result = FunctionType(fn.__code__, globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


for name in W.donor.prior_runtime.W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(D, name))
verify_month_buckets = reuse(D.verify_month_buckets)
original_runtime = reuse(D.original_runtime)
base_runtime = cache(reuse(D.base_runtime.__wrapped__))
runtime = cache(reuse(D.runtime.__wrapped__))
exact_rewrite = reuse(D.exact_rewrite)
original_owner = D.original_owner


def sealed(path, digest):
    ref = P.pin(path)
    need(path.resolve() == path and ref["sha256"] == digest, "WAVE35_SEALED_EVIDENCE_DRIFT:" + path.name)
    return ref


def source_contract():
    ref = sealed(FROZEN, FROZEN_SHA)
    frozen = bound(ref)
    need(frozen["scope"] == SCOPE and frozen["queue"]["ordinal"] == 56
         and frozen["queue"]["task_identity"]["new"] == OWNER
         and (frozen["keys"], frozen["prespecified_B_samples"]) == (KEYS, SAMPLES)
         and frozen["native_preflight_exit"] == frozen["numeric_body_opens"] == 0
         and frozen["status"] == "PASS_FROZEN_D111_TASK56_METADATA_WAIT_FOR_ACTUAL_PREDECESSORS"
         and all(frozen[key] is False for key in ("formal_written", "production_started", "prod_lock_opened")),
         "WAVE35_FROZEN_56_CONTRACT_REQUIRED")
    return frozen, ref


def code_pins(previous):
    del previous
    donor = bound(sealed(DONOR_STAGE, DONOR_STAGE_SHA))
    refs = [P.pin(CODE), sealed(DONOR, DONOR_SHA), sealed(DONOR_STAGE, DONOR_STAGE_SHA),
            sealed(FROZEN, FROZEN_SHA), sealed(PRECHECK, PRECHECK_SHA), sealed(CHAIN_ENTRY, CHAIN_SHA)]
    return donor["code"] | {ref["path"]: ref for ref in refs}


def readonly(path, expected_sha):
    sealed(path, expected_sha)
    child = subprocess.run([sys.executable, "-I", "-B", "-u", str(path)], cwd=P.ROOT, stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, timeout=100, check=False)
    need(child.returncode in (0, 75, 2) and not child.stderr,
         "WAVE35_ORIGINAL_READ_ONLY_PROCESS_REFUSED:" + path.name + ":" + child.stderr[-900:])
    report = json.loads(child.stdout)
    if child.returncode == 75:
        raise readiness.Waiting(report["status"])
    need(child.returncode == 0, report.get("reason", report["status"]))
    return report


def live_preflight():
    chain = readonly(CHAIN_ENTRY, CHAIN_SHA)
    need(chain["scope"] == SCOPE and chain["status"] == "ACTUAL_SELECTED_FISCAL144_CROSS128_JOINT912_670_VERIFIED",
         "WAVE35_EXACT_ACTUAL_SELECTED_CHAIN_REQUIRED")
    fresh = readonly(PRECHECK, PRECHECK_SHA)
    frozen, _ = source_contract()
    keys = ("verified_original_inputs", "B_2022", "native_preflight_argv", "licences",
            "original_attempt_absent", "original_output_absent")
    queue_fields = ("ordinal", "original_full_ordinal", "neighbors", "task_identity", "revision", "config", "original_config")
    need(all(fresh[key] == frozen[key] for key in keys)
         and all(fresh["queue"][key] == frozen["queue"][key] for key in queue_fields)
         and fresh["queue"]["first_unaccepted_ordinal"] == 56 and fresh["queue"]["first_unaccepted_scope"] == SCOPE
         and fresh["scheduler"]["task"] == frozen["scheduler"]["task"]
         and fresh["predecessors"]["three_books"] == chain["joint"]["formal_books"],
         "WAVE35_ORIGINAL_PENDING_OWNER_OR_LIVE_THREE_BOOKS_CHANGED")
    return chain


def stage_custody(chain):
    joint, prev = chain["joint"], chain["fiscal144"]
    frozen, _ = source_contract()
    # The original native retained-ref check reopens every path pin under
    # predecessors. Keep prior fiscal receipts, with current books pinned below.
    fiscal_evidence = {name: prev[name] for name in (
        "formal", "native_terminal", "actual_parent", "same_inode_release", "actual_formal_wait", "formal_at")}
    return {"fiscal144": fiscal_evidence, "cross128": chain["cross128"], "day10_month43_formal": joint["formal"],
            "day10_month43_actual_native": joint["actual_native"],
            "day10_month43_actual_native_wait": joint["actual_native_wait"],
            "day10_month43_actual_formal_wait": joint["post_wait"], "latest_release": joint["actual_same_inode_release"],
            "insertion_chain_locator": chain["locator"], "same_inode": chain["same_inode"],
            "cross_release_at": joint["formal_at"], "current_bookkeeping": {"books": joint["formal_books"]},
            "queue": {key: frozen["queue"][key] for key in ("ordinal", "original_full_ordinal", "neighbors",
                                                    "task_identity", "revision", "config", "original_config")}
                    | {"prior": PREVIOUS, "dependencies": [], "first_unaccepted_ordinal": 56,
                       "first_unaccepted_scope": SCOPE}}


def baseline_view(predecessors, guard, journal):
    fiscal, queue = predecessors["fiscal144"], predecessors["queue"]
    frozen, _ = source_contract()
    inventory = frozen["scheduler"]
    row = inventory["task"]
    final = bound(fiscal["formal"])
    formal = bound(final["formal_receipt"])
    terminal = bound(formal["actual_native_terminal"])
    books = predecessors["current_bookkeeping"]["books"]
    base = {"fiscal_transaction_files": books, "fiscal_index": books[guard.INDEX],
            "official_months": BASELINE[0], "official_keys": BASELINE[1], "task_identity": OWNER,
            "original_state": row["state"], "original_attempts": row["compute_attempts"],
            "original_output": frozen["original_output_absent"], "original_attempt": frozen["original_attempt_absent"],
            "prior_formal_receipt": final["formal_receipt"], "prior_terminal_readback": formal["actual_native_terminal"],
            "prior_same_lock_release": fiscal["same_inode_release"]}
    raw = guard.capture(base, journal)
    progress, index = json.loads(raw[guard.PROGRESS]), json.loads(raw[guard.INDEX])
    axis = progress["FISCAL162_formal_axis_current"]
    ending = index["pairs"][PREVIOUS]["recovery"]
    seen = [event for line in raw[guard.EVENTS].splitlines() if (event := json.loads(line)).get("task_id") in (PREVIOUS, SCOPE)
            and event.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    need((len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and SCOPE not in index["pairs"]
         and set(PERIODS).isdisjoint(axis["accepted_periods"]) and seen == [final["formal_event"]]
         and seen[0]["standalone_recovery"] == ending and ending["verification"] == terminal["production_verification"]
         and (queue["ordinal"], queue["prior"], queue["task_identity"]["new"], queue["dependencies"]) ==
         (56, PREVIOUS, OWNER, [])
         and (row["identity"], row["state"], row["phase"], row["compute_attempts"], row["check_attempts"], row["calculated"]) ==
         (OWNER, "pending", "compute", 0, 0, 0) and formal["formal_index"] == books[guard.INDEX],
         "WAVE35_BASELINE144_AND_EXACT_JOINT_POST_REQUIRED")
    base["prior_pair_formal_identity"] = ending["independent_recovery_identity"]
    base["previously_accepted"] = {key: value["recovery"]["independent_recovery_identity"]
                                   for key, value in index["pairs"].items() if
                                   value.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {"formal_pair": predecessors["day10_month43_formal"], "exact_appends": [MONTH, DAY]}


def static_stage():
    frozen, ref = source_contract()
    records = frozen["verified_original_inputs"]
    original = bound(sealed(DONOR_STAGE, DONOR_STAGE_SHA))
    materials = original["prepared_manifest"]
    annual = records["B_annual_2022"]
    need(Path(annual["path"]).name == "expected_2022.json" and annual == frozen["B_2022"]["versioned_annual"]
         and bound(sealed(Path(annual["path"]), annual["sha256"]))["status"] ==
         "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2",
         "WAVE35_EXACT_2022_ANNUAL_OWNER_REQUIRED")
    need((len(materials), sum(item["bytes"] for item in materials)) == (709, 350760923)
         and original["metadata_inputs"] == records["prepared_manifest_source"]
         and all(item["year"] == 2021 and item["ready"] != annual for item in original["expected"].values()),
         "WAVE35_ORIGINAL_WAVE34_A_READSET_OR_YEAR_TRANSITION_CHANGED")
    calendar, expected = {}, {}
    for month, row in records["per_month"].items():
        calendar[month] = {key: row[key] for key in ("keys", "keys_by_bucket", "full_key_sha256")} | {
            "decision_at": row["modeled_decision_at"]}
        expected[month] = {"ready": records["B_annual_2022"], "expected_rows": row["expected_rows_ref_metadata_only"],
                           "year": 2022, "states": row["states"], "frozen_key_sha256": row["sample_key_sha256"],
                           "frozen_sample_count": row["samples"]}
    need(list(expected) == PERIODS and {key: row["keys"] for key, row in calendar.items()} == EXPECTED
         and all(len(row["keys_by_bucket"]) == 64 and sum(row["keys_by_bucket"].values()) == row["keys"]
                 for row in calendar.values()) and all(row["frozen_sample_count"] == 2916 for row in expected.values()),
         "WAVE35_ORIGINAL_64_BUCKETS_AND_SAMPLE_SCOPE_CHANGED")
    controls = {key: original[key] for key in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    native = {"scope": SCOPE, "periods": PERIODS, "keys": KEYS,
              "ready": {month: records["B_annual_2022"] for month in PERIODS},
              "prepared_bytes": records["prepared_bytes"], "numeric_body_opens": 0, "effects": False}
    return controls | {"scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": SAMPLES,
                       "source_preflight": ref, "expected": expected, "calendar": calendar, "prepared_manifest": materials,
                       "metadata_inputs": original["metadata_inputs"], "implementation": P.pin(CODE),
                       "native_preflight": {"argv": frozen["native_preflight_argv"], "exit": 0, "stdout": native},
                       "readback_module": original["readback_module"], "cold_retry": None, "effects": False, "formal_write": False}


def native_stage(previous):
    chain = live_preflight()
    prior = stage_custody(chain)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    value = static_stage() | {"predecessors": prior, "shared_lock": prior["same_inode"], "baseline": baseline,
                              "known_official_appends": appends, "code": code_pins(previous)}
    resources = runtime()["resources"]()
    need(resources["shared_lock"] == value["shared_lock"] and resources["lock_acquisition_attempted"] is False,
         "WAVE35_ORIGINAL_SAME_LOCK_METADATA_REQUIRED")
    runtime()["available"](resources, value)
    return value


def preview():
    try:
        value = native_stage(original_owner())
    except readiness.Waiting as reason:
        answer, code = {"status": "WAVE35_WAIT_ACTUAL_SELECTED_CHAIN", "reason": str(reason)}, 75
    except (AssertionError, OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError) as reason:
        answer, code = {"status": "WAVE35_REFUSE_PRESERVE", "reason": str(reason)}, 2
    else:
        answer, code = {"status": "WAVE35_READONLY_PREVIEW_READY_FOR_CONTROLLER",
                        "stage_shape": sorted(value), "predecessors": value["predecessors"]}, 0
    print(json.dumps(answer | {"scope": SCOPE, "issued": False, "production_started": False,
                              "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__ and sys.stdout.write_through,
         "WAVE35_USE_ORIGINAL_ISOLATED_RUNTIME")
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
