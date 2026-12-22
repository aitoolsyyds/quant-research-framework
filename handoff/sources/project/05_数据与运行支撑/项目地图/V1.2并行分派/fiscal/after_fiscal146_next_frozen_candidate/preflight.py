"""Rebuild only the frozen task 57 metadata using the original D111 A/B selectors."""

from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
FISCAL = HERE.parent
LANES = FISCAL.parent
SCOPE = "fiscal162.202203.202204"
PREVIOUS = "fiscal162.202201.202202"
FOLLOWING = "fiscal162.202205.202206"
PERIODS = ["202203", "202204"]
OWNER = "65cecd114c9c86f122a91cbea69dd26942b85a4b1b68c285c44419b86a272479"
KEYS = 1_066_770
ANNUAL_2022 = "d701183091d3fb4dd3ff1026828312f8a8dc9227d7de6b821300942c259ef8a0"
B_ACCEPT = "a2ba039b043dd85e1ddfffef1982a82c1e6de36523b2d7f72882ee4e13ed815a"
B_RELEASE = "15ef84401edf2a4dcabd15f36a7975c53f947ddf8b71ccf3c8ec0a82f881acb1"
B_SLICES = {
    "202203": ("slice_202201_202203", "843c6a3a03886d290682e5c434b9d56000007fb58b6a9a58cb95ca67f9b88fcd"),
    "202204": ("slice_202204_202206", "37b91e2fae0c2b4fd68f976ce4c7668baf637cedf636f6743ba3d28aec2252c1"),
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def load(path, digest, name):
    raw = path.read_bytes()
    require(path.resolve() == path and sha256(raw).hexdigest() == digest, "ORIGINAL_CODE_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    result = module_from_spec(spec)
    sys.modules[name] = result
    exec(compile(raw, str(path), "exec"), vars(result))
    return result


def rebind(function, **overrides):
    rebound = FunctionType(function.__code__, function.__globals__ | overrides, function.__name__,
                           function.__defaults__, function.__closure__)
    rebound.__kwdefaults__ = function.__kwdefaults__
    return rebound


def reject_paused_bodies(event, args):
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    require(all(not item.lower().startswith("d74") and not item.lower().endswith("_v74") for item in path.parts),
            "OUT_OF_SCOPE_D74_READ")
    if path.parent.name == "author_rule_v2" and path.name.startswith("expected_") and path.suffix == ".json":
        require(path.name == "expected_2022.json", "CROSS_YEAR_ANNUAL_EXPECTATION_READ_REFUSED:" + path.name)


def licensing(old, control, prior):
    known = ("local_vendor_purchase_handoff", "local_vendor_terms_snapshot", "local_vendor_controller_acceptance",
             "D91_prepared_shape_receipt", "approved_c119_all_years")
    refs = {key: prior["license_receipts"][key] for key in known}
    require(all(old.pin(Path(ref["path"])) == ref for ref in refs.values()), "VENDOR_ORIGINAL_LICENCE_HANDOFF_DRIFT")
    handoff = Path(refs["local_vendor_purchase_handoff"]["path"]).read_text()
    delivery = old.exact(refs["local_vendor_controller_acceptance"])
    d91 = old.exact(refs["D91_prepared_shape_receipt"])
    all_years = old.exact(refs["approved_c119_all_years"])
    accept = old.pin(control / "C119财报独立预期2022年度中控限定验收_v1.json", B_ACCEPT)
    release = old.pin(control / "C119财报独立预期2022年固定月份实际计算放行_v1.json", B_RELEASE)
    enrolled, issued = old.exact(accept), old.exact(release)
    require(all(word in handoff for word in ("已购买 Full History Bundle", "可重建原表", "停订后 30 日内"))
            and delivery["status"] == "LOCAL_FIXED_DELIVERY_PASS"
            and (d91["combined_parts"], d91["combined_retained_rows"]) == (177, 874071)
            and all_years["status"] == "ACCEPTED_ALL188_NEW_MONTH_INDEPENDENT_EXPECTATIONS_ONLY"
            and accept in all_years["year_receipts"]
            and enrolled["status"] == "ACCEPTED_YEAR_PRESPECIFIED_REAL_INDEPENDENT_EXPECTATIONS_ONLY"
            and enrolled["year"] == "2022" and enrolled["native_exit"] == 0
            and enrolled["production_result_acceptance"] is enrolled["effects"] is False
            and issued["status"] == "ROOT_RELEASED_C118_EXPLICIT_YEAR_SLICE" and issued["effects"] is False
            and issued["keys"] == enrolled["keys"] == 34_992 and len(issued["periods"]) == 12
            and set(PERIODS) <= set(issued["periods"])
            and all(enrolled["months"][month]["keys"] == 2916 for month in PERIODS)
            and Path(enrolled["ready"]["path"]).parent == Path(issued["output_directory"]),
            "ORIGINAL_LICENSE_OR_C119_2022_RELEASE_MISSING")
    return refs | {"approved_c119_2022": accept, "original_C119_2022_release": release}


def queue(old, draft, row, axis, index):
    ref = draft["queue"]["queue_revision"]
    revision = old.exact(ref)
    original, current = (old.exact(revision[key])["tasks"] for key in ("original_config", "config"))
    changed = revision["changed79"]
    ordered = [[item["id"] for item in layer if item["id"] in changed] for layer in (original, current)]
    require(ordered[0] == ordered[1] and len(set(ordered[0])) == 79 and len(original) == len(current) == 89
            and ordered[1][55:58] == [PREVIOUS, SCOPE, FOLLOWING] and original[66]["id"] == SCOPE
            and changed[SCOPE]["new"] == OWNER, "ORIGINAL_FROZEN_TASK57_ORDER_DRIFT")
    task, = (item for item in current if item["id"] == SCOPE)
    require((task["dependencies"], task["resume_policy"], task["max_attempts"], task["timeout_seconds"]) ==
            ([], "fresh_only", 1, 7200)
            and (row["identity"], row["state"], row["phase"]) == (OWNER, "pending", "compute")
            and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
            and all(row[field] is None for field in ("pid", "claim_token", "receipt", "result_identity")),
            "ORIGINAL_FROZEN_TASK57_SCHEDULER_ROW_CHANGED")
    for item in task["inputs"]:
        path = Path(item["path"])
        require(path.suffix == ".json" and item.items() <= old.pin(path).items(),
                "ORIGINAL_FROZEN_TASK57_INPUT_CHANGED:" + path.name)
    accepted = set(axis["accepted_periods"])
    first = next((number for number, key in enumerate(ordered[1], 1) if not set(key.split(".")[1:]) <= accepted), None)
    require(first in {56, 57} and len(accepted) == len(axis["accepted_periods"])
            and (axis["planned_periods"], axis["planned_keys"]) == (192, 79_327_674)
            and set(PERIODS).isdisjoint(accepted) and SCOPE not in index["pairs"]
            and (len(accepted), axis["accepted_keys"]) == ((144, 56_659_500) if first == 56 else (146, 57_716_226))
            and (PREVIOUS in index["pairs"]) == (first == 57),
            "LIVE_FORMAL_FISCAL_AXIS_MOVED_OR_FUTURE_SCOPE_WRITTEN")
    return task, {"ordinal": 57, "original_full_ordinal": 67, "first_unaccepted_ordinal": first,
                  "first_unaccepted_scope": ordered[1][first - 1], "neighbors": ordered[1][55:58],
                  "task_identity": changed[SCOPE], "revision": ref, "config": revision["config"],
                  "original_config": revision["original_config"]}


def verify_b(old, months, records, licences):
    annual = records["B_annual_2022"]
    previous = records["B_original_expected_2022"]
    enrolled = old.exact(licences["approved_c119_2022"])
    original = old.exact(previous)
    versioned = old.exact(annual)
    required_rule = "annual_overlap_keep_latest_datadate_same_modeled_windows"
    require(Path(annual["path"]).name == "expected_2022.json" and annual["sha256"] == ANNUAL_2022
            and enrolled["ready"] == previous == versioned["original_ready"]
            and original["origin"] == "REAL" and original["status"] == "C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY"
            and original["pid"] == enrolled["native_pid"] and original["prepared_709_opens"] == 0
            and versioned["source_rule_version"] == required_rule, "EXACT_C119_2022_EXPECTATION_CHAIN_CHANGED")
    result, slices = {}, {}
    for period in PERIODS:
        current = months[period]
        slice_name, slice_digest = B_SLICES[period]
        slice_root = Path(current["expected_rows_ref_metadata_only"]["path"]).parent
        require(slice_root.name == "expected_candidate" and slice_root.parent.name == slice_name,
                "WRONG_ORIGINAL_2022_B_SLICE:" + period)
        slice_ref = old.pin(slice_root / "READY.json", slice_digest)
        part = old.exact(slice_ref)
        require(part["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE" and part["effects"] is False
                and part["prepared_709_opens"] == part["producer_result_opens"] == part["original_table_opens"] == 0,
                "WRONG_2022_B_SLICE_AUTHORITY:" + period)
        slices[period] = slice_ref
        baseline = original["months"][period]
        modified = versioned["months"][period]
        expect = modified["expected_rows"]
        old_body = baseline["expected_rows"]
        old_path = Path(old_body["path"])
        require(current["expected_rows_ref_metadata_only"] == expect
                and Path(expect["path"]).parent == slice_root
                and old_path.parent == Path(previous["path"]).parent
                and old_path.resolve() == old_path and old_path.stat().st_size == old_body["bytes"]
                and part["monthly_rows"][period]["expected_rows"] == expect
                and (current["states"], current["samples"]) ==
                (enrolled["months"][period]["states"], enrolled["months"][period]["keys"])
                and baseline["expected_key_sha256"] == current["sample_key_sha256"]
                and (old_body["sha256"], old_body["bytes"]) == (expect["sha256"], expect["bytes"]),
                "ORIGINAL_AND_REVISED_FIXED_B_MONTH_DIFFER:" + period)
        result[period] = {"adopted_body_ref_metadata_only": expect, "original_c119_body_ref_metadata_only": old_body,
                          "manifest_digests_equal": True}
    return {"versioned_annual": annual, "original_annual": previous, "slice_ready": slices,
            "body_scope": result, "expected_rows_body_opens": 0}


def main():
    require(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "RUN_FROZEN_ISOLATED_READONLY")
    sys.addaudithook(reject_paused_bodies)
    w29 = FISCAL / "wave29_next_frozen_candidate"
    old = load(FISCAL / "wave30_202103_202104_readonly_candidate/preflight.py",
               "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1", "_task57_old_metadata")
    checker = load(w29 / "controller_handoff_repair/check_next_fiscal_metadata.py", old.CHECKER_SHA,
                   "_task57_original_metadata_inputs")
    scheduler = load(FISCAL / "wave32_202107_202108_readonly_candidate/preflight.py",
                     "6bdc5fb0d8fd0189727c3dfbcf3d9b83628b9bd1dc38bc97692656bf3df0c25d", "_task57_fresh_row_reader")
    p, w = checker.P, checker.W
    draft_ref = old.pin(w29 / "ACTUAL_PREFLIGHT.json", old.W29_METADATA_SHA)
    draft = old.exact(draft_ref)
    state = rebind(scheduler.scheduler, SCOPE=SCOPE, HERE=HERE)(old, p)
    old.metadata_guard({Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]})
    require(not (w.JOURNAL / "active.json").exists(), "WAIT_CONCURRENT_FORMAL_JOURNAL")
    books = {name: old.pin(w.CONTROL / name) for name in w.BOOKS}
    progress = old.exact(books["阶段进度百分比_当前.json"])
    index = old.exact(books["自动财报162阶段验收索引_v1.json"])
    fiscal = progress["FISCAL162_formal_axis_current"]
    daily = progress["OTHER39_daily6_formal_axis_current"]
    monthly = progress["MONTH61_formal_axis_current"]
    task, order = queue(old, draft, state["task"], fiscal, index)
    output, = map(Path, task["outputs"])
    attempt = p.LIVE / "attempts" / SCOPE
    require(output == p.ADAPTER / "runs" / SCOPE
            and all(path.resolve() == path and not path.exists() and not path.is_symlink() for path in (output, attempt)),
            "ORIGINAL_TASK57_OWNER_EXISTS")
    licences = licensing(old, w.CONTROL, draft)
    draft = draft | {"license_receipts": licences}
    # The same whitelist-controlled original reader is rebound only to the 2022 C119 authority.
    source = inspect.getsource(old.native_months)
    original_sha_check = "oracle_ref[\"sha256\"] == checker.previous.ANNUAL_SHA"
    require(source.count(original_sha_check) == 1 and source.count("2021") == 13,
            "ORIGINAL_YEAR_BINDING_SOURCE_CHANGED")
    source = source.replace(original_sha_check, "oracle_ref[\"sha256\"] == " + repr(ANNUAL_2022)).replace("2021", "2022")
    # original_native reads the exact native A/B plan under its own source audit, then calls the
    # original per-month verifier. inspect.getsource must resolve the new verifier's source lines.
    native_source = inspect.getsource(scheduler.original_native)
    require(native_source.count("inspect.getsource(old.native_months)") == 1, "ORIGINAL_NATIVE_SELECTOR_CHANGED")
    native_source = native_source.replace("inspect.getsource(old.native_months)", "rebound_month_source")
    namespace = vars(scheduler) | {"SCOPE": SCOPE, "KEYS": KEYS, "PERIODS": PERIODS, "rebound_month_source": source}
    exec(compile(native_source, scheduler.__file__, "exec"), namespace)
    sys.path.insert(0, str(p.WRAPPER.parent))
    argv, verified = namespace["original_native"](old, checker, draft, task, output)
    b = verify_b(old, verified["per_month"], verified, licences)
    predecessor_paths = {
        "fiscal146_formal": FISCAL / "after_fiscal144_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json",
        "cross144_original_terminal": LANES / "cross26/after_fiscal146_next_frozen_candidate/managed_candidate/attempt-001/NATIVE_TERMINAL_READBACK.json",
        "day11_month46_formal": LANES / "monthly/after_day912_month670_cross144_candidate/adoption_candidate/FINAL_READBACK.json",
    }
    found = {key: old.pin(path) if path.is_file() else {"path": str(path), "present": False}
             for key, path in predecessor_paths.items()}
    require(all(old.pin(w.CONTROL / name) == ref for name, ref in books.items())
            and not (w.JOURNAL / "active.json").exists()
            and not output.exists() and not attempt.exists(), "ORIGINAL_OWNER_OR_BOOKS_MOVED_DURING_READBACK")
    return {
        "status": "PASS_FROZEN_D111_TASK57_METADATA_WAIT_FOR_ACTUAL_PREDECESSORS",
        "scope": SCOPE, "at": datetime.now().astimezone().isoformat(), "queue": order,
        "native_preflight_argv": argv, "native_preflight_exit": 0, "keys": KEYS,
        "prespecified_B_samples": 5832, "verified_original_inputs": verified, "B_2022": b,
        "original_basis": draft_ref, "licences": licences, "scheduler": state,
        "original_output_absent": str(output), "original_attempt_absent": str(attempt),
        "predecessors": {"status": "PENDING_ORIGINAL_CHAIN_AND_CONTROLLER_ORDER", "actual_references": found,
                         "axes": {"fiscal": [len(fiscal["accepted_periods"]), fiscal["accepted_keys"]],
                                  "daily": [daily["accepted_bucket_years"], daily["accepted_keys"]],
                                  "monthly": [monthly["accepted_bucket_years"], monthly["accepted_keys"]]},
                         "three_books": books},
        "numeric_body_opens": 0, "production_started": False, "prod_lock_opened": False, "formal_written": False,
    }


if __name__ == "__main__":
    try:
        report, rc = main(), 0
    except (AssertionError, OSError, ValueError, KeyError, TypeError, sqlite3.Error) as issue:
        report, rc = {"status": "REFUSED_TASK57_METADATA_PRESERVE", "scope": SCOPE, "reason": str(issue)}, 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
