"""Inventory 55 legacy fixed-endpoint buckets, with optional exact owned replay."""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime
from decimal import Decimal
import gzip
from hashlib import sha256
import importlib.util
import json
from math import isfinite
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
STAGE = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
C96 = STAGE / "C_技术77递归完整池准备_v96/scope_and_readplan.json"
C97 = STAGE / "C_递归77桶00实际演算_v97"
C100 = STAGE / "C_递归77双路读取入口修复_v100"
PILOT = CONTROL / "C97递归77桶00实际计算放行_v1.json"
RELEASE = CONTROL / "C100递归77首读前修复全范围恢复放行_v1.json"
AUDIT = HERE.parent / "recursive77_existing_endpoint_audit"
BOOK55 = AUDIT / "formal_after_fresh"
FINAL64 = HERE.parent / "recursive77_remaining_nine_candidate/adoption_candidate/FINAL_READBACK.json"
FRESH = HERE.parent / "recursive77_fresh_retry_candidate/fresh-002"
ALGEBRA = HERE.parent / "recursive77_bucket37_extra_arithmetic_candidate/check.py"
ALGEBRA_SHA = "c5dd81fd8ac6e1e00aa282c3b68a11e546642f3c48c1a5eec3fe169df53e5639"
AXIS = "PRICE77_fixed_seed_single_endpoint_current"
ENDPOINT, PREFIX, PROFILE = "2020-12-31", "2018-01-02", "C96_RECURSIVE77_REGISTERED_B57_FIXED_SEEDS_V1"
SEVEN = {"TALIB::DEMA", "TALIB::TEMA", "TALIB::T3", "TALIB::TRIX", "TALIB::MACD", "TALIB::APO", "TALIB::PPO"}
ALLOWED_BODIES = set()
BODY_OPENS = Counter()


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def guard():
    def audit(event, args):
        if event in ("fcntl.flock", "fcntl.lockf") or event.startswith("socket."):
            raise ValueError("OFFLINE_NO_PRODUCTION_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            p = Path(os.fsdecode(args[0])).resolve()
            flags = args[2]
            need(not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC), "READ_ONLY_SCAN")
            need("parts" not in p.parts and "D_其余63桶价量共享缓存准备_v74" not in p.parts and p.suffix != ".lock",
                 "ORIGINAL_OR_D74_BODY_FORBIDDEN:" + str(p))
            if p.suffix in {".parquet", ".arrow", ".npz", ".npy", ".gz", ".csv", ".zip", ".zst", ".feather"}:
                need(p in ALLOWED_BODIES, "ONLY_SELECTED_OWNED_REPLAY_BODY:" + str(p))
                BODY_OPENS[p] += 1
    sys.addaudithook(audit)


def bytes_pin(path, expected=None):
    need(path.resolve() == path and path.is_file(), "CANONICAL_ORIGINAL_PATH_REQUIRED:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(expected is None or ref == {"path": str(path)} | expected, "ORIGINAL_PIN_DRIFT:" + str(path))
    return raw, ref


def record(path, expected=None):
    raw, ref = bytes_pin(path, expected)
    return json.loads(raw), ref


def refdoc(ref):
    return record(Path(ref["path"]), ref)[0]


def stat_pin(path, ref):
    need(path.resolve() == path and path.is_file() and path.stat().st_size == ref["bytes"]
         and len(ref["sha256"]) == 64, "ORIGINAL_BODY_STAT_OR_EXPECTED_PIN_DRIFT:" + str(path))
    return {"path": str(path), "bytes": ref["bytes"], "sha256": ref["sha256"]}


def baseline():
    old, formal = record(BOOK55 / "FINAL_READBACK.json")
    new, latest = record(FINAL64)
    need(old["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK" and old["formal_written"] is True
         and new["status"] == "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK" and new["formal_written"] is True
         and (old["accepted_keys"], new["accepted_keys"], new["added_keys"]) == (243960, 277130, 33170),
         "EXACT_OLD_55_AND_CURRENT_64_FORMAL_BASELINE")
    old_books = {name: bytes_pin(BOOK55 / name, {"bytes": (BOOK55 / name).stat().st_size, "sha256": digest})[1]
                 for name, digest in old["books"].items()}
    axis = refdoc(old_books["阶段进度百分比_当前.json"])[AXIS]
    accepted = set(axis["accepted_buckets"])
    excluded = set(new["formal_event"]["buckets"])
    need(len(accepted) == 55 and len(excluded) == 9 and not accepted & excluded
         and accepted | excluded == set(range(64)) and axis["accepted_natives"] == 2280,
         "EXACT_MUTUALLY_EXCLUSIVE_BUCKET_MEMBERSHIP")
    event_raw, _ = bytes_pin(BOOK55 / "验收记录.jsonl", old_books["验收记录.jsonl"])
    event_map = defaultdict(list)
    for line in event_raw.splitlines():
        event = json.loads(line)
        if event.get("task_id") in old["transactions"]:
            event_map[event["task_id"]].append(event)
    six, = event_map["price77.20201231.verified-existing-six"]
    four, = event_map["price77.20201231.resumed-05-06-and-first-28-31"]
    need(four["accepted_keys"] == 243960 and six["accepted_keys"] == 228338
         and set(four["buckets"]) == {5, 6, 28, 31} and set(six["buckets"]) == {19, 23, 29, 30, 36, 51},
         "ORIGINAL_LIMITED_EVENT_MEMBERSHIP_DRIFT")
    return formal, latest, old_books, accepted, excluded, six, four


def old_bucket(bucket, target, sources):
    pilot, pilot_ref, fixed_ref, cached_ref, scope, registry, fresh, six, four, parked, progress = sources
    routes = target["targets"]
    ids = sorted(r["native"] for r in routes)
    expected_keys = 107 * len(ids)
    need(expected_keys == target["expected_keys"] and all(i % 64 == bucket for i in ids)
         and len(ids) == len(set(ids)), "ORIGINAL_C96_BUCKET_TARGETS")
    native_wait, source_window_proof, production_launch = None, None, None
    if bucket == 0:
        mode, owner, output, window_owner, permission = "C97_PILOT", C97, C97 / "run1", C97 / "run1", pilot_ref
        launch, launch_ref = record(C97 / "execution_receipt.json")
        need(any(p["step"] == "REAL_BUCKET00" and p["exit"] == 0 for p in launch["phases"])
             and pilot["targets"] == ids and pilot["expected_keys"] == expected_keys, "ORIGINAL_PILOT_RELEASE_OR_WAIT")
        manifest, commit_ref = record(owner / "delivery_manifest.json")
        members = {Path(k).name: v for k, v in manifest["members"].items() if Path(k).parent == Path("run1")}
        review, review_ref = record(CONTROL / "C97递归77首桶中控独立验收_v1.json")
        native_wait = launch_ref
        role = "C97 bucket00"
        review_entry = CONTROL / "verify_C97_fixed_prefix_v1.py"
        producer_entry = C97 / "run.py"
    else:
        role = progress[bucket]["lane"]
        permission = cached_ref if bucket in (28, 31) else fixed_ref
        mode = "C100_ORIGINAL_COMMIT"
        owner = C100 / "buckets" / f"bucket_{bucket:02}"
        if bucket in (28, 31):
            mode = "C100_RETRY_ADOPTED_WINDOW"
            owner = FRESH / "buckets" / f"bucket_{bucket:02}"
        elif bucket in (5, 6):
            mode = "C100_ORIGINAL_CHECKPOINT_RECOVERY"
        window_owner = owner / "run1"
        output = owner / ("run1" if mode == "C100_ORIGINAL_COMMIT" else "checkpoint_recovery")
        permit = fresh["old_order"] if bucket in (28, 31) else fixed_ref
        commit, commit_ref = record(owner / "bucket_commit.json",
                                    progress[bucket]["manifest"] if mode == "C100_ORIGINAL_COMMIT" else None)
        need(commit["status"] == "COMPLETE_MATCH" and commit["bucket"] == bucket and commit["keys"] == expected_keys
             and commit["authority"] == permit["sha256"] and commit["output_dir"] == str(output)
             and commit["result"] == commit["members"]["result.json"], "ORIGINAL_BUCKET_COMMIT_BINDING")
        members = commit["members"]
        if bucket in (5, 6, 28, 31):
            row, = (x for x in four["evidence"]["reviews"] if x["bucket"] == bucket)
            review = refdoc(row["independent"])
            native_wait = row["native_wait"]
            native = refdoc(native_wait)
            launched = refdoc(native["launch"])
            need(review["actual_exit"] == native["native_exit"] == 0 and review["native_wait"] == native_wait
                 and launched["pid"] == native["pid"],
                 "TRUE_RECOVERY_AND_INDEPENDENT_WAIT_REQUIRED")
            production_launch = native["launch"]
            review_entry = (HERE.parent / "recursive77_fresh_retry_candidate/independent_b/verify.py"
                            if bucket in (28, 31) else AUDIT / "verify_resumed_bucket.py")
            review, review_ref = review["result"], row["independent"]
        else:
            expected = next((x for x in six["evidence"] if x["bucket"] == bucket), None)
            p = CONTROL / f"C100递归77桶{bucket:02}中控独立验收_v1.json"
            review, review_ref = record(p, expected["receipt"] if expected else None)
            if expected:
                native_wait = expected["wait"]
                need(refdoc(native_wait)["exit"] == 0, "ACTUAL_OLD_REVIEW_WAIT")
            review_entry = CONTROL / "verify_C100_fixed_prefix_bucket_v1.py"
        producer_entry = C100 / "entry.py"
    result, result_ref = record(output / "result.json", members["result.json"])
    need(result["keys"] == expected_keys == review["keys"] and result["native_count"] == review["natives"] == len(ids)
         and result["source_count"] == review["sources"] == 77 and result["components"] == 107
         and result["planned_scope"] == ENDPOINT and result["key_sha256"] == target["key_sha256"]
         and result["states"] == review["states"] and not result["differences"]
         and result["original_source_reads"] == result["effect_calls"] == 0
         and review["independent_numeric_cases"] + review["independent_nonfinite_cases"] == 2 * len(ids)
         and review["status"].startswith("PASS_FULL_"), "ORIGINAL_STRUCTURE_REVIEW_OR_FIXED_GRID_DRIFT")
    outputs = {}
    for r in result["outputs"]:
        native = r["native"]
        name = f"{native}.jsonl.gz"
        need(native not in outputs and r["keys"] == 107 and r["path"] == str(output / name)
             and members[name] == {k: r[k] for k in ("bytes", "sha256")}, "ORIGINAL_OWNED_NUMERIC_MEMBER_DRIFT")
        outputs[native] = stat_pin(output / name, members[name])
    need(sorted(outputs) == ids, "ORIGINAL_OUTPUT_TARGET_OR_DUPLICATE")
    wpath = window_owner / "window.parquet"
    if bucket in (5, 6):
        row, = (x for x in parked["rows"] if x["bucket"] == bucket)
        window = stat_pin(wpath, row["valid_window"])
        layout_ref = row["manifest_and_oracle"][0]
        source_window_proof = layout_ref
    elif bucket in (28, 31):
        row, = (x for x in fresh["rows"] if x["bucket"] == bucket)
        need(row["new_owner"] == str(owner), "EXACT_COPIED_WINDOW_OWNER")
        copy, = (x for x in row["files"] if x["name"] == "window.parquet")
        manifest_copy, = (x for x in row["files"] if x["name"] == "window_manifest.json")
        need(all(x["old"][k] == x["new"][k] for x in (copy, manifest_copy) for k in ("bytes", "sha256")),
             "EXACT_OLD_AND_RETRY_WINDOW_HANDOFF_SHA")
        window, layout_ref = stat_pin(wpath, copy["new"]), manifest_copy["new"]
        need(window == copy["new"], "SELECTED_NEW_WINDOW_REQUIRED")
        source_window_proof = fresh["old_order"]
    else:
        window = stat_pin(wpath, members["window.parquet"])
        layout_ref = {"path": str(window_owner / "window_manifest.json")} | members["window_manifest.json"]
    manifest, layout = record(window_owner / "window_manifest.json", layout_ref)
    data = manifest["binding"]
    need(result["window"] == manifest["parquet"] == {k: window[k] for k in ("bytes", "sha256")}
         and sorted(data["native_ids"]) == sorted(r["native"] for r in manifest["natives"]) == ids
         and data["day"] == ENDPOINT and data["score"] == scope["date_axis"]["signal_at"] and data["profile"] == PROFILE
         and data["calendar"] == scope["date_axis"]["calendar_pin"]
         and data["cache_inputs"] == [r["pin"] for r in target["parts"]]
         and data["authority"] == (fresh["old_order"] if bucket in (28, 31) else permission)["sha256"],
         "OWNED_WINDOW_AUTHORITY_CACHE_METADATA_OR_FROZEN_CLOCK_DRIFT")
    if bucket in (5, 6, 28, 31):
        need(result["parent_cache"] == {"mode": "OWN_WINDOW_ONLY", "body_opens": 0, "bytes": 0},
             "RECOVERY_MUST_HAVE_REUSED_ONLY_FROZEN_WINDOW")
    return {"bucket": bucket, "layout": mode, "original_lane": role, "issuer_order": permission,
            "original_scope": registry, "original_bucket_owner": str(owner), "owned_output_root": str(output),
            "original_production_entry": str(producer_entry), "original_production_launch": production_launch,
            "original_review_entry": str(review_entry),
            "original_commit": commit_ref, "original_independent_verifier":
                str(CONTROL / ("verify_C97_fixed_prefix_v1.py" if bucket == 0 else "verify_C100_fixed_prefix_bucket_v1.py")),
            "original_independent_receipt": review_ref, "original_counted_native_or_review_wait": native_wait,
            "original_result_meta": result_ref, "window_manifest": layout, "window_handoff_proof": source_window_proof,
            "window": window, "numeric_output_pins_stat_only": outputs, "securities": len(ids), "keys": expected_keys,
            "seven_source_expected_cases": 9 * len(ids), "status": "OWNED_WINDOW_AND_EXACT_OUTPUT_SIZES_PRESENT",
            "missing_metadata": []}


def inventory():
    formal, latest, books, accepted, excluded, six, four = baseline()
    pilot, pilot_ref = record(PILOT)
    fixed, fixed_ref = record(RELEASE)
    need(Path(fixed["output_root"]) == C100 / "buckets" and fixed["source_reads_authorized"] is False,
         "ORIGINAL_C100_RELEASE_SCOPE")
    refdoc(fixed["original_release"])
    scope, registry = record(C96, pilot["scope_plan"])
    _, cached_ref = record(FRESH / "controller_launch/LAUNCH.json")
    launched = refdoc(cached_ref)
    retry, _ = record(Path(launched["order"]["path"]), launched["order"])
    need(retry["buckets"] == [28, 31], "EXACT_RETRY_SIGNING_SCOPE")
    cached_ref = launched["order"]
    fresh = refdoc(four["evidence"]["window_handoff"])
    old = refdoc(fresh["old_order"])
    staged = refdoc(old["stage"])
    need(staged["input"]["approved_sources"]["c96_scope_and_readplan"] == registry, "ONE_FROZEN_C96_SCOPE")
    parked, _ = record(AUDIT / "ORIGINAL_RESUME_GATE.json")
    need(parked["authority"] == fixed_ref, "EXACT_ORIGINAL_CHECKPOINT_AUTHORITY")
    progress, _ = record(C100 / "current_progress.json")
    by_bucket = {r["bucket"]: r for r in progress["buckets"]}
    targets = {r["bucket"]: r for r in scope["buckets"]}
    required = pilot, pilot_ref, fixed_ref, cached_ref, scope, registry, fresh, six, four, parked, by_bucket
    rows = []
    for bucket in sorted(accepted):
        try:
            rows.append(old_bucket(bucket, targets[bucket], required))
        except (ValueError, OSError, KeyError, TypeError) as exc:
            rows.append({"bucket": bucket, "status": "NEEDS_EVIDENCE", "reason": str(exc), "keys": targets[bucket]["expected_keys"]})
    ready = [r for r in rows if r["status"] == "OWNED_WINDOW_AND_EXACT_OUTPUT_SIZES_PRESENT"]
    need(sum(r["keys"] for r in rows) == 243960, "FORMAL_55_FROZEN_KEY_TOTAL")
    return scope, {"status": "LEGACY55_METADATA_INVENTORY", "formal55": formal, "formal64": latest, "seal_books55": books,
                   "excluded_new9": sorted(excluded), "buckets": rows, "analyzable_buckets": len(ready),
                   "layouts": Counter(r["layout"] for r in ready), "analyzable_securities": sum(r["securities"] for r in ready),
                   "seven_source_expected_cases": sum(r["seven_source_expected_cases"] for r in ready),
                   "licensed_payload_opens": 0, "new_formal_credit": 0}


def calculate(scope, entry):
    import pyarrow as pa
    import pyarrow.parquet as pq
    code, algebra = bytes_pin(ALGEBRA)
    need(algebra["sha256"] == ALGEBRA_SHA, "EXISTING_SEVEN_SOURCE_KERNEL_DRIFT")
    spec = importlib.util.spec_from_file_location("_seven_original_decimal_arithmetic", ALGEBRA)
    model = importlib.util.module_from_spec(spec)
    exec(compile(code, str(ALGEBRA), "exec"), vars(model))
    need(set(model.SOURCE_NAMES) == SEVEN and model.PREFIX == PREFIX, "SUPPLEMENT_METHOD_SCOPE")
    bucket = entry["bucket"]
    axis = scope["date_axis"]
    calendar = axis["calendar_pin"]
    refs = [calendar, entry["window"], *entry["numeric_output_pins_stat_only"].values()]
    ALLOWED_BODIES.update(Path(x["path"]) for x in refs)
    cal, _ = bytes_pin(Path(calendar["path"]), calendar)
    days = [r["session_date"] for r in DictReader(gzip.decompress(cal).decode().splitlines())
            if PREFIX <= r["session_date"] <= ENDPOINT]
    need(days == sorted(set(days)) and len(days) == 756 and days[0] == PREFIX and days[-1] == ENDPOINT,
         "ORIGINAL_756_XNAS_SESSIONS")
    sources = {r["source_id"]: r for r in scope["sources"] if r["source_id"] in SEVEN}
    coords = {(k, out) for k, r in sources.items() for out in r["components"]}
    need(len(sources) == 7 and len(coords) == 9 and all((r["prefix_seed_date"], r["prefix_sessions"],
         r["actual_dependency_fields"]) == (PREFIX, 756, ["close"]) for r in sources.values()), "EXACT_7_SOURCE_9_COMPONENT_C96_SCOPE")
    w, window = bytes_pin(Path(entry["window"]["path"]), entry["window"])
    table = pq.read_table(pa.BufferReader(w), columns=["native_security_id", "date", "close", "field_issue_mask", "assumed_available_at"])
    rows = defaultdict(dict)
    for r in table.to_pylist():
        day = r["date"].isoformat()
        if PREFIX <= day <= ENDPOINT:
            by_day = rows[r["native_security_id"]]
            need(day not in by_day, "DUPLICATE_WINDOW_NATIVE_DATE")
            by_day[day] = r
    due = datetime.fromisoformat(axis["signal_at"])
    comparison, errors, max_err = defaultdict(Counter), [], 0.0
    for native, ref in entry["numeric_output_pins_stat_only"].items():
        bars = [rows[native].get(day) for day in days]
        complete = all(b and b["close"] is not None and isfinite(b["close"]) and b["close"] > 0
                       and b["field_issue_mask"] & 776 == 0 for b in bars)
        if complete:
            need(all(b["assumed_available_at"] and b["assumed_available_at"] <= due for b in bars), "FROZEN_WINDOW_CLOCK")
            expected = model.expected([Decimal.from_float(b["close"]) for b in bars], sources)
            need(set(expected) == coords, "INDEPENDENT_RETURN_DIMENSION")
        else:
            expected = {}
        raw, _ = bytes_pin(Path(ref["path"]), ref)
        print_rows = [json.loads(line) for line in gzip.decompress(raw).splitlines()]
        seen = set()
        for r in print_rows:
            source = r["source_id"]
            if source not in sources:
                continue
            key = source, r["component_id"]
            need(key in coords and key not in seen and r["period_id"] == ENDPOINT and r["origin"] == "REAL"
                 and r["native_security_id"] == native and r["signal_available_at"] == axis["signal_at"]
                 and r["actual_available_at"] is r["actual_published_at"] is None
                 and r["seed_identity"]["seed_date"] == PREFIX and r["prefix_bars"] == 756
                 and all(r[k] == sources[source][k] for k in ("source_version", "project_version", "route_id", "parameters")),
                 "EXACT_SOURCE_ROUTE_VERSION_AND_CUTOFF")
            seen.add(key)
            target = expected.get(key)
            if target is None:
                ok = r["status"] == "SOURCE_NULL" and r["raw"] is None
                comparison[source]["source_null"] += 1
            else:
                value = float(target)
                actual = r["raw"]
                difference = abs(actual - value) if type(actual) in (float, int) and isfinite(actual) else float("inf")
                ok = r["status"] == "FINITE" and difference <= 1e-12 + 1e-12 * abs(value)
                max_err = max(max_err, difference)
                comparison[source]["finite"] += 1
            if not ok:
                errors.append({"native": native, "source": source, "component": key[1], "status": r["status"],
                               "value": r["raw"], "expected": str(target)})
        need(seen == coords, "MISSING_OLD_OUTPUT_COMPONENT")
    need(set(BODY_OPENS) == ALLOWED_BODIES and set(BODY_OPENS.values()) == {1}, "EXACT_DECLARED_BODY_OPEN_SET")
    return {"status": "LEGACY_7_SOURCE_ARITHMETIC_PASSED" if not errors else "LEGACY_7_SOURCE_DIFFERENCES",
            "bucket": bucket, "layout": entry["layout"], "endpoint": ENDPOINT, "prefix": [PREFIX, 756],
            "securities": entry["securities"], "finite": sum(r["finite"] for r in comparison.values()),
            "source_null": sum(r["source_null"] for r in comparison.values()), "sources": comparison,
            "differences": errors, "max_abs_error": max_err if isfinite(max_err) else None,
            "window": window, "source_commit": entry["original_commit"], "original_B": entry["original_independent_receipt"],
            "arithmetic_kernel": algebra, "exact_authorized_files_opened": [str(p) for p in sorted(BODY_OPENS)],
            "original_raw_body_opens": 0, "D74_body_opens": 0, "production_lock_opened": False,
            "actual_historical_receipt_proven": False, "new_formal_credit": 0, "all77_independent": False}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", type=int)
    args = parser.parse_args()
    guard()
    scope, result = inventory()
    if args.bucket is not None:
        row, = (r for r in result["buckets"] if r["bucket"] == args.bucket and not r["missing_metadata"])
        result = calculate(scope, row)
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    raise SystemExit(2 if result.get("differences") else 0)
