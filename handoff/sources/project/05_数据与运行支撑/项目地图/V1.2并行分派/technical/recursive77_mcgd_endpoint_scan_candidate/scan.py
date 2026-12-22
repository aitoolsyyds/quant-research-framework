"""Read and classify every saved MCGD endpoint against its frozen close interval."""
import argparse
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime, timezone
from decimal import Decimal
import gzip
from hashlib import sha256
import importlib.util
import json
from math import isfinite
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ENTRY = Path(__file__).resolve()
PREVIOUS = HERE.parent / "recursive77_mcgd_macdfix_diagnosis_candidate/diagnose.py"
OLD = HERE.parent / "recursive77_legacy55_arithmetic_candidate/ACTUAL_INVENTORY.json"
OLD_SHA = "7897cce49f6eb5f078f5351b9a47e9a2318dab1d20acb10bdb37ef9ecd12ad64"
assert sha256(PREVIOUS.read_bytes()).hexdigest() == "fab84d36844fadb19a978b9f53aef303970970ca53257302298c1549d623dbbd"
sys.path.insert(0, str(PREVIOUS.parent))
import diagnose as prior

O = prior.O


def metadata():
    old, old_ref = O.record(OLD, prior.expect(OLD, OLD_SHA))
    current, latest = O.record(O.FINAL64)
    nine_ref, reports, _ = prior.frozen_data()
    need = O.need
    need(old["formal64"] == latest and old["analyzable_buckets"] == 55 and old["analyzable_securities"] == 2280
         and latest == reports[44]["formal_endpoint"], "EXACT_LEGACY55_AND_FORMAL64_PROVENANCE")
    scope, scope_ref = O.record(O.C96, reports[44]["frozen_scope"])
    targets = {r["bucket"]: r for r in scope["buckets"]}
    legacy = {r["bucket"]: r for r in old["buckets"]}
    need(set(current["formal_event"]["buckets"]) == set(reports) and not set(legacy) & set(reports)
         and set(legacy) | set(reports) == set(range(64)), "EXACT_OLD55_AND_NEW9_WITHOUT_OVERLAP")
    buckets = {}
    for k, row in legacy.items():
        need(row["original_scope"] == scope_ref and row["missing_metadata"] == [], "LEGACY_BUCKET_NOT_REUSABLE")
        buckets[k] = (row["window"], row["numeric_output_pins_stat_only"], row["original_commit"])
    for k, report in reports.items():
        book = O.refdoc(report["saved_bucket"])
        batch, = (r for r in current["formal_event"]["evidence"]["batches"]
                  if any(b["bucket"] == k for b in r["terminal"]["accepted"]))
        root = Path(book["output_dir"])
        w = report["saved_closes"]
        need(book["status"] == "COMPLETE_MATCH" and book["authority"] == batch["terminal"]["order"]["sha256"]
             and book["bucket"] == k and book["keys"] == targets[k]["expected_keys"] and report["frozen_scope"] == scope_ref
             and w == {"path": str(root / "window.parquet")} | book["members"]["window.parquet"], "EXACT_NEW9_COMMIT")
        outputs = {}
        for ref in report["saved_outputs"]:
            name = Path(ref["path"]).name
            need(ref == {"path": str(root / name)} | book["members"][name], "EXACT_NEW9_NUMERIC_OUTPUT")
            native = str(int(name.split(".")[0]))
            need(native not in outputs, "DUPLICATE_NEW_NATIVE")
            outputs[native] = ref
        buckets[k] = (w, outputs, report["saved_bucket"])
    for k, (_, securities, _) in buckets.items():
        need({int(i) for i in securities} == {r["native"] for r in targets[k]["targets"]}
             and len(securities) * 107 == targets[k]["expected_keys"] and all(int(i) % 64 == k for i in securities),
             "EXACT_FROZEN_BUCKET_SECURITIES")
    need(sum(len(x[1]) for x in buckets.values()) == 2590, "EXACT_FIXED_ENDPOINT_DENOMINATOR")
    return scope, scope_ref, buckets, {"legacy55_inventory": old_ref, "new9_source_receipts": nine_ref, "formal64": latest}


def scan(bucket):
    O.guard()
    import pyarrow as pa
    import pyarrow.parquet as pq
    scope, scope_ref, windows, proof = metadata()
    window, members, commit = windows[bucket]
    axis = scope["date_axis"]
    cal = axis["calendar_pin"]
    all_inputs = [cal, window, *members.values()]
    O.ALLOWED_BODIES.update(Path(ref["path"]) for ref in all_inputs)
    calendar, _ = O.bytes_pin(Path(cal["path"]), cal)
    days = [r["session_date"] for r in DictReader(gzip.decompress(calendar).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    O.need(len(days) == 756 and days == sorted(set(days)) and days[-1] == O.ENDPOINT, "FROZEN_756_SESSIONS")
    dates = set(days)
    signal = datetime.fromisoformat(axis["signal_at"])
    config, = (r for r in scope["sources"] if r["source_id"] == prior.MCGD)
    O.need(config["components"] == ["outReal"] and config["prefix_sessions"] == len(days)
           and config["prefix_seed_date"] == O.PREFIX and config["parameters"] == {"optInTimePeriod": 14},
           "ORIGINAL_MCGD_ONLY")
    raw, _ = O.bytes_pin(Path(window["path"]), window)
    tab = pq.read_table(pa.BufferReader(raw), columns=["native_security_id", "date", "close", "field_issue_mask",
        "assumed_available_at", "original_row_group", "original_row_offset", "source_row_id"])
    observed = defaultdict(dict)
    for row in tab.to_pylist():
        date = row["date"].isoformat()
        if date in dates:
            native = str(row["native_security_id"])
            O.need(native in members and date not in observed[native], "EXACT_FROZEN_WINDOW_NATIVE_DATE")
            observed[native][date] = row
    results = []
    for native, ref in sorted(members.items(), key=lambda x: int(x[0])):
        window_rows = observed[native]
        eligible = {}
        exclusions = Counter()
        present_positive = []
        ordered = []
        for day in days:
            bar = window_rows.get(day)
            if bar is None:
                exclusions["missing_session"] += 1
                ordered.append("B54_REAL:ABSENT:" + native + ":" + day + ":close")
                continue
            ordered.append("B54_REAL:P:" + ":".join(str(bar[k]) for k in
                           ("original_row_group", "original_row_offset", "source_row_id")) + ":close")
            value = bar["close"]
            if value is None or not isfinite(value) or value <= 0:
                exclusions["nonpositive_or_nonfinite_close"] += 1
                continue
            present_positive.append(value)
            if bar["field_issue_mask"] is None or bar["field_issue_mask"] & 776:
                exclusions["close_quality_mask"] += 1
            elif bar["assumed_available_at"] is None or bar["assumed_available_at"] > signal:
                exclusions["declared_availability"] += 1
            else:
                eligible[day] = value
        data, _ = O.bytes_pin(Path(ref["path"]), ref)
        original, = (r for r in map(json.loads, gzip.decompress(data).splitlines()) if r["source_id"] == prior.MCGD)
        O.need(original["component_id"] == "outReal" and original["native_security_id"] == int(native)
               and original["period_id"] == O.ENDPOINT and original["origin"] == "REAL"
               and original["signal_available_at"] == axis["signal_at"]
               and original["actual_available_at"] is original["actual_published_at"] is None
               and original["prefix_bars"] == 756 and original["seed_identity"]["seed_date"] == O.PREFIX
               and all(original[k] == config[k] for k in ("parameters", "source_version", "route_id", "project_version")),
               "ORIGINAL_MCGD_ROW_SCOPE")
        lineage = original["dependency_locators"] == ordered
        O.need(lineage or original["status"] == "HELD", "ORIGINAL_MCGD_ROW_ORDERED_LOCATORS")
        value = original["raw"]
        status = original["status"]
        finite = type(value) in (int, float) and isfinite(value)
        O.need((status == "FINITE" and finite) or (status in ("SOURCE_NULL", "HELD") and value is None),
               "ORIGINAL_MCGD_NULL_OR_FINITE_STATE")
        lo, hi = (min(present_positive), max(present_positive)) if present_positive else (None, None)
        clear = (min(eligible.values()), max(eligible.values())) if eligible else None
        pref = ("COMPLETE_DECLARED_PREFIX" if len(eligible) == 756 else "NO_ELIGIBLE_CLOSE"
                if not eligible else "INCOMPLETE_DECLARED_PREFIX")
        flags = ["ORIGINAL_HELD"] if status == "HELD" else []
        if finite and pref != "COMPLETE_DECLARED_PREFIX":
            flags.append("FINITE_WITHOUT_FULL_DECLARED_PREFIX")
        if finite and value <= 0:
            flags.append("NONPOSITIVE_FINITE")
        if finite and lo is not None and (value < lo or value > hi):
            flags.append("BELOW_POSITIVE_CLOSE_RANGE" if value < lo else "ABOVE_POSITIVE_CLOSE_RANGE")
        ratio = None
        if finite and hi is not None:
            if value <= 0 or value > hi:
                ratio = abs(Decimal.from_float(value)) / Decimal.from_float(hi)
            elif value < lo:
                ratio = Decimal.from_float(lo) / Decimal.from_float(value)
        results.append({"bucket": bucket, "native": int(native), "original_status": status, "endpoint": O.ENDPOINT,
                        "value": value, "original_reason_codes": original["reason_codes"], "frozen_prefix": pref,
                        "stored_dates": len(window_rows), "positive_stored_closes": len(present_positive),
                        "eligible_closes": len(eligible), "prefix_exclusions": dict(exclusions),
                        "positive_stored_close_interval": [lo, hi] if lo is not None else None,
                        "eligible_close_interval": clear, "original_ordered_locators_match": lineage,
                        "diagnostic_flags": flags, "diagnostic_exceedance_ratio": str(ratio) if ratio is not None else None,
                        "output": ref})
    O.need(set(O.BODY_OPENS) == O.ALLOWED_BODIES and set(O.BODY_OPENS.values()) == {1}, "EXACT_OWNED_BODY_OPENS")
    return {"bucket": bucket, "rows": results, "window": window, "original_commit": commit, "scope": scope_ref,
            "proof": proof, "exact_owned_body_open_count": len(O.BODY_OPENS),
            "original_and_D74_body_opens": 0, "formal_credit": 0}


def now():
    return datetime.now(timezone.utc).isoformat()


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def finish(parent, directory):
    _, scope, windows, proof = metadata()
    rows, waits = [], []
    for n in range(64):
        home = directory / f"bucket_{n:02}"
        wait = read(home / "WAIT.json")
        launch = read(home / "LAUNCH.json")
        stdout = home / "stdout.json"
        waits.append(pin(home / "WAIT.json"))
        O.need(wait["pid"] == launch["pid"] and wait["bucket"] == launch["bucket"] == n
               and wait["native_exit"] == 0 and wait["stdout"] == pin(stdout), "ACTUAL_CHILD_OR_ERROR_PRESERVED")
        result = read(stdout)
        O.need(result["scope"] == scope and result["proof"] == proof and result["bucket"] == n
               and result["window"] == windows[n][0] and result["original_and_D74_body_opens"] == 0
               and result["exact_owned_body_open_count"] == len(windows[n][1]) + 2, "SCANNED_WINDOW_OR_PROVENANCE_DRIFT")
        rows.extend(result["rows"])
    O.need(len(rows) == len({r["native"] for r in rows}) == 2590, "EXACT_2590_COMPLETE_SUBPROCESS_OBSERVATIONS")
    outliers = [r for r in rows if r["diagnostic_flags"]]
    state = Counter(r["original_status"] for r in rows)
    prefix = Counter(r["frozen_prefix"] for r in rows)
    flags = Counter(flag for row in rows for flag in row["diagnostic_flags"])
    write(directory / "ALL_SECURITIES.json", rows)
    write(directory / "DIAGNOSTIC_FLAGS.json", outliers)
    finite = [r for r in rows if r["original_status"] == "FINITE"]
    supported = [r for r in outliers if r["diagnostic_exceedance_ratio"] is not None]
    result = {"status": "MCGD_FIXED_ENDPOINT_64_BUCKETS_2590_ACTUALLY_READ", "bucket_count": 64,
              "securities": len(rows), "states": state, "prefix_states": prefix, "flag_counts": flags,
              "flagged_securities": len(outliers), "lowest_finite_endpoint": min(finite, key=lambda r: r["value"]),
              "highest_finite_endpoint": max(finite, key=lambda r: r["value"]),
              "largest_absolute_finite_endpoint": max(finite, key=lambda r: abs(r["value"])),
              "largest_diagnostic_exceedance_ratio": max(supported, key=lambda r: Decimal(r["diagnostic_exceedance_ratio"]))
                   if supported else None,
              "actual_bucket_waits": waits, "all_securities": pin(directory / "ALL_SECURITIES.json"),
              "flagged_rows": pin(directory / "DIAGNOSTIC_FLAGS.json"), "parent": parent, "provenance": proof,
              "original_and_D74_body_opens": 0, "production_lock_opened": False, "formal_credit": 0}
    write(directory / "SUMMARY.json", result)
    return result


def all_buckets(directory):
    directory.mkdir()
    refs = pin(ENTRY)
    parent = {"pid": os.getpid(), "started_at": now(), "source": refs, "max_parallel": 2}
    write(directory / "START.json", parent)
    waiting = list(range(64))
    running, failures = {}, []
    while waiting or running:
        for n, (child, home) in list(running.items()):
            if child.poll() is not None:
                code = child.wait()
                write(home / "WAIT.json", {"source": "ACTUAL_PRIVATE_SUBPROCESS_WAIT", "bucket": n, "pid": child.pid,
                      "native_exit": code, "at": now(), "stdout": pin(home / "stdout.json"), "stderr": pin(home / "stderr.log")})
                if code:
                    failures.append(n)
                del running[n]
        pressure = subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                           text=True, timeout=5).strip()
        while waiting and len(running) < (2 if pressure == "1" else 1):
            n = waiting.pop(0)
            home = directory / f"bucket_{n:02}"
            home.mkdir()
            O.need(pin(ENTRY) == refs, "SCANNER_CODE_CHANGED")
            cmd = [sys.executable, "-I", "-B", str(ENTRY), "--bucket", str(n)]
            with (home / "stdout.json").open("xb") as out, (home / "stderr.log").open("xb") as err:
                child = subprocess.Popen(cmd, stdout=out, stderr=err)
            write(home / "LAUNCH.json", {"source": "ACTUAL_PRIVATE_LAUNCH", "bucket": n,
                                        "pid": child.pid, "argv": cmd, "at": now(), "source_code": refs})
            running[n] = child, home
        if running:
            time.sleep(.08)
    if failures:
        write(directory / "FAILURES.json", {"bucket_failures": failures, "parent": parent})
        return 1
    summary = finish(parent, directory)
    print(json.dumps({k: summary[k] for k in ("status", "states", "prefix_states", "flag_counts", "flagged_securities")},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--bucket", type=int, choices=range(64))
    cli.add_argument("--run", action="store_true")
    args = cli.parse_args()
    if args.bucket is not None:
        print(json.dumps(scan(args.bucket), ensure_ascii=False, indent=2, allow_nan=False))
    elif args.run:
        raise SystemExit(all_buckets(HERE / "scan-001"))
    else:
        O.guard()
        _, scope, rows, evidence = metadata()
        print(json.dumps({"scope": scope, "buckets": len(rows), "securities": sum(len(x[1]) for x in rows.values()),
                          "evidence": evidence}, ensure_ascii=False, indent=2))
