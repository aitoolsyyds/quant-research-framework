"""Calculate or reuse the two frozen monthly nominal-price factors."""

import argparse
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal, localcontext
import json
import math
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from audit_monthly_legacy import accepted, clock, early_wave_comparisons, inspect, inspect_early_bucket00, inspect_early_wave
from calculation527.catalog import NATIVE, registry
from cross_reference_audit import month_roster
from fiscal_independent_202503 import checked
from monthly_jkp_first import ROOT, sha
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import load_module


SOURCES = ("JKP153:prc", "OSAP:2026.10:Price")
BRIDGE = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45"
MISSING_OLD = "AUTHORITATIVE_OLDER_RECEIPT_REQUIRED"


def endpoint_rows(rosters, ends):
    dates = sorted(ends.values())
    candidates = {}
    for ids, _ in rosters.values():
        for n in ids:
            candidates.setdefault(n % 64, set()).add(n)
    store = pilot_inputs.daily_store()
    files = {}
    result = {}
    for bucket, natives in sorted(candidates.items()):
        path = store / f"bucket_{bucket:02d}.parquet"
        st = path.stat()
        table = pq.read_table(path, use_threads=False, filters=[("permaticker", "in", sorted(natives)),
                                                                 ("date", "in", dates)],
                              columns=["permaticker", "date", "closeunadj", "field_issue_mask",
                                       "source_row_id", "bar_close_at", "available_at"])
        for row in table.to_pylist():
            key = row["permaticker"], row["date"]
            assert key not in result and row["source_row_id"] >= 0
            result[key] = row
        final = path.stat()
        assert (st.st_size, st.st_mtime_ns) == (final.st_size, final.st_mtime_ns)
        files[str(bucket)] = {"path": str(path), "mtime_ns": final.st_mtime_ns, "bytes": final.st_size}
    return result, {"store_manifest_sha256": sha(store / "manifest.json"), "read_partitions": files}


def yearscope(year):
    rosters = {f"{year}{m:02d}": month_roster(f"{year}{m:02d}") for m in range(1, 13)}
    raw = pilot_inputs.calendar()
    calendar = {date.fromisoformat(str(k)): v for k, v in raw.items()}
    sessions = sorted(calendar)
    ends = {day.strftime("%Y%m"): day for day in sessions if day.year == year}
    delivery = pilot_inputs.delivery_index(sessions, calendar)
    cutoffs = {period: delivery[endpoint] for period, endpoint in ends.items()}
    for period, cutoff in cutoffs.items():
        path = ROOT / "runs" / f"pilot6-{period}-delayed-v1/receipt.json"
        assert clock(json.loads(path.read_text())["cutoff"]) == cutoff
    return rosters, ends, cutoffs, calendar


def legacy_rows(year, rosters, cutoffs, selected_buckets=None, group="NOMINAL2"):
    scope = ROOT.parent / "因子研究与量化选股/V1.2全量验收/remaining_scopes_current.json"
    unsigned = {bucket for bucket, _ in json.loads(scope.read_text())["axes"]["month"]["missing"][str(year)]}
    prepared = accepted()
    previous, evidence = {}, {}
    index = {int(p): (set(ids), cutoffs[p]) for p, (ids, _) in rosters.items()}

    def record(key, version, cause, clocks, bits, sampled):
        assert key not in previous
        previous[key] = (version if group == "MARKET7" else version["project_version"], cause, clocks, bits, sampled)

    for bucket in range(64) if selected_buckets is None else sorted(selected_buckets):
        key = f"month61.{bucket:02d}.{year}"
        if key in prepared:
            evidence[bucket] = inspect(bucket, year, prepared[key], index, group, on_target=record)
        elif year <= 2024 and bucket == 0:
            evidence[bucket] = inspect_early_bucket00(year, index, group, on_target=record)
        elif (bucket, year) in early_wave_comparisons():
            evidence[bucket] = inspect_early_wave(bucket, year, index, group, on_target=record)
    assert not unsigned.intersection(evidence)
    return unsigned, previous, evidence, sha(scope)


def opened_early_gaps(year, final_wave=False):
    main = ROOT / "runs" / f"monthly-nominal2-{year}"
    receipt = json.loads((main / "receipt.json").read_text())
    directories = [main]
    for r in receipt.get("prior_period_receipts", {}).values():
        p = ROOT / r["receipt"]
        assert sha(p) == r["sha256"]
        directories.append(p.parent)
    pairs, prior = set(), {}
    allowed = {b for b, y in early_wave_comparisons() if y == year}
    final_buckets = {8, 35, 44} | ({0} if year == 2025 else set())
    if final_wave:
        allowed &= final_buckets
    else:
        allowed -= final_buckets
        if year <= 2024:
            allowed.add(0)
    for directory in directories:
        p = directory / "receipt.json"
        r = json.loads(p.read_text())
        issues = directory / "issues.json"
        assert sha(issues) == r["issues_sha256"] and sha(directory / "raw.jsonl") == r["raw_sha256"]
        prior[str(p.relative_to(ROOT))] = sha(p)
        for row in json.loads(issues.read_text()):
            native = int(row["security_id"].split(":")[1])
            if row["issue"] == MISSING_OLD and native % 64 in allowed:
                key = row["period_id"], native, row["source_id"]
                assert key not in pairs
                pairs.add(key)
    return pairs, prior


def run_year(year, single=None, early_only=False, final_wave=False):
    all_rosters, all_ends, all_cutoffs, calendar = yearscope(year)
    rosters = all_rosters.copy() if single is None else {single: all_rosters[single]}
    prior_periods = {}
    if single is None and not early_only:
        for period in all_rosters:
            base = ROOT / "runs" / f"monthly-nominal2-{period}"
            p = base / "receipt.json"
            if p.exists():
                receipt = json.loads(p.read_text())
                assert receipt["roster_sha256"] == {period: all_rosters[period][1]}
                assert receipt["raw_sha256"] == sha(base / "raw.jsonl")
                assert receipt["issues_sha256"] == sha(base / "issues.json")
                prior_periods[period] = {"receipt": str(p.relative_to(ROOT)), "sha256": sha(p),
                                         "verified_keys": receipt["verified_keys"],
                                         "unresolved_keys": receipt["unresolved_keys"]}
                del rosters[period]
    repairs, repair_pins = None, {}
    if early_only:
        repairs, repair_pins = opened_early_gaps(year, final_wave)
        interest = {}
        for period, native, _ in repairs:
            interest.setdefault(period, set()).add(native)
        assert all(ids <= set(all_rosters[p][0]) for p, ids in interest.items())
        rosters = {p: (sorted(ids), all_rosters[p][1]) for p, ids in interest.items()}
    ends = {p: all_ends[p] for p in rosters}
    cutoffs = {p: all_cutoffs[p] for p in rosters}
    suffix = f"early-final-{year}" if final_wave else f"early-{year}" if early_only else single or year
    out = ROOT / "runs" / f"monthly-nominal2-{suffix}"
    if out.exists():
        old = json.loads((out / "receipt.json").read_text())
        assert old["roster_sha256"] == {p: data[1] for p, data in rosters.items()}
        assert old.get("prior_period_receipts", {}) == prior_periods
        assert old.get("accepted_gap_receipt_pins", {}) == repair_pins
        assert old["raw_sha256"] == sha(out / "raw.jsonl") and old["issues_sha256"] == sha(out / "issues.json")
        return old
    selected_buckets = None if repairs is None else {native % 64 for _, native, _ in repairs}
    unsigned, old, proof, original_scope = legacy_rows(year, rosters, cutoffs, selected_buckets)
    quotes, source = endpoint_rows(rosters, ends)
    pins = {Path(r["path"]).name: r for r in json.loads((BRIDGE / "delivery_manifest.json").read_text())["files"]}
    native = load_module("_workspace_nominal_market", checked(pins["bridge.py"]))
    engine = native.Engine()
    engine.test_only = False
    versions = {sid: r["current_version"] for sid, r in registry() if sid in SOURCES}
    assert versions == {sid: native.PLAN["economic8"][sid]["project_version"] for sid in SOURCES}
    states, methods, issues = Counter(), Counter(), []
    with TemporaryDirectory(dir=out.parent, prefix=".monthly-nominal2-") as scratch, localcontext() as decimal:
        decimal.prec = 70
        stage = Path(scratch) / "result"
        stage.mkdir()
        row_path = stage / "raw.jsonl"
        with row_path.open("w") as stream:
            for period, (ids, _) in sorted(rosters.items()):
                end = ends[period]
                cutoff = cutoffs[period]
                bar = calendar[end][1]
                native.PLAN.update(period=period, signal=cutoff.isoformat(), month=end.strftime("%Y-%m"), long_id=None)
                engine.cal = [end.isoformat()]
                for n in ids:
                    security = f"SHARADAR:{n}"
                    raw = quotes.get((n, end))
                    if raw:
                        assert raw["bar_close_at"] == bar and raw["available_at"] == cutoff
                    price = raw["closeunadj"] if raw else None
                    mask = raw["field_issue_mask"] if raw else None
                    quality = bool(raw and price is not None and math.isfinite(price) and price > 0 and not mask & 832)
                    typed = {"source_observation_present": bool(raw), "closeunadj": price,
                             "native_key_state": "EXACT_SNAPSHOT_JOIN" if raw else None,
                             "closeunadj_purpose_quality_ready": quality, "field_issue_mask": mask,
                             "assumed_available_at": cutoff.isoformat(),
                             "_locator": f"COMPLETE_SOURCE_ROW:{raw['source_row_id']}" if raw else "KNOWN_ABSENT"}
                    engine.daily = {security: [typed]}
                    engine.rowlookup = {(security, end.isoformat()): typed}
                    for sid in SOURCES:
                        if repairs is not None and (period, n, sid) not in repairs:
                            continue
                        identity = {"period_id": period, "security_id": security, "source_id": sid, "component_id": "raw"}
                        prior = old.get((int(period), n, sid))
                        if n % 64 not in unsigned and n % 64 not in proof:
                            issues.append({**identity, "issue": MISSING_OLD})
                            continue
                        expected = None
                        if quality:
                            expected = float(Decimal.from_float(price).ln()) if sid.endswith(":Price") else abs(price)
                        state = "FINITE" if quality else "HELD" if raw else "SOURCE_NULL"
                        if prior is None:
                            result = engine.calculate(sid, n)
                            observed, actual_state = result["raw"], result["status"]
                            method = "CURRENT_KERNEL_ON_UNSIGNED_OR_MISSING_OLD_KEY"
                            assert result["project_version"] == versions[sid] and result["latest_input_available_at"] == cutoff.isoformat()
                            original_signal = None
                        else:
                            version, cause, timing, bits, sampled = prior
                            assert version == versions[sid]
                            actual_state = cause["status"]
                            observed = struct.unpack(">d", bits.to_bytes(8, "big"))[0] if bits is not None else None
                            original_signal = timing["signal_available_at"]
                            last = timing["latest_input_available_at"]
                            if (clock(original_signal) != cutoff + timedelta(seconds=1)
                                    or timing["observation_endpoint"] != end.isoformat() or (last and clock(last) > cutoff)):
                                issues.append({**identity, "issue": "OLD_CLOCK_OR_ENDPOINT_MISMATCH"})
                                continue
                            if timing["actual_available_at"] is not None or timing["actual_published_at"] is not None:
                                issues.append({**identity, "issue": "OLD_ACTUAL_CLOCK_CLAIM"})
                                continue
                            method = "EXISTING_VALUE_PRESCRIPTED_SAMPLE" if sampled else "EXISTING_VALUE_CURRENT_ENDPOINT_CHECK"
                        if (actual_state != state or (observed is None) != (expected is None)
                                or (observed is not None and not math.isclose(observed, expected, rel_tol=1e-12, abs_tol=1e-12))):
                            issues.append({**identity, "issue": "INDEPENDENT_VALUE_OR_STATE_MISMATCH",
                                           "current_state": state, "observed_state": actual_state})
                            continue
                        methods[method] += 1
                        states[state] += 1
                        stream.write(json.dumps({**identity, "raw": observed, "state": state, "method": method,
                                                 "archive_cutoff": cutoff.isoformat(), "observation_endpoint": end.isoformat(),
                                                 "source_row_id": None if raw is None else raw["source_row_id"],
                                                 "original_signal_at": original_signal, "project_version": versions[sid]},
                                                ensure_ascii=False, allow_nan=False) + "\n")
        target = len(repairs) if repairs is not None else len(rosters) * 400 * 2
        assert methods.total() == states.total() == target - len(issues)
        issue_path = stage / "issues.json"
        issue_path.write_text(json.dumps(issues, ensure_ascii=False, indent=2) + "\n")
        receipt = {"year": year, "periods": sorted(rosters), "target_keys": target, "verified_keys": states.total(),
                   "unresolved_keys": len(issues), "states": dict(states), "methods": dict(methods),
                   "issues": dict(Counter(r["issue"] for r in issues)), "sources": source,
                   "old_proof": proof, "roster_sha256": {p: data[1] for p, data in rosters.items()},
                   "old_axis_sha256": original_scope, "raw_sha256": sha(row_path), "issues_sha256": sha(issue_path),
                   "prior_period_receipts": prior_periods,
                   "accepted_gap_receipt_pins": repair_pins,
                   "bridge": pins["bridge.py"], "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, choices=range(2021, 2026), default=2025)
    parser.add_argument("--period")
    repairs = parser.add_mutually_exclusive_group()
    repairs.add_argument("--early-repair", action="store_true")
    repairs.add_argument("--final-early-repair", action="store_true")
    args = parser.parse_args()
    repairing = args.early_repair or args.final_early_repair
    if repairing and args.period:
        parser.error("early repair uses all recorded months in the selected year")
    result = run_year(args.year, args.period, repairing, args.final_early_repair)
    print({k: result[k] for k in ("periods", "target_keys", "verified_keys", "unresolved_keys", "methods", "issues")})
