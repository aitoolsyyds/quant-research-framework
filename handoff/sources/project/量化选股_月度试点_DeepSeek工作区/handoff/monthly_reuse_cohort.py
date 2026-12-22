"""Revalidate an accepted monthly bucket against target clocks and raw prices."""

import argparse
from collections import Counter
from datetime import timedelta
import json
import math
from pathlib import Path
import struct
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory

from audit_monthly_legacy import (
    accepted, clock, early_wave_comparisons, inspect, inspect_early_bucket00, inspect_early_wave, read_rosters,
)
from monthly_jkp_first import ROOT, NATIVE, finite_price, independent_expectation, independent_osap, sha
from calculation527.catalog import registry
from quant_pilot import pilot_inputs


def revalidate(group, year, bucket):
    slot = f"month61.{bucket:02d}.{year}"
    rosters = {p: (ids, cutoff) for p, ids, cutoff in read_rosters(year)}
    plan_path = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json"
    specs = {sid: spec for sid, spec in json.loads(plan_path.read_text())["monthly48"].items()
             if spec["group"] == group}
    current = dict(registry())
    assert all(s["accepted_input_project_version"] == current[sid]["current_version"] for sid, s in specs.items())
    out = ROOT / "runs" / f"monthly-adopted-{group.lower()}-{year}-{bucket:02d}"
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert sha(out / "raw.jsonl") == receipt["raw_sha256"]
        assert sha(out / "unresolved.json") == receipt["unresolved_sha256"]
        return receipt
    old = {}

    def record(key, version, cause, clocks, bits, sampled):
        assert key not in old
        old[key] = (version["project_version"], cause, clocks, bits, sampled)

    if bucket == 0 and 2021 <= year <= 2024:
        legacy = inspect_early_bucket00(year, rosters, group, on_target=record)
    elif (bucket, year) in early_wave_comparisons():
        legacy = inspect_early_wave(bucket, year, rosters, group, on_target=record)
    else:
        evidence = accepted()[slot]
        legacy = inspect(bucket, year, evidence, rosters, group, on_target=record)
    assert len(old) + legacy["counts"].get("older_formula_version", 0) == legacy["prior_keys_present"]
    sessions = sorted(pilot_inputs.calendar())
    closes = {session.isoformat() for session in sessions}
    ends = {d.isoformat()[:7]: d for d in sessions if "1997-12" <= d.isoformat()[:7] <= f"{year}-12"}
    endpoint = {d: month for month, d in ends.items()}
    delivery = pilot_inputs.delivery_index(sessions, pilot_inputs.calendar())
    targets = sorted({key[1] for key in old})
    projection = pilot_inputs.projection()
    frame = pilot_inputs.read_projection_rows([projection[n] for n in targets], min(ends.values()), max(ends.values()))
    assert not frame.duplicated(["permaticker", "date"]).any()
    first = frame.groupby("permaticker")["date"].min().to_dict()
    prices = {(r.permaticker, endpoint[r.date]): finite_price(r.closeadj)
              for r in frame.itertuples() if r.date in endpoint}
    target_keys = {(p, n, source) for p, (ids, _) in rosters.items()
                   for n in ids if n % 64 == bucket for source in specs}
    assert old.keys() <= target_keys and len(target_keys) == legacy["target_keys"]
    counts = Counter()
    unresolved, verified = [], []
    by_stock_month = {}
    for p, native, sid in sorted(target_keys):
        key = p, native, sid
        identity = {"period": p, "security_id": f"SHARADAR:{native}", "source_id": sid, "component_id": "raw"}
        if key not in old:
            unresolved.append({**identity, "reason": "NO_CURRENT_OLD_KEY"})
            continue
        version, cause, clocks, bits, sampled = old[key]
        month = f"{str(p)[:4]}-{str(p)[4:]}"
        cutoff = rosters[p][1]
        assert delivery[ends[month]] == cutoff
        detail = {**identity, "project_version": version, "cutoff": cutoff.isoformat(),
                  "original_signal_at": clocks["signal_available_at"], "state": cause["status"],
                  "reason": cause["reason"], "latest_input_available_at": clocks["latest_input_available_at"]}
        latest = clock(clocks["latest_input_available_at"]) if clocks["latest_input_available_at"] else None
        old_clock = clock(clocks["signal_available_at"])
        if (old_clock != cutoff + timedelta(seconds=1) or clocks["observation_endpoint"] != ends[month].isoformat()
                or old_clock.isoformat()[:10] not in closes or (latest is not None and latest > cutoff)
                or clocks["actual_available_at"] is not None or clocks["actual_published_at"] is not None):
            unresolved.append({**detail, "unresolved": "CLOCK_OR_SOURCE_BOUNDARY"})
            continue
        if cause["status"] == "FINITE" and latest is None:
            unresolved.append({**detail, "unresolved": "MISSING_FINITE_INPUT_CLOCK"})
            continue
        params = specs[sid]["parameters"]
        observed = None if bits is None else struct.unpack(">d", bits.to_bytes(8, "big"))[0]
        if sampled and cause["status"] == "FINITE":
            method = "PREEXISTING_INDEPENDENT_SAMPLE"
        else:
            method = "INDEPENDENT_ENDPOINT_RATIOS_AND_STATE"
            if (p, native) not in by_stock_month:
                origin = first[native].isoformat()[:7] if native in first else month
                by_stock_month[p, native] = [prices.get((native, m)) for m in ends if origin <= m <= month]
            ordered = by_stock_month[p, native]
            expected = (independent_expectation if group == "JKP31" else independent_osap)(ordered, params)
            state_or_reason = independent_state(group, ordered, params, expected)
            if (state_or_reason != (cause["status"], cause["reason"])
                    or (observed is None) != (expected is None)
                    or (observed is not None and not math.isclose(observed, float(expected), rel_tol=1e-11, abs_tol=1e-12))):
                unresolved.append({**detail, "unresolved": "INDEPENDENT_VALUE_OR_STATE_DIFFERENCE",
                                   "expected_state": state_or_reason[0], "expected_reason": state_or_reason[1]})
                continue
        verified.append({**detail, "raw": observed, "raw_bits": bits, "method": method})
        counts.update([method, cause["status"]])
    assert len(verified) + len(unresolved) == len(target_keys)
    with TemporaryDirectory(dir=out.parent, prefix=".monthly-adopt-") as temp:
        stage = Path(temp) / "result"
        stage.mkdir()
        with (stage / "raw.jsonl").open("w") as stream:
            for row in verified:
                stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        (stage / "unresolved.json").write_text(json.dumps(unresolved, ensure_ascii=False, indent=2) + "\n")
        receipt = {"slot": slot, "group": group, "target_keys": len(target_keys), "adopted_keys": len(verified),
                   "unresolved_keys": len(unresolved), "counts": dict(counts), "prior_evidence": legacy,
                   "release": "next-session-close archive diagnostic only", "plan_sha256": sha(plan_path),
                   "raw_sha256": sha(stage / "raw.jsonl"), "unresolved_sha256": sha(stage / "unresolved.json")}
        receipt["unresolved_reasons"] = dict(Counter(r.get("unresolved", r["reason"]) for r in unresolved))
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(out)
    return receipt


def independent_state(group, ordered, parameters, expected):
    if expected is not None:
        return "FINITE", "VALID"
    if group == "JKP31":
        if len(ordered) < parameters["minimum_count"]:
            return "SOURCE_NULL", "INSUFFICIENT_MONTH_COUNT"
    elif min(parameters["lags"]) >= len(ordered):
        if parameters["MR_all_original_missing_guard"]:
            return "SOURCE_NULL", "ALL_ORIGINAL_LAGS_MISSING"
        if parameters["kind"] == "MEAN_SKIP_STRUCTURAL_MISSING":
            return "SOURCE_NULL", "ALL_LAGS_STRUCTURALLY_MISSING"
        return "SOURCE_NULL", "MISSING_REQUIRED_LAGS"
    return "HELD", "UNRESOLVED_REQUIRED_RETURN"


def revalidate_accepted(group, early=False):
    events = (f"month61.{b:02d}.{y}" for b, y in early_wave_comparisons()) if early else accepted()
    summaries, failures = {}, {}
    totals, counts = Counter(), Counter()
    for slot in sorted(events):
        _, bucket, year = slot.split(".")
        if not 2021 <= int(year) <= 2025:
            continue
        if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
            failures[slot] = "memory pressure above normal"
            break
        try:
            record = revalidate(group, int(year), int(bucket))
        except (AssertionError, KeyError, OSError, ValueError) as error:
            failures[slot] = f"{type(error).__name__}: {error}"
            continue
        receipt_path = ROOT / "runs" / f"monthly-adopted-{group.lower()}-{year}-{bucket}/receipt.json"
        summaries[slot] = {"receipt": str(receipt_path.relative_to(ROOT)), "sha256": sha(receipt_path)}
        totals.update({k: record[k] for k in ("target_keys", "adopted_keys", "unresolved_keys")})
        counts.update(record["counts"])
    result = {"group": group, "units_reconciled": len(summaries), "totals": dict(totals),
              "counts": dict(counts), "units": summaries, "failures": failures}
    label = "早期原值采用对账" if early else "旧原值采用对账"
    path = ROOT / "handoff" / f"{group}{label}_2021-2025.json"
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    Path(stream.name).replace(path)
    print({k: result[k] for k in ("group", "units_reconciled", "totals", "counts")}, flush=True)
    return int(bool(failures))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", required=True, choices=("JKP31", "OSAP16"))
    parser.add_argument("--year", type=int, default=2025, choices=range(2021, 2026))
    parser.add_argument("--bucket", type=int, default=34, choices=range(64))
    parser.add_argument("--all-accepted", action="store_true")
    parser.add_argument("--early-wave", action="store_true")
    args = parser.parse_args()
    if args.all_accepted or args.early_wave:
        raise SystemExit(revalidate_accepted(args.group, args.early_wave))
    result = revalidate(args.group, args.year, args.bucket)
    print({k: result[k] for k in ("slot", "group", "target_keys", "adopted_keys", "unresolved_keys", "unresolved_reasons", "counts")})
