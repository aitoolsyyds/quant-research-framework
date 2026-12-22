"""Evaluate frozen JKP31 and OSAP16 monthly index returns on uncovered archive keys."""
import argparse
from collections import Counter
import csv
from fractions import Fraction
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from calculation527.catalog import NATIVE, registry
from quant_pilot import pilot_inputs as inputs

SOURCES = ["JKP-EXT251:ret_2_0", "JKP-EXT251:ret_12_0", "JKP-EXT251:ret_18_1"]
PILOT = ROOT / "runs" / "monthly-jkp-first-202501"


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def finite_price(value):
    if value is None:
        return None
    result = float(value)
    return result if math.isfinite(result) and result > 0 else None


def independent_expectation(ordered, spec):
    t = len(ordered) - 1
    if len(ordered) < spec["minimum_count"]:
        return None
    if spec["kind"] != "RET_RI_RATIO":
        annual = set(spec["annual_lags"])
        full = spec["all_lags"]
        needed = sorted(annual) if spec["part"] == "an" else full
        selected = sorted(annual) if spec["part"] == "an" else [lag for lag in full if lag not in annual]
        changes = {}
        for lag in needed:
            k = t - lag
            if k <= 0 or ordered[k] is None or ordered[k - 1] is None:
                return None
            changes[lag] = Fraction.from_float(ordered[k]) / Fraction.from_float(ordered[k - 1]) - 1
        return sum((changes[lag] for lag in selected), Fraction(0)) / len(selected)
    i, j = spec["i"], spec["j"]
    # All consecutive input endpoints used by the return sequence must exist.
    window = ordered[t - j:t - i + 1]
    if any(p is None for p in window):
        return None
    return Fraction.from_float(window[-1]) / Fraction.from_float(window[0]) - 1


def independent_osap(ordered, spec):
    """Direct exact ratios, preserving missing recent inputs and structural early lags."""
    t = len(ordered) - 1
    positions = [t - lag for lag in spec["lags"]]
    values = []
    for k in positions:
        if k < 0:
            continue
        if k == 0 or ordered[k] is None or ordered[k - 1] is None:
            return None
        values.append(Fraction.from_float(ordered[k]) / Fraction.from_float(ordered[k - 1]))
    if spec["kind"] == "MEAN_SKIP_STRUCTURAL_MISSING":
        return sum(values, Fraction(0)) / len(values) - 1 if values else None
    if len(values) != len(positions):
        return None
    return math.prod(values) - 1


def run_month(period, pilot=False, long_pilot=False, full_jkp=False, osap_pilot=False, full_osap=False,
              accepted_gap=None):
    gap_keys, gap_hash = None, None
    if accepted_gap is not None:
        accepted_gap = accepted_gap.resolve()
        assert accepted_gap.is_relative_to(ROOT / "runs") and accepted_gap.name == "receipt.json"
        prior_reuse = json.loads(accepted_gap.read_text())
        assert prior_reuse["group"] in {"JKP31", "OSAP16"}
        full_osap = prior_reuse["group"] == "OSAP16"
        full_jkp = not full_osap
        unresolved = accepted_gap.with_name("unresolved.json")
        gap_hash = sha(unresolved)
        assert gap_hash == prior_reuse["unresolved_sha256"]
        missing_rows = [row for row in json.loads(unresolved.read_text())
                        if row["period"] == int(period.replace("-", "")) and row["reason"] == "NO_CURRENT_OLD_KEY"]
        gap_keys = {(row["source_id"], int(row["security_id"].split(":")[1])) for row in missing_rows}
        assert gap_keys and len(gap_keys) == len(missing_rows)
    osap = osap_pilot or full_osap
    osap_checkpoint = ROOT / "runs" / "monthly-osap16-pilot-202501"
    out = (osap_checkpoint if osap_pilot else
           ROOT / "runs" / f"monthly-osap-all16-{period.replace('-', '')}" if full_osap else
           ROOT / "runs" / f"monthly-jkp-all31-{period.replace('-', '')}" if full_jkp else
           ROOT / "runs" / "monthly-jkp-long-pilot-202501" if long_pilot else PILOT if pilot
           else ROOT / "runs" / f"monthly-jkp-missing-{period.replace('-', '')}")
    if accepted_gap is not None:
        out = ROOT / "runs" / f"{accepted_gap.parent.name}-gap-{period.replace('-', '')}"
    prior = ROOT / "runs" / f"pilot6-{period.replace('-', '')}-delayed-v1"
    with (prior / "raw_factors.csv").open(newline="") as f:
        ids = sorted({int(row["security_id"].split(":")[1]) for row in csv.DictReader(f)})
    original = ROOT.parent / "因子研究与量化选股"
    scope = original / "V1.2全量验收/remaining_scopes_current.json"
    current = original / "中控/新中控接手_2026-12-01/阶段进度百分比_当前.json"
    axis = json.loads(scope.read_text())["axes"]["month"]
    live = json.loads(current.read_text())["MONTH61_formal_axis_current"]
    assert axis["accepted_units"] == live["accepted_bucket_years"]
    missing = {bucket for bucket, _ in axis["missing"][period[:4]]}
    assert len(ids) == 400
    selected = [i for i in ids if i % 64 in missing]
    reused_pilot = set()
    if gap_keys is not None:
        selected = sorted({native for _, native in gap_keys})
        assert set(selected) <= set(ids)
    elif pilot or long_pilot or osap_pilot:
        selected = selected[:20]
        assert len(selected) == 20
    elif period == "2025-01" and not full_jkp and not full_osap:
        prior_pilot = json.loads((PILOT / "receipt.json").read_text())
        assert prior_pilot["old_scope_index_sha256"] == sha(scope)
        assert prior_pilot["roster_sha256"] == sha(prior / "raw_factors.csv")
        assert prior_pilot["output_sha256"] == sha(PILOT / "raw.csv")
        with (PILOT / "raw.csv").open(newline="") as stream:
            reused_pilot = {int(row["security_id"].split(":")[1]) for row in csv.DictReader(stream)}
        assert reused_pilot <= set(selected)
        selected = [i for i in selected if i not in reused_pilot]
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert sha(out / "raw.csv") == receipt["output_sha256"]
        assert receipt["old_scope_index_sha256"] == sha(scope)
        assert receipt["roster_sha256"] == sha(prior / "raw_factors.csv")
        assert receipt.get("accepted_gap_sha256") == gap_hash
        print({"reused": True, "keys": receipt["keys"]})
        return

    plan_path = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json"
    plan = json.loads(plan_path.read_text())
    all_jkp = [s for s, spec in plan["monthly48"].items() if spec["group"] == "JKP31"]
    assert len(all_jkp) == 31
    if osap:
        next_sources = [s for s, spec in plan["monthly48"].items() if spec["group"] == "OSAP16"]
        assert len(next_sources) == 16
    else:
        next_sources = all_jkp if full_jkp else [s for s in all_jkp if s not in SOURCES] if long_pilot else SOURCES
    specs = {s: plan["monthly48"][s] for s in next_sources}
    if gap_keys is not None:
        assert {sid for sid, _ in gap_keys} <= specs.keys()
    frozen = dict(registry())
    assert all(spec["accepted_input_project_version"] == frozen[s]["current_version"]
               for s, spec in specs.items())
    pin = next(iter(specs.values()))["kernel"]
    kernel_path = Path(pin["path"])
    assert all(specs[s]["kernel"] == pin for s in next_sources)
    assert kernel_path.stat().st_size == pin["bytes"] and sha(kernel_path) == pin["sha256"]
    mod_spec = importlib.util.spec_from_file_location("native_jkp_monthly", kernel_path)
    module = importlib.util.module_from_spec(mod_spec)
    mod_spec.loader.exec_module(module)

    calendar = inputs.calendar()
    sessions = sorted(calendar)
    first_month = "1997-12" if long_pilot or full_jkp or osap else "2018-01"
    ends = {d.isoformat()[:7]: d for d in sessions if first_month <= d.isoformat()[:7] <= period}
    end = ends[period]
    delivery = inputs.delivery_index(sessions, calendar)
    cutoff = delivery[end]
    assert cutoff.isoformat() == json.loads((prior / "receipt.json").read_text())["cutoff"]
    reuse_keys, reused_receipts = set(), {}
    history = []
    if full_jkp:
        history = [ROOT / "runs" / f"monthly-jkp-missing-{period.replace('-', '')}"]
        if period == "2025-01":
            history += [PILOT, ROOT / "runs" / "monthly-jkp-long-pilot-202501"]
    if full_osap and period == "2025-01":
        history = [osap_checkpoint]
    if gap_keys is not None:
        history = []
    for folder in history:
        if not (folder / "receipt.json").is_file():
            continue
        r = json.loads((folder / "receipt.json").read_text())
        assert r["cutoff"] == cutoff.isoformat() and r["arithmetic_match"] == r["keys"]
        assert r["output_sha256"] == sha(folder / "raw.csv")
        assert r["old_scope_index_sha256"] == sha(scope) and r["roster_sha256"] == sha(prior / "raw_factors.csv")
        reused_receipts[folder.name] = r["output_sha256"]
        with (folder / "raw.csv").open() as stream:
            for row in csv.DictReader(stream):
                sid = row["source_id"]
                assert row["project_version"] == specs[sid]["accepted_input_project_version"]
                key = (sid, int(row["security_id"].split(":")[1]))
                assert key not in reuse_keys and key[1] in selected
                reuse_keys.add(key)
    projection = inputs.projection()
    frame = inputs.read_projection_rows([projection[i] for i in selected], min(ends.values()), end)
    assert not frame.duplicated(["permaticker", "date"]).any()
    endpoint_lookup = {d: m for m, d in ends.items()}
    prices = {(row.permaticker, endpoint_lookup[row.date]): finite_price(row.closeadj)
              for row in frame.itertuples() if row.date in endpoint_lookup and delivery[row.date] <= cutoff}
    observed = frame.groupby("permaticker")["date"].min().to_dict()
    results = []
    for security in selected:
        origin = observed[security].isoformat()[:7] if security in observed else period
        months = [m for m in ends if m >= origin]
        ordered = [prices.get((security, m)) for m in months]
        returns = [{"month": m, "ret": price / prev - 1 if prev and price else None}
                   for m, price, prev in zip(months, ordered, [None] + ordered[:-1], strict=True)]
        for source_id, spec in specs.items():
            if (source_id, security) in reuse_keys:
                continue
            if gap_keys is not None and (source_id, security) not in gap_keys:
                continue
            params = spec["parameters"]
            got = module.calculate(returns, params)
            ref = independent_osap(ordered, params) if osap else independent_expectation(ordered, params)
            value = got["raw"]
            assert (value is None and ref is None) or (value is not None and ref is not None
                    and math.isclose(value, float(ref), rel_tol=1e-11, abs_tol=1e-12))
            results.append({"source_id": source_id, "security_id": f"SHARADAR:{security}",
                            "component_id": "raw", "period": period, "cutoff": cutoff.isoformat(),
                            "project_version": spec["accepted_input_project_version"],
                            "raw": value, "state": "FINITE" if value is not None else "MISSING_OR_HELD",
                            "reason": got["status"]})
    assert len(results) == len({(r["source_id"],r["security_id"]) for r in results})
    assert len(results) + len(reuse_keys) == (len(gap_keys) if gap_keys is not None else len(selected) * len(specs))
    with TemporaryDirectory(dir=out.parent, prefix=".monthly-jkp-") as scratch:
        stage = Path(scratch) / "results"
        stage.mkdir()
        with (stage / "raw.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=results[0])
            writer.writeheader()
            writer.writerows(results)
        receipt = {"keys": len(results), "statuses": dict(Counter(r["state"] for r in results)),
                   "period": period, "target_subset": "stocks in formally missing bucket-years",
                   "computed_securities": len(selected), "excluded_reused_pilot_securities": len(reused_pilot),
                   "reused_keys": len(reuse_keys), "reused_receipts": reused_receipts,
                   "cutoff": cutoff.isoformat(), "historical_first_input_session": min(ends.values()).isoformat(),
                   "source_pin": pin, "plan_sha256": sha(plan_path), "roster_sha256": sha(prior/"raw_factors.csv"),
                   "old_scope_index_sha256": sha(scope), "output_sha256": sha(stage/"raw.csv"),
                   "arithmetic_match": len(results), "release": "archive diagnostic only"}
        if gap_hash is not None:
            receipt["target_subset"] = "missing current keys in independently checked legacy buckets"
            receipt["accepted_gap_sha256"] = gap_hash
        (stage / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        stage.rename(out)
    print(json.dumps({k:receipt[k] for k in ("keys","statuses","period","arithmetic_match")}), flush=True)


def fill_adoption_gaps():
    for receipt in sorted((ROOT / "runs").glob("monthly-adopted-*/receipt.json")):
        unresolved = receipt.with_name("unresolved.json")
        if not unresolved.exists():
            continue
        assert sha(unresolved) == json.loads(receipt.read_text())["unresolved_sha256"]
        missing = {str(row["period"]) for row in json.loads(unresolved.read_text())
                   if row["reason"] == "NO_CURRENT_OLD_KEY"}
        for period in sorted(missing):
            level = int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"]))
            if level > 1:
                raise SystemExit(f"Resume monthly gaps when memory pressure returns to normal ({period})")
            run_month(f"{period[:4]}-{period[4:]}", accepted_gap=receipt)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--semester-2025", action="store_true")
    modes.add_argument("--long-pilot", action="store_true")
    modes.add_argument("--full-jkp-2025", action="store_true")
    modes.add_argument("--full-jkp-2021-2024", action="store_true")
    modes.add_argument("--osap-pilot", action="store_true")
    modes.add_argument("--full-osap16", action="store_true")
    modes.add_argument("--accepted-gap", type=Path)
    modes.add_argument("--complete-adoption-gaps", action="store_true")
    parser.add_argument("--period")
    args = parser.parse_args()
    if args.complete_adoption_gaps:
        fill_adoption_gaps()
    elif args.accepted_gap:
        if not args.period:
            parser.error("--accepted-gap requires --period YYYY-MM")
        run_month(args.period, accepted_gap=args.accepted_gap)
    elif args.semester_2025:
        for month in range(1, 7):
            run_month(f"2025-{month:02d}")
    elif args.long_pilot:
        run_month("2025-01", long_pilot=True)
    elif args.osap_pilot:
        run_month("2025-01", osap_pilot=True)
    elif args.full_jkp_2025 or args.full_jkp_2021_2024 or args.full_osap16:
        years = [2025] if args.full_jkp_2025 else range(2021, 2026 if args.full_osap16 else 2025)
        for year in years:
            for month in range(1, 13):
                period = f"{year}-{month:02d}"
                level = int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"]))
                if level > 1:
                    raise SystemExit(f"Resume monthly path once memory pressure returns to normal ({period})")
                run_month(period, full_jkp=not args.full_osap16, full_osap=args.full_osap16)
    else:
        run_month("2025-01", pilot=True)
