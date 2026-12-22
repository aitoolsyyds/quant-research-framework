"""Reconcile exact monthly return keys across legacy adoption, gaps and local runs."""

from collections import Counter
import csv
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from monthly_jkp_first import NATIVE, ROOT, sha
from calculation527.catalog import registry
from monthly_nominal_cohort import yearscope


def archive_targets():
    results = {}
    for year in range(2021, 2026):
        rosters, _, clocks, _ = yearscope(year)
        for period, (ids, digest) in rosters.items():
            results[int(period)] = set(ids), clocks[period].isoformat(), digest
    assert len(results) == 60 and all(len(x[0]) == 400 for x in results.values())
    return results


def reconcile(group, targets, observe=None):
    factor_plan = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json"
    plan_hash = sha(factor_plan)
    versions = {sid: item["accepted_input_project_version"] for sid, item in
                json.loads(factor_plan.read_text())["monthly48"].items() if item["group"] == group}
    current = dict(registry())
    assert all(version == current[sid]["current_version"] for sid, version in versions.items())
    codes = {sid: i for i, sid in enumerate(sorted(versions))}
    observed = {period: set() for period in targets}
    states, methods, open_issue_counts = Counter(), Counter(), Counter()
    receipts = {}

    def record(period, security, sid, version, cutoff, state, value, method):
        native = int(security.split(":")[1])
        key = native, codes[sid]
        assert key not in observed[period] and native in targets[period][0]
        assert version == versions[sid] and cutoff == targets[period][1]
        assert (state == "FINITE") == (value is not None)
        assert value is None or math.isfinite(value)
        observed[period].add(key)
        states[state] += 1
        methods[method] += 1

    def add_csv(folder, r, method):
        p = folder / "raw.csv"
        period = int(r["period"].replace("-", ""))
        assert sha(p) == r["output_sha256"] and r["arithmetic_match"] == r["keys"]
        assert targets[period][2] == r["roster_sha256"] and r["plan_sha256"] == plan_hash
        index = set()
        with p.open(newline="") as stream:
            for row in csv.DictReader(stream):
                assert row["component_id"] == "raw" and row["period"] == r["period"]
                v = row["raw"]
                record(period, row["security_id"], row["source_id"], row["project_version"], row["cutoff"],
                       row["state"], float(v) if v else None, method)
                if observe is not None:
                    observe(period, row, p)
                index.add((period, row["security_id"], row["source_id"]))
        assert len(index) == r["keys"]
        pin = folder / "receipt.json"
        receipts[str(pin.relative_to(ROOT))] = sha(pin)
        return index

    label = "monthly-osap-all16" if group == "OSAP16" else "monthly-jkp-all31"
    for period in sorted(targets):
        folder = ROOT / "runs" / f"{label}-{period}"
        r = json.loads((folder / "receipt.json").read_text())
        add_csv(folder, r, "LOCAL_ARCHIVE")
        for name, digest in r["reused_receipts"].items():
            other = ROOT / "runs" / name
            receipt = json.loads((other / "receipt.json").read_text())
            assert receipt["output_sha256"] == digest
            add_csv(other, receipt, "LOCAL_CHECKPOINT_REUSED")
    for p in sorted((ROOT / "runs").glob(f"monthly-adopted-{group.lower()}-*/receipt.json")):
        r = json.loads(p.read_text())
        if "-gap-" in p.parent.name:
            primary = p.parent.with_name(p.parent.name.rsplit("-gap-", 1)[0])
            issue_path = primary / "unresolved.json"
            assert sha(issue_path) == r["accepted_gap_sha256"]
            target = {(x["period"], x["security_id"], x["source_id"])
                      for x in json.loads(issue_path.read_text())
                      if x["reason"] == "NO_CURRENT_OLD_KEY" and x["period"] == int(r["period"].replace("-", ""))}
            assert add_csv(p.parent, r, "LEGACY_MISSING_KEY_COMPUTED") == target
            continue
        raw = p.with_name("raw.jsonl")
        issues = p.with_name("unresolved.json")
        assert sha(raw) == r["raw_sha256"] and sha(issues) == r["unresolved_sha256"]
        readback = 0
        with raw.open() as stream:
            for row in map(json.loads, stream):
                record(row["period"], row["security_id"], row["source_id"], row["project_version"],
                       row["cutoff"], row["state"], row["raw"], "LEGACY_VALUE_REUSED")
                if observe is not None:
                    observe(row["period"], row, raw)
                readback += 1
        assert readback == r["adopted_keys"]
        issue_rows = json.loads(issues.read_text())
        assert len(issue_rows) == r["unresolved_keys"] and readback + len(issue_rows) == r["target_keys"]
        open_issue_counts.update(row.get("unresolved", row["reason"]) for row in issue_rows)
        receipts[str(p.relative_to(ROOT))] = sha(p)
    out_counts = {str(p): {"expected_keys": 400 * len(versions), "verified_keys": len(keys),
                           "unverified_keys": 400 * len(versions) - len(keys)} for p, keys in observed.items()}
    total = len(targets) * 400 * len(versions)
    assert sum(len(keys) for keys in observed.values()) == methods.total() == states.total()
    return {"group": group, "target_keys": total, "verified_keys": states.total(),
            "unverified_keys": total - states.total(), "states": dict(states), "methods": dict(methods),
            "logged_legacy_exceptions_before_overlays": dict(open_issue_counts),
            "periods": out_counts, "receipts": receipts, "actual_historical_publication_verified": False}


def main():
    targets = archive_targets()
    open_keys = 0
    for group in ("JKP31", "OSAP16"):
        result = reconcile(group, targets)
        path = ROOT / "handoff" / f"{group}最终归档键对账_2021-2025.json"
        with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        Path(stream.name).replace(path)
        assert json.loads(path.read_text()) == result
        open_keys += result["unverified_keys"]
        print({k: v for k, v in result.items() if k not in {"periods", "receipts"}}, flush=True)
    return int(bool(open_keys))


if __name__ == "__main__":
    raise SystemExit(main())
