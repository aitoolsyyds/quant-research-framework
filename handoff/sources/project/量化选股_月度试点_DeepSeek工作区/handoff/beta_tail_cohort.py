"""Verify or fill the exact Nasdaq 400 BetaTailRisk keys from frozen local inputs."""

import argparse
from collections import Counter, defaultdict
from datetime import timedelta
import fcntl
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType

from audit_first_fiscal_reuse import to_time
from calculation527.catalog import registry
from firmage_cohort import BASE, ROOT, checked, hash_file, rosters
from quant_pilot.price265_workspace import load_module

OUT = ROOT / "runs/beta-tail-cohort-202101-2512"
SOURCE = "OSAP:2026.10:BetaTailRisk"


def pinned_payload(manifest_path, unit, meta):
    location = manifest_path.parent / "units" / unit
    assert hash_file(location / "COMMIT.json") == meta["commit_sha256"]
    row = checked({"path": str(location / "payload.json"), "bytes": meta["payload_bytes"],
                   "sha256": meta["payload_sha256"]})
    return json.loads(row.read_text())


def reference_values(evidence):
    refs = {}
    for group in evidence["components"]:
        manifest = json.loads(checked(group["manifest"]).read_text())
        candidate = manifest["bound"]["identity"]["references"]
        for location, pin in candidate.items():
            assert refs.setdefault(location, pin) == pin
    assert len(refs) == 61
    values = {}
    for location, pins in refs.items():
        directory = Path(location)
        manifest_path = directory / "manifest.json"
        assert hash_file(manifest_path) == pins["manifest_sha256"]
        check_path = directory.parent.parent / "state/attempts" / directory.name / "check-001/receipt.json"
        assert hash_file(check_path) == pins["receipt_sha256"]
        manifest = json.loads(manifest_path.read_text())
        meta = manifest["units"]["reference"]
        payload = pinned_payload(manifest_path, "reference", meta)
        rows = {payload["month"]: payload} if "month" in payload else payload
        assert not values.keys() & rows.keys()
        values.update(rows)
    return values


def runner(activation):
    pins = {Path(ref["path"]).name: checked(ref) for ref in activation["code"]}
    previous = sys.path[:]
    sys.path[:0] = [str(pins["worker.py"].parent), str(pins["common.py"].parent)]
    try:
        worker = load_module("_beta_cohort_frozen_worker", pins["worker.py"])
        assert Path(sys.modules["beta"].__file__) == pins["beta.py"]
        assert Path(sys.modules["common"].__file__) == pins["common.py"]
    finally:
        sys.path[:] = previous
    return worker


def vested(evidence, activation, exact, bucket):
    prior = {}
    wanted = {(month, n) for month, ns in exact.items() for n in ns}
    for branch in evidence["components"]:
        task = branch["task"]
        if activation["tasks"][task]["bucket"] != bucket:
            continue
        receipt = json.loads(checked(branch["receipt"]).read_text())
        assert receipt["complete"] and receipt["observed"]["counts"]["numeric"]["differences"] == 0
        path = checked(branch["manifest"])
        manifest = json.loads(path.read_text())
        for unit, meta in manifest["units"].items():
            if unit[:7] not in exact:
                continue
            for r in pinned_payload(path, unit, meta):
                key = (r["month"], r["permaticker"])
                if key in wanted:
                    assert key not in prior and r["definition_version"] == evidence["project_version"]
                    prior[key] = r
    return prior


def save_bucket(out, rows, receipt):
    with TemporaryDirectory(dir=OUT, prefix=".beta-") as scratch:
        staged = Path(scratch) / "stage"
        staged.mkdir()
        raw = staged / "raw.jsonl"
        with raw.open("w") as stream:
            for row in rows:
                stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        receipt["sha256"] = hash_file(raw)
        (staged / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        staged.rename(out)


def run(args):
    path = BASE.parent / "beta_root_collection/FINAL_ROOT_ACCEPTANCE.json"
    evidence = json.loads(path.read_text())
    assert evidence["project_version"] == dict(registry())[SOURCE]["current_version"]
    scope = json.loads(checked(evidence["scope"]).read_text())
    activation = json.loads(checked(evidence["activation"]).read_text())
    worker = runner(activation)
    native, independent = worker.math_modules(scope)
    control = worker.control(scope)
    prices = reference_values(evidence)
    assert set(prices) == set(scope["market_old_months"]) | set(scope["market_new_months"])
    assert all(to_time(row["reference_assumed_at"]) == control[2][month]
               and row["definition_version"] == evidence["project_version"] for month, row in prices.items())
    stocks, pins, _, _ = rosters()
    expected = defaultdict(lambda: defaultdict(list))
    clocks = {}
    for n, dates in stocks.items():
        for period, clock in dates.items():
            name = f"{period // 100:04d}-{period % 100:02d}"
            expected[n % 64][name].append(n)
            assert clocks.setdefault(name, clock) == clock
    assert all(control[3][name] == at + timedelta(seconds=1) for name, at in clocks.items())
    control = (*control[:3], clocks)
    totals = Counter()
    for bucket in ([args.bucket] if args.bucket is not None else range(64)):
        exact = expected[bucket]
        expected_keys = {(m, n) for m, ns in exact.items() for n in ns}
        out = OUT / f"bucket-{bucket:02d}"
        if out.exists():
            check = json.loads((out / "receipt.json").read_text())
            assert check["source_scope_sha256"] == evidence["scope"]["sha256"]
            assert check["roster_hashes"] == {str(k): v for k, v in pins.items()}
            assert check["keys"] == len(expected_keys) and hash_file(out/"raw.jsonl") == check["sha256"]
            totals.update(check["counts"])
            continue
        if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
            raise SystemExit(f"Resume at bucket {bucket} after memory pressure recovers")
        prior = vested(evidence, activation, exact, bucket)
        months = sorted(exact)
        source = worker.target
        compute = FunctionType(source.__code__, {**source.__globals__, "keys": lambda *_: exact},
                               source.__name__, source.__defaults__, source.__closure__)
        verified, _ = compute(scope, control, native, independent, bucket, months, prices, independent=True)
        missing = expected_keys - prior.keys()
        derived, _ = compute(scope, control, native, independent, bucket, months, prices,
                             independent=False, sample=missing) if missing else ([], None)
        new = {(r["month"], r["permaticker"]): r for r in derived}
        assert new.keys() == missing
        result, counts = [], Counter()
        for check in verified:
            key = (check["month"], check["permaticker"])
            assert key in expected_keys
            m, _ = key
            row = prior.get(key)
            if row is not None:
                assert to_time(row["decision_at"]) == clocks[m] + timedelta(seconds=1)
                row = {**row, "prior_decision_at": row["decision_at"], "decision_at": clocks[m].isoformat()}
                counts["reused"] += 1
            else:
                row = new[key]
                counts["new"] += 1
            diff = worker.diff_beta(check, row)
            assert not diff, (bucket, m, diff)
            counts[row["status"]] += 1
            result.append(row)
        assert {(r["month"], r["permaticker"]) for r in result} == expected_keys and len(result) == len(expected_keys)
        receipt = {"keys": len(expected_keys), "counts": dict(counts), "source_scope_sha256": evidence["scope"]["sha256"],
                   "roster_hashes": pins, "reference_evidence_sha256": evidence["activation"]["sha256"],
                   "release": "assumed next-session archived clock; actual historical publication unknown"}
        save_bucket(out, result, receipt)
        totals.update(counts)
        print(json.dumps({"bucket": bucket, "keys": len(result), "counts": counts}), flush=True)
    if args.bucket is None:
        assert totals["new"] + totals["reused"] == 24000
        temp = OUT / ".summary.tmp"
        temp.write_text(json.dumps({"keys": 24000, "counts": totals, "buckets": 64}, indent=2) + "\n")
        temp.replace(OUT / "summary.json")
        print(json.dumps(totals), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", type=int, choices=range(64))
    args = parser.parse_args()
    OUT.mkdir(exist_ok=True)
    with (OUT / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)
