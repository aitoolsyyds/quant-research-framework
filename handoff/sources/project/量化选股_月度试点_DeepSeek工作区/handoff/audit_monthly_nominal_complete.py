"""Reconcile all 48,000 nominal endpoint keys and their adopted/corrected evidence."""

from collections import Counter
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from monthly_jkp_first import ROOT, sha
from calculation527.catalog import registry
from monthly_nominal_cohort import SOURCES, yearscope


def key(row):
    return row["period_id"], row["security_id"], row["source_id"], row["component_id"]


def run():
    current = {sid: row["current_version"] for sid, row in registry() if sid in SOURCES}
    expected, calendar = set(), {}
    for year in range(2021, 2026):
        rosters, ends, cutoffs, _ = yearscope(year)
        for period, (ids, pin) in rosters.items():
            calendar[period] = ends[period].isoformat(), cutoffs[period].isoformat(), pin
            expected.update((period, f"SHARADAR:{native}", sid, "raw") for native in ids for sid in current)
    assert len(expected) == 48000
    verified, unresolved_evidence = set(), {}
    counts, methods = Counter(), Counter()
    receipts = {}
    for path in sorted((ROOT / "runs").glob("monthly-nominal2-*/receipt.json")):
        doc = json.loads(path.read_text())
        raw = path.with_name("raw.jsonl")
        issues = path.with_name("issues.json")
        assert doc["raw_sha256"] == sha(raw) and doc["issues_sha256"] == sha(issues)
        assert not doc["actual_historical_publication_verified"]
        for period, digest in doc["roster_sha256"].items():
            assert digest == calendar[period][2]
        for pin in doc.get("prior_period_receipts", {}).values():
            assert sha(ROOT / pin["receipt"]) == pin["sha256"]
        for name, digest in doc.get("accepted_gap_receipt_pins", {}).items():
            assert sha(ROOT / name) == digest
        observed, used = Counter(), Counter()
        local = set()
        with raw.open() as stream:
            for r in map(json.loads, stream):
                k = key(r)
                assert k in expected and k not in verified and k not in local
                assert r["project_version"] == current[r["source_id"]]
                assert (r["observation_endpoint"], r["archive_cutoff"]) == calendar[r["period_id"]][:2]
                assert (r["raw"] is not None) == (r["state"] == "FINITE")
                assert r["raw"] is None or math.isfinite(r["raw"])
                local.add(k)
                observed[r["state"]] += 1
                used[r["method"]] += 1
        w = json.loads(issues.read_text())
        issue_keys = {key(r) for r in w}
        assert len(issue_keys) == len(w) and local.isdisjoint(issue_keys) and issue_keys <= expected
        assert len(local) == doc["verified_keys"] == observed.total()
        assert len(w) == doc["unresolved_keys"] and len(local) + len(w) == doc["target_keys"]
        assert observed == doc["states"] and used == doc["methods"]
        unresolved_evidence.update((key(r), r["issue"]) for r in w)
        verified.update(local)
        counts.update(observed)
        methods.update(used)
        receipts[str(path.relative_to(ROOT))] = sha(path)
    remaining = expected - verified
    why = Counter(unresolved_evidence.get(k, "MISSING_RECEIPT") for k in remaining)
    result = {"expected_keys": len(expected), "verified_keys": len(verified), "unresolved_keys": len(remaining),
              "states": dict(counts), "methods": dict(methods), "unresolved_reasons": dict(why),
              "receipts": receipts, "actual_historical_publication_verified": False}
    out = ROOT / "handoff/名义月末价格两项最终归档对账.json"
    with NamedTemporaryFile(mode="w", dir=out.parent, delete=False) as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    Path(stream.name).replace(out)
    assert json.loads(out.read_text()) == result
    print({k: v for k, v in result.items() if k != "receipts"})
    return int(bool(remaining))


if __name__ == "__main__":
    raise SystemExit(run())
