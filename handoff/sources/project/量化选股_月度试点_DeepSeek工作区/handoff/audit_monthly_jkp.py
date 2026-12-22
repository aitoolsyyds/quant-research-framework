"""Reconcile completed JKP31 or OSAP16 work against the expected Nasdaq 400 keys."""
import argparse
from collections import Counter
import csv
import json

from monthly_jkp_first import NATIVE, ROOT, sha


def audit(first_year, last_year, group):
    scope = ROOT.parent / "因子研究与量化选股/V1.2全量验收/remaining_scopes_current.json"
    axis = json.loads(scope.read_text())["axes"]["month"]
    scope_hash = sha(scope)
    plan = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45/plan.json"
    plan_hash = sha(plan)
    specs = {s: v for s, v in json.loads(plan.read_text())["monthly48"].items() if v["group"] == group}
    label, size = ("monthly-osap-all16", 16) if group == "OSAP16" else ("monthly-jkp-all31", 31)
    assert len(specs) == size
    totals = Counter()
    missing_reasons = Counter()
    periods = {}
    for year in range(first_year, last_year + 1):
        missing = {bucket for bucket, _ in axis["missing"][str(year)]}
        for month in range(1, 13):
            stamp = f"{year}{month:02d}"
            period = f"{year}-{month:02d}"
            roster = ROOT / "runs" / f"pilot6-{stamp}-delayed-v1/raw_factors.csv"
            with roster.open(newline="") as stream:
                ids = {row["security_id"] for row in csv.DictReader(stream)}
            assert len(ids) == 400
            target = {i for i in ids if int(i.split(":")[1]) % 64 in missing}
            expected = {(s, i) for s in specs for i in target}
            folder = ROOT / "runs" / f"{label}-{stamp}"
            r = json.loads((folder / "receipt.json").read_text())
            assert r["period"] == period and r["reused_keys"] + r["keys"] == len(expected)
            assert r["cutoff"] == json.loads(roster.with_name("receipt.json").read_text())["cutoff"]
            roster_hash = sha(roster)
            files = {folder.name: r["output_sha256"], **r["reused_receipts"]}
            tally = Counter()
            seen = set()
            for name, digest in files.items():
                raw = ROOT / "runs" / name / "raw.csv"
                receipt = json.loads(raw.with_name("receipt.json").read_text())
                assert sha(raw) == digest == receipt["output_sha256"]
                assert receipt["roster_sha256"] == roster_hash and receipt["old_scope_index_sha256"] == scope_hash
                assert receipt["plan_sha256"] == plan_hash and receipt["cutoff"] == r["cutoff"]
                states = Counter()
                with raw.open(newline="") as stream:
                    for row in csv.DictReader(stream):
                        key = (row["source_id"], row["security_id"])
                        assert key in expected and key not in seen
                        assert row["project_version"] == specs[key[0]]["accepted_input_project_version"]
                        assert row["period"] == period and row["cutoff"] == r["cutoff"] and row["component_id"] == "raw"
                        assert (row["state"] == "FINITE") == bool(row["raw"])
                        seen.add(key)
                        states[row["state"]] += 1
                        if row["state"] != "FINITE":
                            missing_reasons[row["reason"]] += 1
                assert states == receipt["statuses"] and states.total() == receipt["arithmetic_match"] == receipt["keys"]
                tally.update(states)
            assert seen == expected
            tally.update(nasdaq400_keys=400 * len(specs), proven_archive_keys=len(seen),
                         new_in_expansion=r["keys"], reused_from_local_checkpoints=r["reused_keys"],
                         outside_this_archive_batch=(400 - len(target)) * len(specs))
            totals.update(tally)
            periods[period] = dict(tally)
    return {"release": "archive diagnostic; original four-hour availability pending",
            "sources": sorted(specs), "totals": dict(totals),
            "missing_reasons": dict(missing_reasons), "periods": periods}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first_year", type=int, choices=range(2021, 2026))
    parser.add_argument("last_year", type=int, choices=range(2021, 2026))
    parser.add_argument("--group", choices=("JKP31", "OSAP16"), default="JKP31")
    args = parser.parse_args()
    assert args.first_year <= args.last_year
    result = audit(args.first_year, args.last_year, args.group)
    path = ROOT / "handoff" / f"{args.group}月频归档对账_{args.first_year}-{args.last_year}.json"
    staged = path.with_suffix(".json.tmp")
    staged.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    staged.replace(path)
    print(json.dumps(result["totals"], indent=2))
