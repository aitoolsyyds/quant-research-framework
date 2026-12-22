"""Recheck per-seat identity receipts, public clock tiers and original target membership."""
from collections import Counter
from hashlib import file_digest
import csv
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PINS = {
    "audit": ("RESULT.json", "9587e76c8712ef2446384e6314916ea1428bc6b579b04c8e46ca8f7fcb793085"),
    "seats": ("SEAT_STATUS.csv", "3ec5d09e00e71eca2f6b726540327204da9a6af002f385095de3d8a4b634bfc1"),
    "ids": ("SECURITY_STATUS.csv", "6964b52f1874b305f1939a94d7d6bbcf1c581a4799d68f7da26e022569df4048"),
    "timestamps": ("EXACT_CUSIP_TIMING.json", "9deb59b2f755628212f909df344356a1d3715e75d16b1c9b4e40c4b9f628a5f6"),
    "prior": ("../wave35/RESULT.json", "ec2f1ee8e92744ed82f47fd3e577ce73e4f5608bb6d59c5bd9e8ba580d52fdcc"),
}
BOOKKEEPING = {
    "LSEA": {"field": "normalized_effective_from (202012 LFAC predecessor)",
             "correct_market_start": "2018-06-29",
             "basis": "Original dated issuer 10-K Item 5 separate trading. Vendor contains a different observation date. The 2020-12-31 cutoff still falls during the LFAC common interval.",
             "url": "https://www.sec.gov/Archives/edgar/data/1721386/000173112219000106/e1243_10k.htm"},
    "UWMC": {"field": "normalized_effective_from (202012 GHIV predecessor)",
             "correct_market_start": "2020-03-16",
             "basis": "Contemporaneous issuer 8-K separate trading. Licensed 2020-04-13 action date does not control first common listing. The 2020-12-31 cutoff still falls during the GHIV common interval.",
             "url": "https://www.sec.gov/Archives/edgar/data/1783398/000119312520072944/d858892d8k.htm"},
    "ALL_UNITS": {"field": "normalized_effective_from (fallback)",
                  "basis": "Frozen life_start_date is a vendor observation anchor. Use dated official notice where separately provided; retain actual initial CUSIP effective date as unverified outside those notices."}
}


def verified(path, expected):
    with path.open("rb") as stream:
        assert file_digest(stream, "sha256").hexdigest() == expected, path
    return path


def main():
    source = {k: verified(HERE / name, h) for k, (name, h) in PINS.items()}
    audit = json.loads(source["audit"].read_bytes())
    exact = json.loads(source["timestamps"].read_bytes())
    with source["seats"].open() as f:
        seats = list(csv.DictReader(f))
    with source["ids"].open() as f:
        ids = list(csv.DictReader(f))
    key = lambda row: (row["score_month"], row["security_id"])
    stable = {r["security_id"] for r in seats}
    assert len(stable) == len(ids) == 51 and stable == {r["security_id"] for r in ids}
    assert len(seats) == len({key(r) for r in seats}) == 140
    native = {key(r): r for r in audit["candidate_timeline"]}
    times = {key(r): r for r in exact["seat_timing"]}
    assert {key(r) for r in seats} == native.keys() == times.keys()
    counts = Counter((r["state"], times[key(r)]["exact_cusip_timing"]) for r in seats)
    assert sum(counts.values()) == 140 and len(counts) == 4
    assert all(r["historical_cusip"] == times[key(r)]["historical_cusip"] and
               r["state"] == native[key(r)]["state"] == times[key(r)]["state"] for r in seats)
    prior = json.loads(source["prior"].read_bytes())
    target_ref = prior["inputs"]["target_scan"]
    raw = json.loads(verified(Path(target_ref["path"]), target_ref["sha256"]).read_bytes())
    target = [r for r in raw if r["receipt"]["period_id"] in {"202012", "202101", "202102"}]
    count = sum(len(r["envelope"]["target"]["positions"]) for r in target)
    assert len(target) == 6 and count == 60
    hits = []
    for r in target:
        for position in r["envelope"]["target"]["positions"]:
            ikey = (r["receipt"]["period_id"], position["security_id"])
            if ikey in native:
                spot = native[ikey]
                hits.append({"month": ikey[0], "factor": r["receipt"]["factor_id"], "security_id": ikey[1],
                             "historical_symbol": spot["historical_symbol"], "cusip": spot["historical_cusip"],
                             "state": spot["state"], "source": spot["marketplace_notice"]["source"]})
    assert len(hits) == 1 and hits[0]["historical_symbol"] == "ATNF" and hits[0]["cusip"] == "68236V104"
    result = {"prior_receipts": {k: h for k, (_, h) in PINS.items()}, "verified_candidate_ids": len(stable),
              "verified_candidate_seat_keys": len(seats), "exact_timing_partition": exact["exact_cusip_timing_counts_seats"],
              "original_targets": {"checked_envelopes": len(target), "checked_positions": count,
                                   "candidate_overlaps": hits, "unit_or_paired_overlaps": 0},
              "timeline_date_corrections": BOOKKEEPING, "formal_objects_modified": False}
    (HERE / "INDEPENDENT_READBACK.json").write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")


if __name__ == "__main__":
    main()
