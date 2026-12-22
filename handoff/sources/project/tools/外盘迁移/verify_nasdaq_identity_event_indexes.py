"""Validate Nasdaq identity and SEC candidate indexes without opening original filings."""
from collections import Counter
import csv
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import sys


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        yield from csv.DictReader(stream)


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    base = next(path for path in source.parents if path.name == "纳斯达克免费数据获取_2026-11-30")
    final = read(base / "FINAL_SNAPSHOT.json")
    snapshot = Path(final["path"])
    index = snapshot / "snapshot_index.json"
    original = base / "manifest.json"
    assert digest(index) == final["snapshot_index_sha256"]
    assert digest(original) == final["source_manifest_sha256"]
    registry = {Path(item["path"]): item for item in read(original)["derived_artifacts"]}
    registry.update({snapshot / item["path"]: item for item in read(index)["files"]})
    pin = registry[source]
    assert source.stat().st_size == pin["bytes"] and digest(source) == pin["sha256"]
    folder = source.parent
    identity = read(folder / "identity_quality.json")
    listings = list(rows(folder / "current_master_candidates.csv"))
    assert len(listings) == identity["directory_rows"]
    assert {row["historical_eligibility_status"] for row in listings} == {"CURRENT_ONLY_NO_BACKFILL"}
    removals = list(rows(folder / "historical_removal_observations.csv"))
    assert len(removals) == identity["historical_removal_documents"]
    assert len({row["issuer_cik"] for row in removals}) == identity["historical_removal_distinct_issuer_ciks"]
    assert identity["accepted_historical_membership_intervals"] == 0
    events, kinds = set(), Counter()
    for row in rows(folder / "listing_reliability_filing_index.csv.gz"):
        key = (row["issuer_cik"], row["accession"])
        assert key not in events
        assert row["source_status"] == "ACTUAL_METADATA_ORIGINAL_BODY_NOT_ACQUIRED_BY_THIS_INDEX"
        events.add(key)
        kinds.update(row["candidate_kind"].split(";"))
    quality = read(folder / "listing_reliability_index_quality.json")["counts"]
    assert len(events) == quality["issuer_accession_records"]
    assert all(quality[kind] == count for kind, count in kinds.items())
    return {"directory_observations": len(listings), "removal_documents": len(removals),
            "unique_removal_issuers": len({row["issuer_cik"] for row in removals}),
            "filing_candidates": len(events), "candidate_kind_counts": kinds,
            "full_listing_intervals_claimed": identity["accepted_historical_membership_intervals"]}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))
