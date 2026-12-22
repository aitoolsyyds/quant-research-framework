"""Independently read committed fiscal Parquet keys without touching the producer."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path

import pyarrow.parquet as parquet


HERE = Path(__file__).resolve().parent
ATTEMPT = HERE.parent / "attempt-001"
OUTPUT = ATTEMPT / "run-001/output"
KEY_FIELDS = ("security_id", "source_id", "period_id", "component_id")
FIELDS = KEY_FIELDS + ("state", "signal_available_at", "latest_input_available_at",
                       "actual_published_at", "actual_available_at", "raw_exact")
TABLES = {"facts", "envelopes", "leaf_paths", "leaves", "refs", "version_paths", "versions"}


def need(condition, subject):
    if not condition:
        raise ValueError(subject)


def pin(path, raw=None):
    data = path.read_bytes() if raw is None else raw
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def digest_keys(keys):
    digest = sha256()
    for key in sorted(keys):
        digest.update(("\t".join(key) + "\n").encode())
    return digest.hexdigest()


def read_bucket(month, calendar, row):
    bucket = row["bucket"]
    folder = OUTPUT / f"period={month}" / f"bucket={bucket:02d}"
    marker = folder / "commit.json"
    raw = marker.read_bytes()
    commit = json.loads(raw)
    need(commit["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and commit["origin"] == "REAL"
         and (commit["period"], commit["bucket"], commit["decision_at"]) == (month, bucket, calendar["decision_at"])
         and row["keys"] == commit["keys"] == calendar["keys_by_bucket"][f"{bucket:02d}"]
         and commit["files"] == row["paths"] and set(commit["files"]) == TABLES, str(marker))
    for name, original in commit["files"].items():
        table = folder / (name + ".parquet")
        need(table.resolve() == table and pin(table) == original, str(table))
    fact_table = parquet.ParquetFile(folder / "facts.parquet")
    columns = fact_table.read(columns=FIELDS).to_pydict()
    keys = set()
    states = Counter()
    for row_values in zip(*(columns[field] for field in FIELDS), strict=True):
        key = row_values[:len(KEY_FIELDS)]
        state, signal, known_input, publication, availability, value = row_values[len(KEY_FIELDS):]
        need(key not in keys and key[2:] == (month, "raw_exact")
             and int(key[0].split(":", 1)[1]) % 64 == bucket
             and signal == calendar["decision_at"] and publication is availability is None,
             "key, bucket or publication scope drift: " + repr(key))
        need((value is not None) == (state == "FINITE"), "state and exact value disagree: " + repr(key))
        if state == "FINITE":
            need(datetime.fromisoformat(known_input) <= datetime.fromisoformat(signal),
                 "input follows signal: " + repr(key))
        states[state] += 1
        keys.add(key)
    need(fact_table.metadata.num_rows == len(keys) == commit["keys"]
         and states == commit["states"] and digest_keys(keys) == commit["key_sha256"], str(marker))
    need(pin(marker) == pin(marker, raw), "published marker changed while reading: " + str(marker))
    return keys, states, pin(marker, raw)


def main():
    staged = ATTEMPT / "STAGING.json"
    stage_raw = staged.read_bytes()
    stage = json.loads(stage_raw)
    ledger = OUTPUT / "ledger.jsonl"
    # The writer may be appending a line. Use only the full records captured in this read.
    records = ledger.read_bytes().rpartition(b"\n")[0].splitlines()
    commits = defaultdict(list)
    for record in records:
        row = json.loads(record)
        if row["event"] == "BUCKET_COMMITTED":
            commits[row["period"]].append(row)
    need(set(commits) <= set(stage["calendar"]), "unexpected committed month")
    months = {}
    for month, calendar in stage["calendar"].items():
        rows = commits[month]
        need([row["bucket"] for row in rows] == list(range(len(rows))), "ambiguous commit prefix: " + month)
        keys, states, markers = set(), Counter(), []
        for row in rows:
            found, census, marker = read_bucket(month, calendar, row)
            need(keys.isdisjoint(found), "cross-bucket duplicate: " + month)
            keys.update(found)
            states.update(census)
            markers.append(marker)
        digest = digest_keys(keys)
        complete = len(rows) == 64
        if complete:
            need(len(keys) == calendar["keys"] and digest == calendar["full_key_sha256"],
                 "full physical month differs from frozen keys: " + month)
        months[month] = {"buckets": len(rows), "physical_tables": len(rows) * len(TABLES), "keys": len(keys),
                         "status_counts": dict(states), "key_sha256": digest,
                         "full_frozen_month_keys_match": complete, "markers": markers}
    need(pin(staged) == pin(staged, stage_raw), "stage changed while reading physical records")
    observed = datetime.now(timezone.utc)
    result = {"status": "PHYSICAL_FISCAL_KEY_PREFIX_RECHECKED", "at": observed.isoformat(),
              "scope": stage["scope"], "staged": pin(staged, stage_raw), "months": months,
              "sample_arithmetic_checked_here": False, "formal_books_written": False}
    receipt = HERE / f"PHYSICAL_KEYS_{observed:%Y%m%dT%H%M%S%fZ}.json"
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    need(json.loads(receipt.read_bytes()) == result, "physical proof readback differs")
    print(json.dumps({"receipt": pin(receipt), "months": {month: result["keys"] for month, result in months.items()}}))


if __name__ == "__main__":
    main()
