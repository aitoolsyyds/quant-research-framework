"""Check completed daily sample stores without writing to the original project."""

from hashlib import file_digest
import json
from pathlib import Path
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def inspect_sample_pair(parent):
    sys.path.insert(0, str(parent))
    from daily_store import read_security

    repaired, corrected = (parent / name for name in ("sample_store", "corrected_sample_store"))
    first, second = (json.loads((path / "manifest.json").read_text()) for path in (repaired, corrected))
    for path in (repaired, corrected):
        try:
            read_security(path, 199059)
        except ValueError as error:
            if str(error) != "store incomplete or sample-only;indicator consumption forbidden":
                raise
        else:
            raise ValueError("The original production reader accepted a sample store")
    if first["calendar"] != second["calendar"]:
        raise ValueError("Sample clock manifests disagree")
    pin = first["calendar"]
    calendar_path = Path(pin["path"])
    with calendar_path.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != pin["sha256"]:
            raise ValueError("The original calendar no longer agrees with its receipt")
    calendar = pd.read_csv(calendar_path, usecols=["session_date", "close"]).sort_values("session_date")
    known_dates = pa.array(pd.to_datetime(calendar["session_date"]).dt.date, type=pa.date32())
    close = pd.to_datetime(calendar["close"], utc=True)
    current_close = pa.array(close, type=pa.timestamp("ns", "UTC"))
    next_close = pa.array(close.shift(-1), type=pa.timestamp("ns", "UTC"))

    repaired_files = {file.name for file in repaired.glob("*.parquet")}
    corrected_files = {file.name for file in corrected.glob("*.parquet")}
    expected = {f"bucket_{i:02d}.parquet" for i in range(64)} | {"quarantine.parquet"}
    if repaired_files != corrected_files or repaired_files != expected:
        raise ValueError("The original sample stores no longer present all 65 partitions")
    count = 0
    for name in sorted(expected):
        prior, rebuilt = (pq.read_table(path / name) for path in (repaired, corrected))
        prior.validate(full=True)
        rebuilt.validate(full=True)
        if not prior.equals(rebuilt):
            raise ValueError(f"Repaired sample differs from corrected builder sample: {name}")
        index = pc.index_in(prior["date"], value_set=known_dates)
        clocks_match = prior["bar_close_at"].equals(pc.take(current_close, index))
        availability_matches = prior["available_at"].equals(pc.take(next_close, index))
        if index.null_count or not clocks_match or not availability_matches:
            raise ValueError(f"Sample timestamps disagree with the recorded exchange calendar: {name}")
        count += prior.num_rows
    if count != first["counts"]["rows"] or count != second["counts"]["rows"] or count != 122880:
        raise ValueError("The original sample row counts differ")
    return {"rows_per_sample": count, "compared_parquet_pairs": len(expected),
            "calendar_sha256": pin["sha256"], "original_production_reader_refused_samples": True}


if __name__ == "__main__":
    original, target = map(Path, sys.argv[1:])
    if not original.is_symlink() or original.resolve(strict=True) != target:
        raise ValueError("Original sample entry differs from the verified external path")
    print(json.dumps(inspect_sample_pair(original.parent)))
