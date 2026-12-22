"""Reconcile retained Sharadar quality reports through their original paths."""

from collections import defaultdict
import csv
from hashlib import file_digest
import json
from pathlib import Path
from statistics import median
import sys

from pyarrow.parquet import ParquetFile


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent.parent
    manifest = root / "review_batch_v1_manifest.json"
    receipt = read(root / "review_batch_v1_receipt.json")
    assert digest(manifest) == receipt["manifest_sha256"]
    refs = {item["path"]: item for item in read(manifest)["artifacts"]}
    ref = refs[str(source)]
    assert source.stat().st_size == ref["bytes"] and digest(source) == ref["sha256"]

    directory = root / "derived"
    price = read(directory / "full_price_quality_summary.json")
    with (directory / "price_security_quality.csv").open() as stream:
        securities = list(csv.DictReader(stream))
    covered_rows = sum(int(row["rows"]) for row in securities)
    assert len(securities) == price["metadata_securities"]
    assert covered_rows + sum(price["unknown_metadata_symbols"].values()) == price["counts"]["rows"]
    assert ParquetFile(directory / "price_field_exceptions.parquet").metadata.num_rows == price["exception_rows"]
    groups = defaultdict(list)
    with (directory / "independent_OHLC_date_comparison.csv").open() as stream:
        for row in csv.DictReader(stream):
            groups[row["ticker"], row["field"]].append(float(row["relative_difference"]))
    expected = read(directory / "independent_price_case_summary.json")
    assert groups.keys() == {(symbol, field) for symbol, fields in expected.items() for field in fields}
    for (symbol, field), values in groups.items():
        assert expected[symbol][field] == {
            "rows": len(values), "median_relative_difference": median(values),
            "max_relative_difference": max(values), "days_above_0_001": sum(value > .001 for value in values),
        }

    fundamental = read(directory / "full_fundamental_quality_summary.json")
    assert sum(fundamental["dimension_counts"].values()) == fundamental["counts"]["rows"]
    return {"metadata_security_rows": len(securities), "covered_quote_rows": covered_rows,
            "unmatched_quote_rows": sum(price["unknown_metadata_symbols"].values()),
            "crosscheck_rows": sum(map(len, groups.values())),
            "fundamental_rows_in_original_summary": fundamental["counts"]["rows"]}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
