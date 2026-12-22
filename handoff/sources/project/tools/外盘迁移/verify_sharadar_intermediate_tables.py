"""Reconcile generated Sharadar intermediates to the frozen typed tables row by row."""

from collections import Counter
import csv
from hashlib import file_digest
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.compute as pc
from pyarrow.parquet import ParquetFile


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def csv_rows(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def lookup(column, mapping, dtype):
    indexes = pc.index_in(column, value_set=pa.array(list(mapping), type=column.type))
    return pc.take(pa.array(list(mapping.values()), type=dtype), indexes)


def compare(source, frozen, alias, master, currencies=None):
    original = ParquetFile(source)
    normalized = ParquetFile(frozen)
    assert original.metadata.num_rows == normalized.metadata.num_rows
    changed = Counter()
    rows = 0
    for left, right in zip(original.iter_batches(batch_size=65536), normalized.iter_batches(batch_size=65536), strict=True):
        tab = pa.Table.from_batches([left])
        ticker = tab["ticker"]
        old_id = tab["permaticker"]
        alias_id = lookup(ticker, alias, pa.int64())
        replaced = pc.and_(pc.is_null(old_id), pc.is_valid(alias_id))
        changed.update(pc.filter(ticker, replaced).to_pylist())
        new_id = pc.coalesce(old_id, alias_id)
        tab = tab.set_column(tab.schema.get_field_index("permaticker"), "permaticker", new_id)
        if currencies is not None:
            name = "currency_metadata_at_snapshot"
            currency = pc.if_else(replaced, lookup(new_id, currencies, pa.string()), tab[name])
            tab = tab.set_column(tab.schema.get_field_index(name), name, currency)
        tab = tab.append_column("canonical_ticker", lookup(new_id, master, pa.string()))
        assert tab.equals(pa.Table.from_batches([right])), (source.name, rows)
        rows += tab.num_rows
    return rows, dict(changed)


def verify(source, dest):
    assert source.resolve(strict=True) == dest.resolve(strict=True)
    derived = source.parent
    root = derived.parent
    manifest = root / "review_batch_v1_manifest.json"
    assert digest(manifest) == read(root / "review_batch_v1_receipt.json")["manifest_sha256"]
    refs = {Path(item["path"]): item for item in read(manifest)["artifacts"]}
    for name in ("prices_boundaries_native.parquet", "ARY_inputs_native.parquet", "security_master_native.csv",
                 "cross_table_verified_price_aliases.csv", "purpose_batch_summary.json"):
        path = derived / name
        assert (path.stat().st_size, digest(path)) == (refs[path]["bytes"], refs[path]["sha256"])
    master = {int(row["permaticker"]): row["ticker"] for row in csv_rows(derived / "security_master_native.csv")}
    alias = {row["raw_alias"]: int(row["permaticker"]) for row in csv_rows(derived / "cross_table_verified_price_aliases.csv")}
    sys.path.insert(0, str(root))
    from build_source_map import table

    currencies = {int(row["permaticker"]): row.get("currency") for row in table("tickers")
                  if row["table"] == "fundamentals" and int(row["permaticker"]) in alias.values()}
    summary = read(derived / "purpose_batch_summary.json")
    quote_rows, quote_changes = compare(derived / "prices_month_boundaries.parquet",
                                      derived / "prices_boundaries_native.parquet", alias, master)
    annual_rows, annual_changes = compare(derived / "ARY_native_inputs.parquet",
                                        derived / "ARY_inputs_native.parquet", alias, master, currencies)
    assert quote_changes == summary["price_alias_rows_fixed_in_boundary_subset"]
    assert annual_changes == summary["ARY_alias_rows_fixed"]
    return {"quote_rows": quote_rows, "annual_rows": annual_rows, "quote_alias_fixes": quote_changes,
            "annual_alias_fixes": annual_changes, "matched_frozen_typed_rows": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
