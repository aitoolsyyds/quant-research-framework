"""Read moved membership and rights artifacts through frozen source interfaces."""
from collections import Counter
import csv
from hashlib import file_digest
import json
from pathlib import Path
import sys

import pyarrow as pa
from pyarrow import compute, parquet


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify_frozen(manifest, paths):
    entries = {entry["path"]: entry for entry in read(manifest)["artifacts"]}
    for path in paths:
        entry = entries[str(path)]
        assert path.stat().st_size == entry["bytes"] and digest(path) == entry["sha256"], path


def verify_membership(source):
    verify_frozen(source.parent / "manifest.json", sorted(source.iterdir()))
    from sharadar_batch import read_bound_source

    interface, info = read_bound_source()
    eligibility = source / "monthly_eligibility_native.parquet"
    assert Path(interface["datasets"]["eligibility"]) == eligibility
    original = read(source / "verification.json")
    grid = parquet.read_table(eligibility, columns=["score_month", "eligible", "has_exact_month_end_price"])
    eligible = grid.filter(grid["eligible"])
    assert grid.num_rows == original["rows"]
    assert eligible.num_rows == original["eligible"]
    assert compute.count_distinct(grid["score_month"]).as_py() == 192
    assert compute.sum(compute.invert(eligible["has_exact_month_end_price"])).as_py() == original["eligible_without_exact_quote"]
    with (source / "last_trade_calendar_gap_238.csv").open() as stream:
        gap_rows = list(csv.DictReader(stream))
    assert len(gap_rows) == original["last_trade_gap_cases"] == 238
    return {"membership_rows": grid.num_rows, "eligible_rows": eligible.num_rows, "months": 192,
            "date_boundary_cases": len(gap_rows), "framework_bound_inputs": info["verified_consumed_artifacts"]}


def verify_rights(source):
    from sharadar_wealth import read_typed_rights

    verify_frozen(source.parent / "manifest.json", [source])
    interface, _ = read_typed_rights()
    current = Path(interface["actions_units_corrected"])
    original = source.parent.parent / "derived/actions_native_inputs.parquet"
    baseline = parquet.read_table(original)
    corrected = parquet.read_table(current)
    report = read(source.parent / "action_unit_contract_verification.json")
    for col in baseline.column_names:
        if col != "source_unit_mode":
            assert baseline[col].equals(corrected[col]), col
    with (source.parent / "action_type_unit_contract.csv").open() as stream:
        routes = {row["action"]: row for row in csv.DictReader(stream)}
    for col in ("allowed_route", "source_unit_mode", "official_unittype"):
        expected = compute.take(
            pa.array([routes[action][col] for action in routes]),
            compute.index_in(corrected["action"], value_set=pa.array(list(routes))),
        )
        assert corrected[col].equals(pa.chunked_array([expected.combine_chunks()]))
    assert (Counter(corrected["action"].to_pylist()) == report["counts"]
            and baseline.num_rows == corrected.num_rows == report["rows"])
    return {"action_rows": corrected.num_rows, "action_types": len(routes), "input_values_preserved": True}


if __name__ == "__main__":
    source, destination = map(Path, sys.argv[1:])
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    sys.path.insert(0, str(Path.cwd() / "因子研究与量化选股/研究框架"))
    if source.is_dir():
        summary = verify_membership(source)
    else:
        summary = verify_rights(source)
    print(json.dumps(summary, ensure_ascii=False))
