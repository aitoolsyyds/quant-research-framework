"""Verify exact compact-output changes and independently recompute STD5."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from pathlib import Path
import struct

from pyarrow.parquet import ParquetFile


ROOT = Path(__file__).resolve().parent
CANDIDATE = ROOT / "std5_versioned_candidate_v1"
ORIGINAL = ROOT / "2010_03_192707/runs/192707/192707"
SHADOW = CANDIDATE / "compact_shadow/192707"
SCOPE = "SHARADAR:192707"
KEYS = ["period_id", "security_id", "source_id", "component_id"]


def fingerprint(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def checked(reference, parent):
    path = Path(reference["path"])
    assert path.is_relative_to(parent) and path.resolve(strict=True) == path
    assert reference == fingerprint(path)
    return path


def read(path):
    return json.loads(path.read_bytes())


def scalar(bits):
    return struct.unpack(">d", bits.to_bytes(8, "big"))[0]


def inspect_block(entry, baseline, candidate):
    previous_path = checked(entry["predecessor_commit"], ORIGINAL)
    shadow_path = checked(entry["commit"], SHADOW)
    assert previous_path.parent.name == shadow_path.parent.name
    previous, shadow = read(previous_path), read(shadow_path)
    assert previous["binding"] == baseline and shadow["binding"] == candidate
    for name in ("dates", "keys", "native", "states"):
        assert previous[name] == shadow[name]
    assert previous["tables"].keys() == shadow["tables"].keys()
    changed = []
    for name, reference in previous["tables"].items():
        old_file = checked(reference, previous_path.parent)
        new_reference = shadow["tables"][name]
        new_file = checked(new_reference, shadow_path.parent)
        if reference["sha256"] != new_reference["sha256"]:
            assert name == "facts"
            changed.append(name)
        if name == "facts":
            old = ParquetFile(old_file).read()
            new = ParquetFile(new_file).read()
            assert old.num_rows == new.num_rows == previous["keys"]
    assert previous["canonical"] == shadow["canonical"] or changed
    assert old.drop(["raw_bits"]).equals(new.drop(["raw_bits"]))
    coordinates = list(zip(*(new[name].to_pylist() for name in KEYS), strict=True))
    assert len(set(coordinates)) == len(coordinates)
    assert {row[0] for row in coordinates} == set(shadow["dates"])
    assert all(row[1] == SCOPE for row in coordinates)
    old_bits, new_bits = (table["raw_bits"].to_pylist() for table in (old, new))
    deltas = {}
    observed = {}
    for coordinate, left, right in zip(coordinates, old_bits, new_bits, strict=True):
        if coordinate[2:] == ("QLIB::STD", "QLIB::STD"):
            observed[coordinate[0]] = scalar(right)
        if left != right:
            assert coordinate[2:] == ("QLIB::STD", "QLIB::STD")
            deltas["/".join(coordinate)] = {"old": scalar(left), "new": scalar(right)}
    assert sorted((key.split("/")[0], "QLIB::STD") for key in deltas) == sorted(
        map(tuple, entry["changed_keys"])
    )
    return set(coordinates), observed, deltas, len(previous["tables"]), len(changed)


def check_arithmetic(facts, source):
    columns = ["date", "native_security_id", "close", "close_purpose_quality_ready", "close_domain_ready"]
    rows = ParquetFile(source).read(columns=columns).to_pylist()
    assert all(row["native_security_id"] == 192707 for row in rows)
    axis = [row["date"].isoformat() for row in rows]
    assert axis == sorted(set(axis))
    by_day = {day: index for index, day in enumerate(axis)}
    flat = []
    maximum_delta = Decimal(0)
    with localcontext() as context:
        context.prec = 70
        tolerance = Decimal("1e-12")
        for day, value in sorted(facts.items()):
            index = by_day[day]
            window = rows[index - 4:index + 1]
            assert len(window) == 5
            assert all(r["close_purpose_quality_ready"] and r["close_domain_ready"] for r in window)
            closes = [Decimal.from_float(row["close"]) for row in window]
            assert all(close.is_finite() and close > 0 for close in closes)
            mean = sum(closes) / 5
            reference = (sum((close - mean) ** 2 for close in closes) / 4).sqrt() / closes[-1]
            error = abs(Decimal.from_float(value) - reference)
            assert error <= tolerance + tolerance * abs(reference), (day, value, reference)
            maximum_delta = max(maximum_delta, error)
            if reference == 0:
                flat.append(day)
                assert value == 0
    return flat, float(maximum_delta)


def verify():
    reconstruction = CANDIDATE / "COMPACT_RECONSTRUCTION.json"
    edition = read(reconstruction)
    builder = CANDIDATE / "RESULT.json"
    outcome = read(builder)
    assert outcome["compact_reconstruction"] == fingerprint(reconstruction)
    assert outcome["original_tolerance"] == {"abs": 1e-12, "rel": 1e-12}
    assert edition["candidate_binding"]["input"] != edition["production_binding"]["input"]
    old_window = checked(edition["original_coordinate"], ORIGINAL)
    new_window = checked(edition["new_coordinate_path"], SHADOW)
    assert fingerprint(old_window)["sha256"] == fingerprint(new_window)["sha256"]
    blocks = edition["blocks"]
    assert len(blocks) == 63
    for path, reference_name in ((ORIGINAL, "predecessor_commit"), (SHADOW, "commit")):
        assert {str(f) for f in path.glob("block_*/COMMIT.json")} == {
            row[reference_name]["path"] for row in blocks
        }
    grid, values, changes = set(), {}, {}
    tables = changed_tables = 0
    for entry in blocks:
        keys, stats, deltas, count, altered = inspect_block(
            entry, edition["production_binding"], edition["candidate_binding"]
        )
        assert grid.isdisjoint(keys) and values.keys().isdisjoint(stats)
        grid.update(keys)
        values.update(stats)
        changes.update(deltas)
        tables += count
        changed_tables += altered
    assert (len(grid), len(values), tables, changed_tables, len(changes)) == (79632, 252, 441, 2, 3)
    axis = set(values)
    components = {(source, component) for _, _, source, component in grid}
    assert len(components) == 316
    assert grid == {(day, SCOPE, source, component) for day in axis for source, component in components}
    original_diagnostic = ROOT / "MODERATOR_STD_FLAT_WINDOW_CANDIDATE.json"
    rule = read(original_diagnostic)
    source = checked(rule["source"], ORIGINAL)
    flat, maximum_delta = check_arithmetic(values, source)
    assert len(flat) == 64
    assert sorted(key.split("/")[0] for key in changes) == rule["proposed_changed_dates"]
    for delta in changes.values():
        assert delta == {"old": 3.932380872755568e-9, "new": 0.0}
    return {
        "status": "INDEPENDENT_COMPACT_SHADOW_VERIFIED_PRODUCTION_SWITCH_PENDING",
        "at": datetime.now(timezone.utc).isoformat(),
        "candidate": fingerprint(builder),
        "original_arithmetic_diagnostic": fingerprint(original_diagnostic),
        "source_window": fingerprint(source),
        "components": len(components),
        "unique_coordinates": len(grid),
        "verified_parquet_members_per_edition": tables,
        "identical_parquet_members": tables - changed_tables,
        "numeric_changes": changes,
        "decimal_std5_recomputed": len(values),
        "exact_flat_windows": len(flat),
        "maximum_decimal_difference": maximum_delta,
        "official_keys_added": 0,
    }


if __name__ == "__main__":
    result = verify()
    receipt = ROOT / "MODERATOR_STD5_COMPACT_SHADOW_READBACK.json"
    with receipt.open("x") as stream:
        stream.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    assert read(receipt) == result
    print(json.dumps(result, ensure_ascii=False))
