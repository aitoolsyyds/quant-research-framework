"""Check every sealed STD5 output independently of the native checker."""

from csv import DictReader
from datetime import datetime
from decimal import Decimal, localcontext
from gzip import open as gzip_open
from hashlib import file_digest
from itertools import combinations
import json
from pathlib import Path
from struct import pack, unpack

from pyarrow.parquet import ParquetFile


HERE = Path(__file__).resolve().parent
LANE = HERE.parent
OUTPUT = LANE / "outputs/native_year"
KEY = ("period_id", "security_id", "source_id", "component_id")
VALUES = ("status", "raw_tag", "raw_bits", "raw_integer")
STD = ("QLIB::STD", "QLIB::STD")
TOLERANCE = Decimal("1e-12")


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def exact(ref):
    path = Path(ref["path"])
    assert path.resolve(strict=True) == path and pin(path) == ref, path
    return path


def values(reference):
    rows = ParquetFile(exact(reference)).read(columns=[*KEY, *VALUES]).to_pylist()
    result = {tuple(row[key] for key in KEY): tuple(row[field] for field in VALUES) for row in rows}
    assert len(rows) == len(result) == 1264
    return result


def verify():
    release = read(LANE / "RELEASE.json")
    request = read(LANE / "REQUEST.json")
    worker_exit = read(HERE / "WAIT.json")
    lock_release = read(HERE / "RELEASE.json")
    assert worker_exit["native_exit"] == 0 and worker_exit["source"] == "ACTUAL_PARENT_WAIT"
    assert lock_release["native_wait"] == pin(HERE / "WAIT.json")
    assert lock_release["same_inode_reacquired_and_closed"] is True
    assert datetime.fromisoformat(lock_release["at"]) >= datetime.fromisoformat(worker_exit["at"])

    publication = read(OUTPUT / "READY.json")
    security, = publication["natives"]
    native = read(exact(security))
    assert publication["keys"] == native["keys"] == 79632 and len(native["blocks"]) == 63
    native_root = Path(security["path"]).parent
    assert native_root == OUTPUT / "192707"

    source = exact(release["frozen_frame"]["data"])
    cells = ParquetFile(source).read(columns=[
        "date", "native_security_id", "close", "close_purpose_quality_ready", "close_domain_ready",
    ]).to_pylist()
    closes = {row["date"].isoformat(): row for row in cells}
    assert {row["native_security_id"] for row in cells} == {192707} and len(closes) == len(cells)
    with gzip_open(exact(request["calendar"]), "rt", newline="") as stream:
        sessions = [row["session_date"] for row in DictReader(stream)]
    assert sessions == sorted(set(sessions))
    calendar = {day: position for position, day in enumerate(sessions)}
    prescribed = read(LANE / "STD_EXPECTED.json")
    announced = {stem["key"][0]: stem for stem in prescribed["rows"]}
    assert prescribed["source"] == pin(source) and len(announced) == 252

    samples, changes, max_error = {}, {}, Decimal(0)
    with localcontext() as context:
        context.prec = 90
        for position, ref in enumerate(native["blocks"]):
            commit_path = exact(ref)
            new = read(commit_path)
            assert commit_path.parent.parent == native_root and new["native"] == 192707
            assert new["binding"] == publication["binding"] and new["keys"] == 1264
            assert int(commit_path.parent.name.rsplit("_", 1)[-1]) == 248 - 4 * position
            assert len(new["tables"]) == 7
            for member in new["tables"].values():
                assert exact(member).parent == commit_path.parent
            old_rows = values(release["original_compact_files"][position]["facts"])
            new_rows = values(new["tables"]["facts"])
            assert old_rows.keys() == new_rows.keys() and {key[0] for key in new_rows} == set(new["dates"])
            for key, row in new_rows.items():
                assert row[0] == old_rows[key][0]
                if key[2:] != STD:
                    assert row == old_rows[key], key
                    continue
                day = key[0]
                assert day not in samples and key[1] == "SHARADAR:192707" and row[0:2] == ("FINITE", 2)
                at = calendar[day]
                window = sessions[at - 4:at + 1]
                prices = [closes[item] for item in window]
                assert len(prices) == 5 and all(cell["close"] > 0 and cell["close_purpose_quality_ready"]
                                               and cell["close_domain_ready"] for cell in prices)
                exact_prices = [Decimal.from_float(cell["close"]) for cell in prices]
                sample_std = (sum((left - right) ** 2 for left, right in combinations(exact_prices, 2)) / 20).sqrt()
                expected = sample_std / exact_prices[-1]
                observed = Decimal.from_float(unpack(">d", pack(">Q", row[2]))[0])
                error = abs(expected - observed)
                max_error = max(error, max_error)
                assert error <= TOLERANCE * (1 + abs(expected)), key
                assert announced[day]["sessions"] == window
                assert abs(expected - Decimal(announced[day]["decimal"])) <= Decimal("1e-68")
                if row != old_rows[key]:
                    original = unpack(">d", pack(">Q", old_rows[key][2]))[0]
                    changes[day] = {"old": original, "new": float(observed)}
                samples[day] = {"expected": str(expected), "observed": str(observed), "days": window}
    assert samples.keys() == announced.keys() and changes == release["expected_numeric_changes"]
    return {"status": "PASS_FULL_NATIVE_STD5_PAIRWISE_READBACK", "native_keys": publication["keys"],
            "segments": len(native["blocks"]), "std_samples": len(samples), "maximum_error": str(max_error),
            "raw_changes": changes, "checked_samples": samples, "original_source": pin(source),
            "publication": pin(OUTPUT / "READY.json"), "actual_wait": pin(HERE / "WAIT.json"),
            "shared_lock_release": pin(HERE / "RELEASE.json")}


if __name__ == "__main__":
    proof = HERE / "MODERATOR_COMPLETE_STD5_READBACK.json"
    result = verify()
    with proof.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(proof)
