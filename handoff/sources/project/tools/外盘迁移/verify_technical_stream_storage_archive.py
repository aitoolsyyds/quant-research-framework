"""Replay only the frozen storage comparisons, without opening the numerical runtime."""

import gzip
import json
from pathlib import Path
import sys

from pyarrow.parquet import read_table


def read(path):
    return json.loads(path.read_bytes())


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    goal = Path.cwd() / "因子研究与量化选股/Goal接手推进_2026-12-03"
    old = goal / "technical_stream_encode_candidate_v1"
    new = goal / "technical_stream_encode_candidate_v2"
    sys.path.insert(0, str(new))
    from stream_encode import closure, pin

    proof = read(goal / "ROOT_STREAM_V2_STORAGE_ACCEPTANCE_V1.json")
    assert pin(proof["release"]["path"]) == proof["release"]
    assert pin(proof["result"]["path"]) == proof["result"]
    release = read(Path(proof["release"]["path"]))
    assert len(release["members"]) == proof["verified_pins"] == 27
    for ref in release["members"]:
        assert pin(ref["path"]) == ref
    baseline = read(old / "BASELINE_RESULT.json")
    stream = read(new / "STREAM_RESULT.json")
    assert baseline["keys"] == stream["keys"] == 316
    assert baseline["states"] == stream["states"] == {"FINITE": 311, "HELD": 5}
    for field in ("canonical", "rawbits_hash"):
        assert baseline[field] == stream[field]
    for group, count in (("encoded", 6), ("compact", 7)):
        assert len(baseline[group]) == len(stream[group]) == count
        for name, ref in baseline[group].items():
            other = stream[group][name]
            assert pin(ref["path"]) == ref and pin(other["path"]) == other
            first, second = (read_table(item["path"], use_threads=False) for item in (ref, other))
            assert first.equals(second, check_metadata=True)
    expected = read(new / "PLAN.json")["expected"]
    closure(pin(new / "daily_class_spool/2024-12-31.jsonl.gz"), expected)
    for filename, error in (("truncated.gz", EOFError), ("unsorted.gz", AssertionError)):
        try:
            closure(pin(new / filename), expected)
        except error:
            pass
        else:
            raise AssertionError(f"Invalid fixture appeared valid: {filename}")
    for root, phase, result in ((old, "baseline", baseline), (new, "stream", stream)):
        native = root / "native/true316.storage"
        started = read(native / f"{phase}.launch.json")
        stopped = read(native / f"{phase}.exit.json")
        assert started["identity"] == stopped["identity"]
        assert stopped["native_exit"] == 0 and stopped["pid"] == result["pid"]
    failed = old / "native/true316.storage/stream.exit.json"
    assert read(failed)["native_exit"] != 0
    assert proof["formal_credit"] == 0 and stream["new_factor_calls"] == 0
    return {"storage_keys": stream["keys"], "matching_parquet_tables": 13,
            "invalid_fixtures_rejected": 2, "prior_failed_stream_preserved": True,
            "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
