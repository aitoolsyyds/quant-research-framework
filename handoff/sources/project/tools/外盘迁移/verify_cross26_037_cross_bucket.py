"""Read back retained single-037 same-bucket and cross-bucket diagnostics."""

from hashlib import file_digest
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def bound(ref):
    path = Path(ref["path"])
    with path.open("rb") as stream:
        assert file_digest(stream, "sha256").hexdigest() == ref["sha256"], path
    assert path.stat().st_size == ref["bytes"], path
    return path


def state(ref):
    return read(bound(read(bound(ref))["exact_state"]))


def native(launch, exit_ref):
    started = read(bound(launch))
    stopped = read(bound(exit_ref))
    assert started["identity"] == stopped["identity"] and stopped["native_exit"] == 0


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    goal = Path.cwd() / "因子研究与量化选股/Goal接手推进_2026-12-03"
    same = goal / "cross26_node_miss_cache_candidate_v1"
    cross = goal / "cross26_node_crossbucket05_candidate_v1"
    single_proof = read(same / "ROOT_REAL_DIAGNOSTIC_ACCEPTANCE.json")
    cross_proof = read(cross / "ROOT_REAL_CROSS_BUCKET_DIAGNOSTIC_ACCEPTANCE.json")
    for proof in (single_proof, cross_proof):
        assert proof["formal_credit"] == 0 and proof["production_adopted"] is False
    base = state(single_proof["results"]["baseline"])
    assert state(single_proof["results"]["coldhit"]) == base
    for item in single_proof["native"].values():
        native(item["launch"], item["exit"])
    native(cross_proof["native_launch"], cross_proof["native_exit"])
    replay = state(cross_proof["result"])
    assert replay["full_state"] == base["full_state"]
    comparison = read(bound(cross_proof["comparison"]))
    original = comparison["original_partial_checker"]
    ready = read(bound(original["partial_ready"]))
    for ref in ready["files"]:
        bound(ref)
    checker = read(bound(original["receipt"]))
    assert checker["complete"] is False and checker["differences"] == 0
    assert checker["independent_samples"] == 1 and checker["full_keys"] == 30
    sys.path.insert(0, str(cross))
    from compare import derived_rows

    plan = read(cross / "PLAN.json")
    assert derived_rows(base, base["rows"], plan["baseline_output_names"]) == base["rows"]
    assert derived_rows(base, base["rows"], plan["output_names"]) == replay["rows"]
    assert len(base["rows"]) == 39 and len(replay["rows"]) == 30
    return {"baseline_rows": 39, "cross_bucket_rows": 30, "finite_arithmetic_samples": 0,
            "full_state_equal": True, "production_adopted": False}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
