"""Isolated mechanics test only; never imports or opens the production lock or its numeric inputs."""
from fractions import Fraction
import json
import os
from pathlib import Path
from threading import Event
import sys

CODE = Path(__file__).resolve()
HERE = CODE.parent
sys.path.insert(0, str(HERE.parents[1]))
import run_pair
from early_b import CODE as EARLY_CODE

A = run_pair.A
HOME = Path(os.environ["EARLY_B_FIXTURE_ROOT"]).resolve()
assert HOME.is_relative_to(HERE / "fixtures") and HOME != HERE / "fixtures"
RUN, OUT, STAGING = HOME / "run", HOME / "run/output", HOME / "stage.json"
SCOPE = "fixture.fiscal162.201804.201805"
PERIODS = ["201804", "201805"]
A.HEAVY = HOME / "synthetic.lock"


def memory_available():
    return 8 * 2**30


def compare_frozen_month(period, stage, commits):
    if os.environ.get("EARLY_B_FIXTURE_MODE") == "interrupted":
        (HOME/"fixture-interruption").touch(exist_ok=False)
        sys.exit(13)
    values = []
    for i, ref in commits.items():
        bucket = A.read(A.checked(ref))
        payload = A.read(A.checked(bucket["files"]["facts"]))
        values.extend((i, Fraction(value)) for value in payload["values"])
    wanted = A.read(A.checked(stage["expected"][period]["expected_rows"]))
    assert values == [(i, Fraction(value)) for i, value in wanted["expected"]]
    return {"status": "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES",
            "period": period, "keys": len(values), "states": {"FINITE": len(values)}, "sources": 162,
            "independent_cases": len(values), "difference_count": 0, "difference_fields": {}, "examples": [],
            "strictPIT": False, "all_keys_independent_arithmetic": False, "effects": False}


def dummy_producer(fd, sha):
    # This actor emits synthetic rational-number data only in its supplied fixture namespace.
    device = os.fstat(fd)
    group, ident = A.process_identity(os.getpid())
    A.save(RUN / "compute.identity.json", {"at": A.now(), "pid": os.getpid(), "ppid": os.getppid(),
           "pgid": group, "start_identity": ident, "staged_sha256": sha,
           "inherited_lock_inode": device.st_ino, "inherited_lock_device": device.st_dev})
    stage = A.read(STAGING)
    A.save(OUT / "attempt.json", {"origin": "REAL", "pid": os.getpid(), "plan": stage["policy"],
                                "release": stage["policy"]})
    items = []
    period = PERIODS[0]
    for i in range(64):
        b = OUT / f"period={period}" / f"bucket={i:02}"
        b.mkdir(parents=True)
        count = 46 if i < 36 else 45
        files = {}
        for kind in sorted(A.E.FILES):
            path = b / f"{kind}.parquet"
            A.save(path, {"values": [str(Fraction(i, n+1)) for n in range(count)]} if kind=="facts" else {"fixture": kind})
            files[kind] = A.pin(path)
        digest = A.digest([i, count])
        commit = b/"commit.json"
        A.save(commit, {"status": "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED", "bucket": i, "period": period,
                       "decision_at": stage["calendar"][period]["decision_at"], "origin": "REAL",
                       "keys": count, "samples": count, "typed_rows_sha256": digest, "files": files})
        items.append({"bucket": i, "keys": count, "sample_keys": count, "typed_rows_sha256": digest,
                      "commit": A.pin(commit)})
    total = sum(i["keys"] for i in items)
    month = {"keys": total, "states": {"FINITE": total}, "retained_buckets": 0, "new_buckets": 64, "buckets": items}
    A.save(OUT/f"commit_{period}.json", month)
    for _ in range(250):
        if (HOME/"finish_producer").is_file():
            break
        Event().wait(0.04)
    else:
        sys.exit(88)
    product = OUT/"result.json"
    A.save(product, {"months": {period: month}, "prepared_objects": 709, "prepared_bytes": 350760923,
                     "original_inputs": 0, "independent_answer_reads": 0})
    A.save(OUT/"RESULT_READY.json", {"status": "PRODUCED_AWAITING_INDEPENDENT_CHECK", "native_scope": SCOPE,
           "policy": stage["policy"], "effects": False, "result": A.pin(product),
           "commits": {period: {"pending": [], "uncommitted": [],
                               "commits": {str(i): item["commit"] for i,item in enumerate(items)}}}})
    return int(os.environ.get("EARLY_B_FIXTURE_PRODUCER_EXIT", "0"))


if __name__ == "__main__":
    assert len(sys.argv) == 5 and sys.argv[1:3] == ["child", "compute"]
    sys.exit(dummy_producer(int(sys.argv[3]), sys.argv[4]))
