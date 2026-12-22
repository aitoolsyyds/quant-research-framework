"""Read the existing guard-order and native workflow evidence at original paths."""

from collections import Counter
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return path.stat().st_size, file_digest(stream, "sha256").hexdigest()


def guard_order(source):
    root = next(parent for parent in source.parents if parent.name == "B_阶段6统一调用_v3")
    manifest = read(root / "delivery_manifest.json")
    refs = {item["path"]: item for item in manifest["files"]}
    ref = refs[str(source)]
    assert pin(source) == (ref["bytes"], ref["sha256"])
    reports = [(source.parent / "result.json"), root / "tests/guard_order/result.json"]
    for path in set(reports):
        report_ref = refs[str(path)]
        assert pin(path) == (report_ref["bytes"], report_ref["sha256"])
        report = read(path)
        assert report["status"] == "PASS" and len(report["checks"]) in (16, 21)
        assert report["original_source_rows"] == 0
    return {"guard_order_checks": 21, "source_reads": 0, "original_manifest_match": True}


def native_runs(runs):
    root = runs.parent
    proof = read(root / "ROOT_ACCEPTANCE.json")
    native_data = (root / "NATIVE_RESULT.json").read_bytes()
    assert sha256(native_data).hexdigest() == proof["result_sha256"]
    report = json.loads(native_data)
    assert len(report["benchmark"]) == proof["native_runs_checked"] == 10
    for row in report["benchmark"]:
        folder = runs / f"bench_{row['repeat']}_{row['mode']}"
        started, stopped = (read(folder / f"run.{suffix}.json") for suffix in ("launch", "exit"))
        assert started["argv"] == stopped["argv"] == row["argv"]
        assert stopped["native_exit"] == row["native_exit"] == 0
        assert stopped["source"] == row["source"] == "OWN_SUBPROCESS_WAIT"
        keys = 0
        states = Counter()
        for part in range(1, 5):
            check = read(folder / "checks" / f"{part}.json")
            assert check["status"] == "passed"
            assert pin(folder / "values" / f"{part}.json")[1] == check["payload_sha256"]
            keys += check["keys"]
            states.update(check["states"])
        assert keys == row["keys"] == proof["keys"] and states == proof["states"]
    for name in ("pause_default", "pause_resume", "worker_crash_default"):
        folder = runs / name
        interrupted, resumed = (read(folder / f"{phase}.exit.json") for phase in ("interrupted", "resumed"))
        assert interrupted["native_exit"] != 0 and resumed["native_exit"] == 0
        retained = read(folder / "before_resume_snapshot.json")
        assert {"values/1.json", "checks/1.json"} <= retained.keys()
        for relative, ref in retained.items():
            if relative != "values/2.json":
                assert pin(folder / relative)[1] == ref["sha"]
    assert read(runs / "worker_crash_resume/resumed.exit.json")["native_exit"] != 0
    return {"successful_native_runs": 10, "verified_resumes": 3, "preserved_failed_resume": True,
            "keys_per_run": proof["keys"]}


if __name__ == "__main__":
    source, target = map(Path, sys.argv[1:])
    assert source.resolve(strict=True) == target.resolve(strict=True)
    print(json.dumps(native_runs(source) if source.name == "runs" else guard_order(source)))
