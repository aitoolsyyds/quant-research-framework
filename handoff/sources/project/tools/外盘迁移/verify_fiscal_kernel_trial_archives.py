"""Replay the frozen artificial fiscal bucket receipts without accessing real inputs."""
from collections import Counter, defaultdict
import gzip
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def pin(path, ref):
    with path.open("rb") as stream:
        return path.stat().st_size == ref["bytes"] and file_digest(stream, "sha256").hexdigest() == ref["sha256"]


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    manifest = read(source.parent / "delivery_manifest.json")
    files = manifest.get("own_members") or manifest["members"]
    expected = {Path(ref["path"]): ref for name, ref in files.items() if name.startswith("artificial_v1/")}
    assert set(path for path in source.rglob("*") if path.is_file()) == expected.keys()
    assert all(pin(path, ref) for path, ref in expected.items())
    initial_exit = int((source.parent / "artificial.exit").read_text())
    recovered = source.parent / "artificial_verified.exit"
    final_exit = int(recovered.read_text()) if recovered.exists() else initial_exit
    assert final_exit == 0
    report_path = source / "result.json"
    report = read(report_path if report_path.exists() else source / "artificial_result.json")
    assert report["status"].endswith("_PASS")
    cases = defaultdict(set)
    state_counts = Counter()
    receipts = 0
    for path in sorted(source.rglob("*.commit.json")):
        commit = read(path)
        payload = Path(commit["payload"]["path"])
        assert payload.parent == path.parent and pin(payload, commit["payload"])
        keys = set()
        states = Counter()
        with gzip.open(payload, "rt") as rows:
            for line in rows:
                row = json.loads(line)
                key = tuple(row[field] for field in ("security_id", "source_id", "period_id", "component_id"))
                assert key not in keys
                keys.add(key)
                states[row["state"]] += 1
        cases[path.parent].update(keys)
        assert sha256("".join("\t".join(key) + "\n" for key in sorted(keys)).encode()).hexdigest() == commit["expected_keys_sha256"]
        assert len(keys) == commit["keys"] and states == commit["states"]
        state_counts.update(states)
        receipts += 1
    assert receipts > 0 and sum(state_counts.values()) == sum(len(keys) for keys in cases.values())
    return {"files": len(expected), "bytes": sum(ref["bytes"] for ref in expected.values()),
            "case_buckets": receipts, "case_keys": sum(state_counts.values()), "states": dict(state_counts),
            "frozen_test_status": report["status"], "recorded_test_checks": len(report["checks"]),
            "recorded_initial_exit": initial_exit, "recorded_final_exit": final_exit}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))
