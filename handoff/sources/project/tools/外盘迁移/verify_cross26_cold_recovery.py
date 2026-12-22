"""Verify retained Cross26 cache pairs and terminal evidence without resuming compute."""

from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def check_exit(path, expected):
    prefix = path.name.removesuffix(".exit.json")
    launch = read(path.with_name(prefix + ".launch.json"))
    exit_receipt = read(path)
    assert launch["identity"] == exit_receipt["identity"]
    assert exit_receipt["native_exit"] == expected


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    project = Path.cwd()
    goal = project / "因子研究与量化选股/Goal接手推进_2026-12-03"
    replay = goal / "cross26_037_snapshot_publish_memory_v1"
    recovery = goal / "cross26_037_memory_recovery_execution_v1"
    cold = goal / "cross26_037_cold_restore_memory_audit_v1"
    original = goal / "cross26_node_miss_cache_candidate_v1"

    spec = spec_from_file_location("cross26_original_pin_reader", replay / "transaction.py")
    tx = module_from_spec(spec)
    spec.loader.exec_module(tx)
    plan = read(recovery / "PLAN.json")
    mirror_root = recovery / "readonly_reuse"
    mappings = [(tx.checked(row["original"]), tx.checked(row["mirror"])) for row in plan["readonly_mapping"]]
    mappings.append((original / "baseline/RESULT.json", mirror_root / "baseline/RESULT.json"))
    assert len(mappings) == 10
    for first, second in mappings:
        for key in ("sha256", "bytes"):
            assert tx.pin(first)[key] == tx.pin(second)[key]
        # Confirm inode identity whenever both sides are on the same device.
        if first.stat().st_dev == second.stat().st_dev:
            assert first.samefile(second), second

    failure = read(recovery / "FAILED.json")
    assert failure["status"] == "FAILED_NO_CHECK_WITHOUT_ACCEPTED_COMPUTE"
    assert failure["formal_posted"] is False and failure["check_launch_exists"] is False
    attempts = list((recovery / "native").glob("*/compute.exit.json"))
    assert len(attempts) == 1
    check_exit(attempts[0], -15)

    result = read(cold / "RESULT.json")
    ref = read(cold / "PLAN.json")["last_unfinished_readonly_cache"]
    assert result["source"] == ref
    tx.checked(ref)
    assert result["status"] == "ORIGINAL_VALIDATION_RESTORE_STATE_EXACT_NO_FACTOR"
    assert result["before_equal"] and result["key_equal"] and result["whole_after_equal"]
    assert result["real_factor_calls"] == 0 and result["production_memory_solved"] is False
    exits = list((cold / "native").glob("*/*.exit.json"))
    assert len(exits) == 1
    check_exit(exits[0], 0)
    return {"cache_pairs": 9, "baseline_pairs": 1,
            "same_inode_pairs": sum(first.samefile(second) for first, second in mappings),
            "cold_replay_verified": True, "failed_compute_preserved": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
