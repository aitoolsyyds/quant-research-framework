"""Reconnect the two completed cold-resume checks to the frozen inventory rows."""

from pathlib import Path

from legacy_b_only import bound, pin, require, successful


LANES = {
    "188808": ("2010", "bucket08", "tech265.8.2010.188808", "ACTUAL_188808_ORIGINAL_A_B_PASSED", "results"),
    "198252": ("2011", "bucket44_2011", "tech265.44.2011.198252", "ACTUAL_ORIGINAL_A_AND_B_PASSED", "actual"),
}
KEYS = 79_632
LEGACY_LOOKUP_MISSING = "FileNotFoundError(2, 'No such file or directory')"


def apply_paired_receipts(selected, unresolved, attempt):
    pair_path = attempt / "RUN" / "PAIR_RESULT.json"
    release_path = pair_path.with_name("SAME_INODE_RELEASE.json")
    if not release_path.is_file():
        return None, unresolved
    launch_path = attempt / "COORDINATOR_LAUNCH.json"
    wait_path = attempt / "COORDINATOR_NATIVE_WAIT.json"
    launch = bound(pin(launch_path), launch_path)
    wait = bound(pin(wait_path), wait_path)
    pair_ref = bound(wait["stdout"], attempt / "coordinator.stdout")
    pair = bound(pair_ref, pair_path)
    release = bound(pin(release_path), release_path)
    require(launch["pid"] == wait["pid"] and successful(wait["actual_exit"])
            and pair["status"] == "BOTH_ORIGINAL_LANES_PASSED" and pair["formal_credit"] == 0
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["closed"] is True
            and release["pair_result"] == pair_ref and release["lease"] == pair["lease"] == launch["lock"]
            and pair["slot"] == launch["slot"] and set(pair["lanes"]) == set(LANES),
            "Paired continuation has no matching actual parent and lease release")

    covered = []
    resolved = []
    expected_counts = {
        "structure": {"mode": "full", "checked": KEYS, "expected": KEYS, "differences": 0},
        "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0},
    }
    for identifier, (year, group, scope, status, phases) in LANES.items():
        native = int(identifier)
        lane = pair["lanes"][identifier]
        parent = bound(lane["actual_parent_wait"], pair_path.parent / identifier / "WAIT.json")
        lane_ref = lane["original_lane_result"]
        lane_path = Path(lane_ref["path"])
        result = bound(lane_ref, lane_path)
        require(lane["scope"] == scope == result.get("scope", scope) and lane["success"] is True
                and parent["source"] == "ACTUAL_PARENT_WAIT" and successful(parent["native_exit"])
                and result["status"] == status and result["keys"] == KEYS
                and result["frozen_numeric_samples"] == 0 and len(result[phases]) == 2,
                f"Missing original per-security resume outcome: {identifier}")

        ready = None
        for mode, phase in zip(("compute", "check"), result[phases], strict=True):
            phase_launch = bound(phase["launch"], Path(phase["launch"]["path"]))
            phase_wait = bound(phase["wait"], Path(phase["wait"]["path"]))
            worker = bound(phase["receipt"], lane_path.with_name("A-001.json" if mode == "compute" else "B-001.json"))
            require(phase["wait"] == lane["original_native_waits"][mode]
                    and phase_wait["source"] == "OWN_SUBPROCESS_WAIT" and successful(phase_wait["native_exit"])
                    and phase_wait["pid"] == phase_launch["pid"] == worker["pid"]
                    and phase_wait["identity"] == phase_launch["identity"] and worker["parent"] == parent["pid"]
                    and worker["scope"] == scope and worker["role"] == mode,
                    f"Original {mode} receipt disagrees with process wait: {identifier}")
            if mode == "compute":
                ready = worker["result"]["ready"]
                require(worker["result"]["complete"] is True and worker["result"]["keys"] == KEYS,
                        f"Original calculation did not produce the full year: {identifier}")
            else:
                require(worker["result"]["counts"] == expected_counts and worker["result"]["ready"] == ready
                        and worker["result"]["native"] == native, f"Original check changed scope: {identifier}")

        rows = selected.get((native, year), [])
        matches = [row for row in rows if row["group"] == group and row.get("ready") == ready]
        require(len(matches) == 1, f"No unique frozen row for original resume: {identifier}")
        row = matches[0]
        require(Path(ready["path"]) == Path(row["output"]) / "READY.json" and row.get("complete_READY")
                and row["target_keys"] == row["committed_keys"] == KEYS and row["blocks"] == 63
                and all(issue == LEGACY_LOOKUP_MISSING for issue in row["issues"]),
                f"Frozen inventory differs from original resume: {identifier}")
        if row["issues"]:
            resolved.extend(item for item in unresolved if item["native"] == native and item["year"] == year
                            and item["output"] == row["output"] and item["reason"] == LEGACY_LOOKUP_MISSING)
        row.update(complete_checked=True, checked_keys=KEYS, unchecked_commit_keys=0, samples=0, issues=[],
                   check_proof={"pid": phase_wait["pid"], "launch": phase["launch"], "exit": phase["wait"],
                                "readback": phase["receipt"], "parent_wait": lane["actual_parent_wait"],
                                "pair_result": pair_ref, "lease_release": pin(release_path)})
        covered.append({"native": native, "year": year, "keys": KEYS, "samples": 0})
    return {"securities": covered, "formal_credit": 0, "resolved_inventory_lookups": resolved}, [
        item for item in unresolved if item not in resolved
    ]
