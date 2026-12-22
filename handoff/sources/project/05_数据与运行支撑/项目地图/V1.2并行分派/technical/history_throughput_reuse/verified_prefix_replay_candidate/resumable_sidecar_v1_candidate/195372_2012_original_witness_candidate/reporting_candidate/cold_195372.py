"""Reconnect the actual 195372 original B to its existing frozen inventory row."""
from pathlib import Path

from legacy_b_only import bound, pin, require, successful

NATIVE, YEAR = 195372, "2012"
SCOPE = "tech265.44.2012.195372"
KEYS, OLD_KEYS, NEW_KEYS = 79_000, 76_472, 2_528
GROUP = "bucket44_remaining"
LEGACY_LOOKUP_MISSING = "FileNotFoundError(2, 'No such file or directory')"
FINAL_SHA = "bbe85afccf6c070aef4d0b8cc84965d93802f442bd1aeefa0ba7e62c945c1b51"
AUTHORITY_SHA = "30334e149f9d74e248ea4ff2039b391eb7f60502112c0550508296b9283d3a46"
COUNTS = {
    "structure": {"mode": "full", "checked": KEYS, "expected": KEYS, "differences": 0},
    "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0},
}


def true_phases(final, lane, native_root, parent_pid, shared):
    receipts = []
    for phase, role, stage in zip(final["native_original_AB"], ("compute", "check"), ("A-001", "B-001"), strict=True):
        root = native_root / "native" / stage
        launch = bound(phase["launch"], root / (role + ".launch.json"))
        waited = bound(phase["wait"], root / (role + ".exit.json"))
        worker = bound(phase["receipt"], native_root / (stage + ".json"))
        require(lane["scope"] == worker["scope"] == SCOPE and worker["task"] == stage and worker["role"] == role
                and worker["parent"] == parent_pid and successful(worker["formal_credit"])
                and waited["source"] == "OWN_SUBPROCESS_WAIT" and successful(waited["native_exit"])
                and waited["reason"] is None and waited["pid"] == launch["pid"] == worker["pid"]
                and waited["identity"] == launch["identity"] and launch["shared_lock"] == shared["path"]
                and launch["lock_fd_inherited"] is True, "195372 original phase and lease differ: " + role)
        receipts.append(worker)
    return receipts


def old_prefix(final, slot, ready, attempt, native_root, output):
    replay = bound(final["sidecar_A_readback"], native_root / "SIDECAR_READBACK_A.json")
    authority_ref = replay["authority"]
    authority = bound(authority_ref, attempt.parent / "REPLAY_AUTHORITY_V1.json")
    require(authority_ref == slot["binding"]["sidecar_authority"] and authority_ref["sha256"] == AUTHORITY_SHA
            and successful(replay["formal_credit"]), "195372 replay authority changed")
    witness_path = attempt.parent / "run-001/WITNESS_WAIT.json"
    witness = bound(authority["original_supervisor_wait"], witness_path)
    require(witness["source"] == "ACTUAL_PARENT_WAIT" and successful(witness["native_exit"]),
            "195372 original prefix witness did not exit successfully")
    require(len(authority["blocks"]) == 61 and sum(item["identity"]["keys"] for item in authority["blocks"]) == OLD_KEYS,
            "195372 retained key denominator differs")
    old = {item["commit"]["path"]: item["commit"] for item in authority["blocks"]}
    from_ready = {ref["path"]: ref for ref in ready["blocks"]}
    preserved = [event for event in replay["events"] if event["decision"] == "REUSE_ORIGINAL_CANONICAL_ATTESTATION"]
    new = [event for event in replay["events"] if event["decision"] == "ORIGINAL_NEW_BLOCK_OR_ROW_VISITOR"]
    require(len(from_ready) == len(ready["blocks"]) == 63 and len(old) == len(preserved) == 61 and len(new) == 2
            and all(from_ready.get(path) == ref for path, ref in old.items())
            and {event["original_commit"]["path"]: event["original_commit"] for event in preserved} == old,
            "195372 READY and original 61-block replay differ")
    root = output / str(NATIVE)
    for name in ("block_004", "block_000"):
        path = root / name / "COMMIT.json"
        require(str(path) not in old and bound(from_ready[str(path)], path)["keys"] == NEW_KEYS // 2,
                "195372 unexpected new block geometry")
    require(set(from_ready) - set(old) == {str(root / name / "COMMIT.json") for name in ("block_004", "block_000")},
            "195372 unexpected extra commit")
    return {"retained_old_blocks":61, "retained_old_keys":OLD_KEYS, "new_A_blocks":2, "new_A_keys":NEW_KEYS,
            "attestation":authority_ref, "witness_wait":authority["original_supervisor_wait"],
            "sidecar":final["sidecar_A_readback"]}


def apply_195372(selected, unresolved, attempt):
    board = attempt / "controller_launch"
    native_root = attempt / "2012-195372"
    final_path = board / "FINAL_READBACK.json"
    if not final_path.is_file():
        return None, unresolved
    final_ref = pin(final_path)
    final = bound(final_ref, final_path)
    require(final_ref["sha256"] == FINAL_SHA and final["status"] == "ACTUAL_195372_PARENT_AND_ORIGINAL_AB_SAME_INODE_CLOSED"
            and final["scope"] == SCOPE and (final["native_scope_keys"], final["new_keys"]) == (KEYS, NEW_KEYS)
            and successful(final["actual_parent_exit"]) and successful(final["original_numeric_samples"])
            and successful(final["formal_credit"]), "195372 exact final scope and exit required")
    slot = bound(final["slot"], attempt / "SLOT.json")
    shared = slot["predecessor"]["shared_inode"]
    parent = bound(final["actual_195372_parent"], board / "WAIT.json")
    launched = bound(parent["launch"], board / "LAUNCH.json")
    release = bound(final["same_inode_release"], board / "SAME_INODE_RELEASE.json")
    run = bound(final["native_result"], board / "RESULT.json")
    stdout = bound(parent["stdout"], board / "native.stdout")
    require(parent["stderr"] == pin(board / "native.stderr") and parent["source"] == "ACTUAL_PARENT_WAIT"
            and successful(parent["native_exit"]) and launched["source"] == "ACTUAL_CHILD_LAUNCH"
            and parent["pid"] == launched["pid"] and parent["scope"] == launched["scope"] == run["scope"] == slot["scope"] == SCOPE
            and launched["slot"] == run["slot"] == final["slot"] and launched["inherited_lease"] == run["lease"] == shared
            and stdout == run and run["status"] == "ORIGINAL_195372_A_AND_B_COMPLETED" and successful(run["formal_credit"])
            and release["parent_actual_wait"] == final["actual_195372_parent"] and release["pair_result"] == final["native_result"]
            and {key: release[key] for key in shared} == shared and release["acquired"] is release["closed"] is True
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
            "195372 actual parent and same inode recovery must agree")
    lane = bound(run["lane_result"], native_root / "LANE_RESULT.json")
    require(lane["status"] == "ACTUAL_ORIGINAL_A_AND_B_PASSED" and lane["actual"] == final["native_original_AB"]
            and lane["keys"] == KEYS and successful(lane["frozen_numeric_samples"]), "195372 original lane result differs")
    compute, review = true_phases(final, lane, native_root, parent["pid"], shared)
    ready_ref = compute["result"]["ready"]
    matches = [row for row in selected.get((NATIVE, YEAR), []) if row["group"] == GROUP and row.get("ready") == ready_ref]
    require(len(matches) == 1 and compute["result"]["complete"] is True and compute["result"]["keys"] == KEYS
            and review["result"]["counts"] == COUNTS and review["result"]["ready"] == ready_ref
            and review["result"]["native"] == NATIVE, "195372 A/READY and B full structure contract differ")
    row = matches[0]
    root = Path(row["output"])
    require(row["complete_READY"] and row["target_keys"] == row["committed_keys"] == KEYS and row["blocks"] == 63
            and all(issue == LEGACY_LOOKUP_MISSING for issue in row["issues"])
            and (not row["complete_checked"] or successful(row.get("samples"))), "195372 original frozen row not ready for zero-size numeric credit")
    top = bound(ready_ref, root / "READY.json")
    ready = bound(top["natives"][0], root / str(NATIVE) / "READY.json")
    require(top["keys"] == ready["keys"] == KEYS and top["binding"] == ready["binding"] and len(top["natives"]) == 1,
            "195372 full-scope original READY disagrees")
    prefix = old_prefix(final, slot, ready, attempt, native_root, root)
    b = final["native_original_AB"][1]
    row.update(complete_checked=True, checked_keys=KEYS, unchecked_commit_keys=0, samples=0, issues=[],
               check_proof={"pid":review["pid"],"launch":b["launch"],"exit":b["wait"],"readback":b["receipt"],
                            "parent_wait":final["actual_195372_parent"],"lease_release":final["same_inode_release"],
                            "original_retained_prefix":prefix})
    resolved = [issue for issue in unresolved if (issue.get("native"), issue.get("year"), issue.get("output"), issue.get("reason")) ==
                (NATIVE, YEAR, row["output"], LEGACY_LOOKUP_MISSING)]
    return {"native":NATIVE,"year":YEAR,"keys":KEYS,"samples":0,"formal_credit":0,
            "final":final_ref,"retained_prefix":prefix,"resolved_inventory_lookups":resolved}, [
        issue for issue in unresolved if issue not in resolved]
