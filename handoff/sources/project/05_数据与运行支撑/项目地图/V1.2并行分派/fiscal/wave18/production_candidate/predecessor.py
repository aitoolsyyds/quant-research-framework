"""Pin the actual Wave17 → Wave28 → Cross096 V3 custody chain."""
from datetime import datetime
from pathlib import Path

FISCAL = "fiscal162.201812.201901"
PAIR = ["other39-daily6.59.2023", "month61.36.2016"]
CROSS = "cross26.00.2016.segment.096_104"
TARGET = "fiscal162.201902.201903"
CHAIN = [FISCAL, PAIR, CROSS, TARGET]
ISSUER = "REF_REDACTED"


def terminal(source, resources):
    a = source.A
    evidence = source.predecessors(resources)
    source.require(evidence["controller"] == ISSUER and evidence["observed_chain"] == CHAIN[:-1],
                   "WRONG_PREDECESSOR_CHAIN")
    cross = evidence["cross26"]["current_native"]
    source.require(cross["actual_terminal_verified_by_this_preflight"],
                   "CROSS096_V3_ACTUAL_TERMINALS_REQUIRED")
    joint = evidence["joint"]
    slot = source.bound(cross["signed_slot"])
    launch, acquired, result, outer, leaving = [
        source.bound(cross[k]) for k in ("launch", "acquired", "native_result", "parent_wait", "same_inode_leaving")]
    contract_path = source.CROSS / "CONTINUATION_096_104_V3.json"
    source.require(a.checked(slot["continuation_contract"]) == contract_path, "WRONG_CROSS096_V3_CONTRACT")
    contract = a.read(contract_path)
    handoff = source.bound(contract["pair_handoff"])
    source.require(contract["schema"] == "CROSS096_COMPLETED_PAIR_CONTINUATION_V3"
                   and contract["pair_handoff"] == launch["original_pair_handoff"]
                   and slot["launcher"] == contract["launcher"] == launch["launcher"]
                   and contract["slot_path"] == cross["signed_slot"]["path"]
                   and slot["prepared_plan"] == acquired["prepared_plan"] == evidence["cross26"]["plan"]
                   and slot["queue_order"] == CHAIN[:2]
                   and slot["pair_disposition"] == "PAIR_RELEASED_BEFORE_CURRENT_SEGMENT"
                   and slot["decision"] == "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE"
                   and launch["argv"] == [str(a.PYTHON), "-B", "-u", slot["launcher"]["path"],
                       "run", "--slot-sha256", cross["signed_slot"]["sha256"]]
                   and acquired["argv"][1:] == launch["argv"][1:]
                   and Path(acquired["argv"][0]).parts[-4:] == ("Python.app", "Contents", "MacOS", "Python")
                   and outer["launch"] == cross["launch"] and outer["verification"] == cross["native_result"]
                   and result["lock_after"]["observed_open_pids"] == []
                   and result["lock_after"]["lsof_exit"] == 1
                   and cross["exact_parent_process_present"] is False
                   and set(cross["native_exits"]) == {"compute", "check"},
                   "CROSS096_V3_ORDER_OR_TERMINAL_MISMATCH")
    source.require(handoff == {key: slot[key] for key in (
        "queue_order", "pair_disposition", "fiscal_terminal", "pair_result", "pair_joint_slot",
        "pair_parent_wait", "pair_same_lock_release")}, "WRONG_ORIGINAL_PAIR_HANDOFF")
    paired = source.bound(joint["result"])
    joint_wait = source.bound(joint["actual_parent_wait"])
    joint_release = source.bound(joint["same_inode_release"])
    joint_order = source.bound(slot["pair_joint_slot"])
    fiscal = source.bound(slot["fiscal_terminal"])
    actual_release = source.WAVE17 / "moderator_native_launch/MODERATOR_SAME_LOCK_RELEASE.json"
    formal = source.WAVE17 / "formal_post_candidate/FORMAL_ACCEPTANCE.json"
    adopted = a.read(formal)
    source.require(joint_order["pair"] == PAIR
                   and joint_wait["source"] == "ACTUAL_PARENT_WAIT"
                   and joint_wait["controller_result"] == joint["result"]
                   and joint_wait["pid"] == joint_order["controller_pid"]
                   and joint_order["predecessors"][-1]["scope"] == FISCAL
                   and joint_order["predecessors"][-1]["verified_terminal_and_release"] == slot["fiscal_terminal"]
                   and a.checked(adopted["actual_native_terminal"]) == source.previous.native.FINAL,
                   "WRONG_JOINT_OR_FISCAL_PARENT")
    verified_fiscal = source.bound(adopted["actual_native_terminal"])
    original_fiscal_release = a.read(actual_release)
    # The dispatch envelope must identify the same completed parent and same held inode.
    source.require(fiscal["scope"] == FISCAL and fiscal["issuer_chat"] == ISSUER
                   and fiscal["parent_wait"] == verified_fiscal["parent_actual_wait"]
                   and fiscal["completion_evidence"] == verified_fiscal["production_verification"]
                   and fiscal["admission"] == verified_fiscal["actual_admission"]
                   and fiscal["lock_release"] == a.pin(actual_release) and fiscal["formal_receipt"] == a.pin(formal)
                   and fiscal["native_terminals"] == {phase: [row["wait"]] for phase, row in verified_fiscal["native"].items()},
                   "JOINT_FISCAL_PARENT_MISMATCH")
    for role, task, keys, samples in (("daily", PAIR[0], 67452, 72), ("month", PAIR[1], 24949, 1464)):
        leg = paired["business"][role]
        receipt = source.bound(leg["receipt"])
        exits = [source.bound(ref) for ref in leg["exits"]]
        source.require(receipt["task_id"] == task and receipt["status"] == "passed" and receipt["complete"]
                       and receipt["observed"]["counts"] == leg["coverage"]
                       and [row["phase"] for row in exits] == ["compute", "check"]
                       and all(row["native_exit"] == row["supervisor_exit"] == 0
                               and row["reason"] is None and not row["reconciled_orphan"] for row in exits)
                       and all(leg["coverage"][field]["checked"] == leg["coverage"][field]["expected"] == count
                               and leg["coverage"][field]["differences"] == 0
                               for field, count in (("structure", keys), ("numeric", samples))),
                       "JOINT_BRANCH_ACTUAL_A_B_REQUIRED")
    compute, check = [source.bound(cross["native_exits"][phase]) for phase in ("compute", "check")]
    phase_paths = [Path(cross["native_exits"][phase]["path"]).with_name(f"{phase}.launch.json")
                   for phase in ("compute", "check")]
    for path in phase_paths:
        phase_launch = a.read(path)
        source.require(Path(phase_launch["argv"][-1]).is_relative_to(Path(result["owner"])),
                       "CROSS096_PHASE_OUTSIDE_ORIGINAL_OWNER")
    actual_cross_release = source.CROSS / "moderator_096_104_launch/MODERATOR_SAME_LOCK_RELEASE.json"
    release = a.read(actual_cross_release)
    source.require(release["method"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
                   and release["native_parent_wait"] == cross["parent_wait"] and release["acquired"] is True
                   and release["closed"] is True
                   and {key: release[key] for key in ("path", "device", "inode")} == resources["shared_lock"],
                   "ACTUAL_CROSS096_EXCLUSIVE_RELEASE_REQUIRED")
    sequence = list(map(datetime.fromisoformat, (
        original_fiscal_release["closed_at"], joint_wait["at"], joint_release["closed_at"],
        slot["start_at"], launch["at"], acquired["at"], leaving["at"], outer["at"],
        release["acquired_at"], release["closed_at"])))
    source.require(sequence == sorted(sequence) and sequence[5] < datetime.fromisoformat(slot["end_at"])
                   and len({outer["pid"], compute["pid"], check["pid"]}) == 3,
                   "PREDECESSOR_TIME_OR_PID_ORDER")
    return {
        "chain": CHAIN, "wave17_formal": a.pin(formal), "wave17_native": adopted["actual_native_terminal"],
        "wave17_release": a.pin(actual_release), "joint_result": joint["result"], "joint_slot": slot["pair_joint_slot"],
        "joint_parent_wait": joint["actual_parent_wait"], "joint_release": joint["same_inode_release"],
        "joint_fiscal_envelope": slot["fiscal_terminal"], "cross_handoff": contract["pair_handoff"],
        "cross_v3_contract": slot["continuation_contract"], "cross_slot": cross["signed_slot"],
        "cross_acquisition": cross["acquired"], "cross_parent_launch": cross["launch"],
        "cross_parent_wait": cross["parent_wait"], "cross_result": cross["native_result"],
        "cross_leaving": cross["same_inode_leaving"], "cross_child_waits": cross["native_exits"],
        "cross_child_launches": [a.pin(path) for path in phase_paths],
        "cross_exclusive_release": a.pin(actual_cross_release), "cross_release_at": release["closed_at"],
        "cross_parent_wait_at": outer["at"], "original_inode": resources["shared_lock"],
    }
