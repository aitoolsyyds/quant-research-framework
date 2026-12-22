"""Bind the existing 048/056 continuation to the one completed V3 predecessor."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from types import FunctionType

import board048 as board
import pair_predecessor as pair

HERE = board.HERE
ENTRY = Path(__file__).resolve()
INPUT = HERE / "V3_EXACT_AUTHORIZATION_INPUT.json"
JOB = board.PAIR_HOME / "controller_runs/mp36_dp56_20261208_recovered_v3"
CONTROL = board.PAIR_HOME / "PAIR_CONTROL_V3.json"
RELEASE = board.PAIR_HOME / "RELEASE_V3.json"
PAIR_FILES = {
    JOB / "RESULT.json":"6f130f199cdcb172582ec4929df52927e28032772656d468f3a832f101c3a3fa",
    JOB / "JOINT_SLOT.json":"73d5d7e3d234bf7c6acae07b5cb0cf08c7c6507a8612981be97faa83e5b3fb3f",
    CONTROL:"abe73c80371964c299df59d450b102924035f16d36b419caa275f5ef08ae0783",
    RELEASE:"6bb1f9c1da0722050069c77f5388d0a57e8e11a065c6d43d3586d65ccdeb0b20",
}
BASE_FILES = {
    HERE / "board048.py":"69342e375ae07534dc60832558f3e1e3d6ecca8f56082f974ba9367e2e048468",
    HERE / "pair_predecessor.py":"a4b7d0f6abc3d300507c4d80439d6c60471f4ee71768d818c595bda84154a35c",
    board.PLAN:"d389b09fef774b9ccd4d0eb26c2369800ec1f4b549756bd7bb1f071816f7447d",
}
pin, doc, need = board.pin, board.doc, board.need


def adapt(function, **bindings):
    return FunctionType(function.__code__, function.__globals__ | bindings,
                        function.__name__, function.__defaults__, function.__closure__)


pair_validate = adapt(pair.validate, PAIR_CONTROL=CONTROL, PAIR_RELEASE=RELEASE)
original_prepare = adapt(board.prepare, PAIR_CONTROL=CONTROL, PAIR_RELEASE=RELEASE)
slot_header = adapt(board.slot_header, __file__=str(ENTRY))


def anchored():
    for path,digest in (BASE_FILES | PAIR_FILES).items():
        need(pin(path)["sha256"] == digest, "EXACT_V3_OR_BASE_ARTIFACT_DRIFT: "+str(path))
    release = doc(pin(RELEASE))
    need(release["files"]["contract"] == pin(CONTROL)
         and release["schema"] == "MONTH36_2015_DAILY56_2023_PAIR_V3"
         and release["owner"] == str(board.PAIR_HOME), "EXACT_RECOVERED_PAIR_RELEASE")
    for ref in release["files"].values():
        need(pin(Path(ref["path"])) == ref, "V3_RELEASE_MEMBER_DRIFT: "+ref["path"])
    return {"prior_pair_result":pin(JOB / "RESULT.json"),"prior_pair_slot":pin(JOB / "JOINT_SLOT.json")}


def authorize(expected_sha):
    slot_file = board.SLOT
    need(expected_sha and slot_file.is_file(), "COORDINATOR_SLOT_MISSING")
    ref = pin(slot_file)
    need(slot_file.resolve() == slot_file and ref["sha256"] == expected_sha, "COORDINATOR_SLOT_HASH_MISMATCH")
    slot = doc(ref)
    start = slot_header(slot, datetime.fromisoformat(board.now()), pin(board.PLAN))
    expected = anchored()
    need(all(slot.get(key) == value for key,value in expected.items()), "EXACT_RECOVERED_V3_PAIR_REQUIRED")
    need(INPUT.is_file() and slot.get("authorization_input") == pin(INPUT), "EXACT_AUTHORIZATION_INPUT_REQUIRED")
    live = board.prior.lock_state()
    need(pair_validate(slot,live) <= start, "PRIOR_PAIR_RELEASE_AFTER_SLOT_START")
    return live


def plan_readback(write=False):
    need(not write, "SEALED_SCOPE_PLAN_READ_ONLY")
    return original_prepare(False)


def preflight():
    need(not board.SLOT.exists(), "ACTUAL_SLOT_ALREADY_PRESENT")
    refs = anchored()
    exact = plan_readback()
    live = board.prior.lock_state()
    drain = pair_validate(refs,live)
    args = ["/bin/ps","-axww","-o","pid=,state=,command="]
    listing = subprocess.run(args, check=True, capture_output=True, text=True).stdout
    competitors = [row for row in listing.splitlines() if str(board.OWNER) in row and
                   ("execution.py segment" in row or "pair_validation.py" in row)]
    need(not competitors, "EXACT_OWNER_NATIVE_PROCESS_ALREADY_LIVE")
    need(not board.OWNER.exists() and not board.NATIVE.exists(), "EXACT_OUTPUT_OWNER_ALREADY_USED")
    result = doc(refs["prior_pair_result"])
    order = doc(refs["prior_pair_slot"])
    predecessors = {row["scope"]:doc(row["verified_terminal_and_release"]) for row in order["predecessors"]}
    fiscal = predecessors[board.QUEUE_ORDER[1]]
    fiscal_parent = doc(fiscal["parent_wait"])
    stage = exact["source"]
    return dict(status="EXACT_V3_PREDECESSORS_AND_CROSS26_PLAN_READ_BACK", at=board.now(),
        task=board.TASK, output_owner=str(board.OWNER), physical_output=str(board.OWNER / "output"),
        physical_B_output=str(board.OWNER / "validation_output"), launcher=pin(ENTRY),
        source_plan=exact["prepared_plan"], original_producer_argv=exact["producer_argv"],
        original_validator=pin(Path(exact["native_program"]["path"]).with_name("pair_validation.py")),
        original_scheduler=exact["original_scheduler"], previous_durable_prefix=exact["durable_prefix"],
        previous_keys=exact["prefix_keys"], previous_state_samples=exact["prefix_state_samples"],
        frozen_source_pins=stage["source_pins"], offsets=stage["offsets"], factors=26, keys=stage["expected_keys"],
        fixed_state_samples=stage["fixed_state_samples"], finite_numeric_samples=0,
        quote_provider_clocks_and_strict_rank_proven=False, queue_order=board.QUEUE_ORDER,
        **refs, joint_control=pin(CONTROL), joint_release=pin(RELEASE),
        original_pair_validator=pin(Path(pair.joint_queue.__file__)), pair_closed_at=drain.isoformat(),
        pair_shared_fd_closed=result["shared_fd_closed"], pair_controller_pid=order["controller_pid"],
        pair_phase_and_B_evidence=result["business"], pair_actual_parent_waits=result["waits"],
        recovered_fiscal=dict(actual_parent_wait=fiscal["parent_wait"], parent_exit=fiscal_parent["native_exit"],
            native_terminals=fiscal["native_terminals"], recovery=fiscal["recovery"], same_inode_release=fiscal["lock_release"]),
        technical_release=predecessors[board.QUEUE_ORDER[0]]["lock_release"],
        shared_lock_observation=live, exact_owner_active_or_present=False, slot_present=False,
        shared_lock_opened=False, producer_or_B_started=False, formal_writes=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight","run","review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            original_run = adapt(board.run, authorize=authorize, prepare=plan_readback, __file__=str(ENTRY))
            result = original_run(args.slot_sha256)
        elif args.action == "review":
            result = board.review()
        else:
            result = preflight()
    except (ValueError, OSError, KeyError, RuntimeError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED", error=str(error)),ensure_ascii=False))
        return 1 if board.OWNER.exists() and (HERE / "ATTEMPT_FAILURE.json").exists() else 75
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
