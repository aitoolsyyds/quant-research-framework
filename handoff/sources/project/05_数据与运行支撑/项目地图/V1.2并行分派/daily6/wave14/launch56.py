"""Bind the original paired daily runner to exactly OTHER39 daily6 56/2023."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("_daily56_exact_preflight", HERE / "preflight56.py")
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)
D, S, R, W = P.D, P.S, P.R, P.W
old, scope = P.previous, P.scope
TASK, BOARD, FROZEN = P.TASK, P.BOARD, P.FROZEN
OUT = BOARD / "outputs/real_first"
MATERIAL = HERE / "START_CANDIDATE.json"
PREVIEW = HERE / "PREFLIGHT.json"
RESULT = HERE / "NATIVE_RESULT.json"
PHASES = old.PHASES
require = old.require


def atomic_bytes(path, data):
    scope(old.atomic_bytes, {"HERE": HERE, "BOARD": BOARD})(path, data)


def atomic_json(path, value):
    scope(old.atomic_json, {"atomic_bytes": atomic_bytes})(path, value)


def formal_position():
    return P.official_position()


def prospective_binding():
    formal = formal_position()
    proof = W.checked(S.pin(PREVIEW))
    previous = proof["official"]
    require(proof["status"] == "PASS_DAILY56_FORMAL_AND_ORIGINAL_READONLY_PLAN" and proof["scope"] == TASK
            and (proof["keys"], proof["B_samples"], proof["frame_count"]) == (P.KEYS, P.SAMPLES, P.FRAMES)
            and all(formal[name] == previous[name] for name in
                    ("current_earliest", "formal_55", "formal_55_acceptance", "prior_axis", "frozen_queue")),
            "DAY56_FORMAL_ORDER_OR_READONLY_PLAN_DRIFT")
    native = proof["original_native"]
    exact = native["dry_runs"]["exact_registry"]
    denied = native["dry_runs"]["legacy_registry"]
    require(native["isolated"] and not native["native_production_launched"] and
            W.checked(exact["exit"])["native_exit"] == 0 and W.checked(denied["exit"])["native_exit"] == 2,
            "DAY56_ORIGINAL_NATIVE_CONTROL_PLAN")
    installed = proof["installed"]
    installed_plan = W.checked(proof["installed_native"]["stdout"])
    S.verify_pins([installed[name] for name in ("entry", "manifest", "scheduler")])
    require(installed_plan["dry_run"] and installed_plan["tasks"] == exact["body"]["tasks"],
            "DAY56_INSTALLED_NATIVE_PLAN_DRIFT")
    one, = W.checked(native["config"])["tasks"]
    require(one["id"] == TASK and one["resume_policy"] == "fresh_only" and one["max_attempts"] == 1,
            "DAY56_ORIGINAL_ATTEMPT_BOUNDARY")
    _, _, plan, _, _, refs, files = P.input_plan()
    require(list(files.values()) == proof["readset"]["hashes"] and len(files) == 30, "DAY56_APPROVED_INPUT_BOUNDARY")
    S.verify_pins([*refs, *one["inputs"]])
    for ref in plan["parts"]:
        require(Path(ref["path"]).stat().st_size == ref["bytes"], "DAY56_PREPARED_FILE_LENGTH")
    prior = W.checked(formal["prior_native_55"])
    scheduler = W.checked(W.checked(prior["scheduler_exit"])["launch"])
    require(scheduler["argv"][3] == installed["scheduler"]["path"], "DAY55_PRIOR_INSTALLED_RUNTIME")
    require(BOARD.resolve() == BOARD and OUT.resolve() == OUT, "DAY56_PHYSICAL_OWNER_BOUNDARY")
    reused = W.checked(S.pin(old.MATERIAL))
    return dict(status="CANDIDATE_AWAITING_CONTROLLER_SLOT", scope=TASK, board=str(BOARD), output=str(OUT),
                native_state=str(BOARD / "state"), private_scheduler_lock=str(BOARD / "state/scheduler.lock"),
                original_queue=formal["frozen_queue"], official_55=formal["formal_55"]["evidence"],
                acceptance_55=formal["formal_55_acceptance"], prior_pair_terminal=formal["prior_pair_terminal"],
                native_control=exact["exit"], readonly_preflight=S.pin(PREVIEW), input_refs=list(files.values()),
                exact_inputs=one["inputs"], cache=plan["parts"], caps=plan["caps"], keys=P.KEYS, B_samples=P.SAMPLES,
                installed=installed, prior_run=formal["prior_native_55"], prior_launcher=S.pin(P.W13 / "launch55.py"),
                launcher=S.pin(HERE / "launch56.py"), original_prepare_source=reused["original_prepare_source"],
                recovery_source=reused["recovery_source"], shared_lock_path=str(R.LOCK), formal_write_authorized=False)


def predecessor_facts():
    current = formal_position()
    prior = W.checked(current["formal_55"]["evidence"])
    pair = W.checked(current["prior_pair_terminal"])
    joint = W.checked(S.pin(P.PAIR / "JOINT_SLOT.json"))
    owner = W.checked(pair["acquisition"])
    lock = R.LOCK.stat()
    require(owner["pid"] == joint["controller_pid"] == joint["controller_identity"][0]
            and joint["pair"] == [P.PRIOR, "month61.33.2015"] and owner["lock"] == str(R.LOCK)
            and (owner["device"], owner["inode"]) == (lock.st_dev, lock.st_ino),
            "DAY55_PRIOR_JOINT_CONTROLLER_OR_LOCK_INODE")
    require(not D.previous_observer.exact_pid(owner["pid"], joint["controller_identity"]),
            "DAY55_PRIOR_JOINT_PARENT_STILL_ACTIVE")
    native = {}
    for role, ref in zip(("compute", "check"), prior["native_exits"], strict=True):
        phase = W.checked(ref)
        require(phase["phase"] == role and type(phase["native_exit"]) is int
                and phase["native_exit"] == phase["supervisor_exit"] == 0 and phase["reason"] is None,
                "DAY55_PRIOR_REAL_CALCULATION_OR_B_EXIT")
        native[role] = [ref]
    return dict(scope=P.PRIOR, pid=owner["pid"], identity=joint["controller_identity"],
                completion_evidence=current["prior_pair_terminal"], native_terminals=native,
                daily_outer_wait=current["prior_daily_wait"], formal_receipt=current["formal_55_acceptance"])


def checked_predecessors(slot):
    # Keep the Day55 binding and disposition checks against Day56's real predecessor.
    return scope(old.checked_predecessors, {"P": P, "predecessor_facts": predecessor_facts})(slot)


def checked_slot(path, digest, bound):
    return scope(old.checked_slot, {"TASK": TASK, "BOARD": BOARD, "MATERIAL": MATERIAL})(path, digest, bound)


def board_runner():
    return scope(old.board_runner, {"HERE": HERE, "BOARD": BOARD, "FROZEN": FROZEN, "TASK": TASK, "P": P,
                                    "formal_position": formal_position, "atomic_json": atomic_json})()


def claim_owner(owner, token):
    return scope(old.claim_owner, {"HERE": HERE, "BOARD": BOARD})(owner, token)


def materialize_controls(runner, bound, fd):
    return scope(old.materialize_controls, {"__file__": __file__, "BOARD": BOARD, "FROZEN": FROZEN, "TASK": TASK,
        "atomic_bytes": atomic_bytes, "atomic_json": atomic_json})(runner, bound, fd)


def run(args):
    wrapped = scope(old.guarded_run, {"HERE": HERE, "BOARD": BOARD, "TASK": TASK, "OUT": OUT, "RESULT": RESULT,
        "MATERIAL": MATERIAL, "formal_position": formal_position, "prospective_binding": prospective_binding,
        "checked_slot": checked_slot, "checked_predecessors": checked_predecessors, "board_runner": board_runner,
        "claim_owner": claim_owner, "atomic_json": atomic_json, "materialize_controls": materialize_controls})
    try:
        wrapped(args)
    except Exception as error:
        marker = BOARD / "native/scheduler.launch.json"
        receipt = HERE / f"REFUSAL_OR_FAILURE_{os.getpid()}.json"
        atomic_json(receipt, dict(at=R.now(), scope=TASK, error=str(error), slot=str(args.slot),
                 scheduler_started_receipt=S.pin(marker) if marker.is_file() else None,
                 native_result_present=RESULT.is_file(), preserved_board=str(BOARD), formal_written=False))
        print(json.dumps(S.pin(receipt), ensure_ascii=False), file=sys.stderr)
        raise


def verify():
    bound = prospective_binding()
    atomic_json(MATERIAL, bound)
    output = HERE / "PAIR_DAILY_BINDING.json"
    daily = dict(scope=TASK, owner=str(BOARD), state=bound["native_state"], output=bound["output"],
                 private_lock=bound["private_scheduler_lock"], keys=P.KEYS, samples=P.SAMPLES,
                 staging=S.pin(MATERIAL), launcher=bound["launcher"], native_control=bound["native_control"])
    atomic_json(output, dict(daily=daily, installed=bound["installed"], lock=str(R.LOCK), preparation_phases=list(PHASES),
                native_result=str(RESULT), prior_formal_receipt=bound["acceptance_55"], candidate_precheck_passed=True,
                controller_slot_supplied=False))
    print(json.dumps(S.pin(output), ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    modes.add_parser("verify")
    modes.add_parser("predecessor-readback")
    oracle = modes.add_parser("oracle")
    oracle.add_argument("phase", choices=("projection", "expected"))
    oracle.add_argument("fd", type=int)
    launch = modes.add_parser("run-inherited")
    launch.add_argument("--slot", type=Path, required=True)
    launch.add_argument("--slot-sha256", required=True)
    launch.add_argument("--production-lease-fd", type=int, required=True)
    args = parser.parse_args()
    if args.action == "verify":
        verify()
    elif args.action == "predecessor-readback":
        print(json.dumps(predecessor_facts(), ensure_ascii=False))
    elif args.action == "oracle":
        from types import SimpleNamespace
        scope(D.oracle, {"HERE": HERE, "H": SimpleNamespace(TASK=TASK), "board_runner": board_runner})(args.phase, args.fd)
    else:
        run(args)


if __name__ == "__main__":
    main()
