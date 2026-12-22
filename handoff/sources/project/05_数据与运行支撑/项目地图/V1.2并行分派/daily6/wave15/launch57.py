"""Exact Daily57 inherited controller entry using the proven Daily56 worker paths."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("_next_daily_readonly", HERE / "preflight_next.py")
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)
S, W, H, D, R = P.S, P.W, P.H, P.D, P.R
scope = P.retarget
CORE = P.old.previous.BASE
require = CORE.require
PREVIEW = HERE / "preflight-y9p1ppzf/PREFLIGHT.json"
PREVIEW_SHA = "ea6dac74b86915b14478fdd76502aebbf66c91933a3fb92f7bbbd9f381827bc8"
PRIOR_PAIR = S.PARALLEL / "monthly/wave25/controller_runs/mp36_dp56_20261208_recovered_v3"
MONTHLY = S.PARALLEL / "monthly/wave26"
PREV_STAGE = HERE.with_name("wave14") / "START_CANDIDATE.json"
MATERIAL, RESULT = HERE / "START_CANDIDATE.json", HERE / "NATIVE_RESULT.json"
TASK, MONTH, PRIOR = "other39-daily6.57.2023", "month61.43.2015", "other39-daily6.56.2023"
BOARD = S.BOARD / "V1.2全量验收/daily6_wave15_57_2023_run_001"
FROZEN, OUT = S.FROZEN / TASK / "execution_v1", BOARD / "outputs/real_first"
KEYS, SAMPLES = 75840, 72
PHASES = P.old.previous.PHASES


def atomic_bytes(path, data):
    scope(D.atomic_bytes, {"HERE": HERE, "RUN": BOARD})(path, data)


def atomic_json(path, value):
    scope(D.atomic_same, {"atomic_bytes": atomic_bytes})(path, value)


def formal_position():
    snapshot = H.raw_formal()
    record, order = P.select_scope(snapshot)
    require((record["task"], record["keys"], record["samples"]) == (TASK, KEYS, SAMPLES)
            and order["previous_event"]["task_id"] == PRIOR, "EXACT_DAY57_FORMAL_QUEUE_POSITION")
    # The inherited runner additionally confirms the older 52/2023 formal event.
    historical, = [e for e in map(json.loads, snapshot["raw"][H.L.EVENTS].splitlines())
                   if e.get("event") == S.EVENT and e.get("task_id") == "other39-daily6.52.2023"]
    return order | {"formal_52": historical}


def prospective_binding():
    formal = formal_position()
    sealed = S.pin(PREVIEW)
    require(sealed["sha256"] == PREVIEW_SHA, "EXACT_DAILY57_PREFLIGHT_PIN")
    proof = W.checked(sealed)
    require(proof["status"] == "PASS_EXACT_NEXT_DAILY6_READ_ONLY_NATIVE_PLAN"
            and proof["official_order"] == {k:v for k,v in formal.items() if k != "formal_52"}
            and not proof["production_started"], "EXACT_DAY57_FROZEN_AND_FORMAL_POSITION")
    p, inputs = proof["original_plan"], proof["frozen"]
    orig = p["original"]
    exact, refused = (orig["dry_runs"][key] for key in ("exact_registry", "legacy_registry"))
    require(W.checked(exact["exit"])["native_exit"] == 0 and W.checked(refused["exit"])["native_exit"] == 2,
            "ORIGINAL_DAILY57_POLICY_CONTROL_NOT_VERIFIED")
    installed = p["installed"]
    S.verify_pins([installed[k] for k in ("entry", "manifest", "scheduler")])
    plan = W.checked(p["installed_exit"]["stdout"])
    require(plan["dry_run"] and plan["tasks"] == exact["body"]["tasks"] and p["installed_exit"]["exit"] == 0,
            "ORIGINAL_AND_INSTALLED_DAILY57_PLAN_DISAGREE")
    node, = W.checked(orig["config"])["tasks"]
    ready = S.read(FROZEN / "READY.json")
    frozen = W.checked(ready["first_bucket_plan"])
    refs = inputs["input_refs"]
    policy = W.checked(orig["exact_policy"])
    require((node["id"], node["resume_policy"], node["max_attempts"]) == (TASK, "fresh_only", 1)
            and node["inputs"] == inputs["frozen_controls"] and len(refs) == 30
            and (inputs["keys"], inputs["samples"], inputs["frame_count"]) == (KEYS, SAMPLES, 1288)
            and inputs["cache"] == frozen["parts"] and frozen["projected_raw_archive_bytes"] == 0,
            "EXACT_DAY57_INPUT_AND_PRODUCTION_ATTEMPT_BOUNDARY")
    S.verify_pins([*node["inputs"], ready["sample_plan"], *[ref for entry in policy["entries"] for ref in entry["pins"]]])
    for ref in refs:
        path = Path(ref["path"])
        require(path.resolve() == path and path.is_file() and path.stat().st_size == ref["bytes"],
                "EXACT_DAY57_APPROVED_FILE_LENGTH")
    previous = W.checked(formal["previous_event"]["evidence"])
    prior = W.checked(previous["result"])
    prior_scheduler = W.checked(W.checked(prior["scheduler_exit"])["launch"])
    require(prior_scheduler["argv"][3] == installed["scheduler"]["path"], "DAILY56_REAL_INSTALLED_RUNTIME")
    peer = proof["pair_interface"]
    require(peer["status"] == "PAIR_INTERFACES_COMPATIBLE" and peer["daily"]["owner"] == str(BOARD)
            and peer["monthly"]["scope"] == MONTH and peer["shared_control"]["shared_lock_path"] == str(R.LOCK)
            and BOARD.resolve() == BOARD and OUT.resolve() == OUT, "DAY57_EXACT_PAIR_BOUNDARY")
    S.match(peer["monthly_control"])
    reused = W.checked(S.pin(PREV_STAGE))
    return dict(status="CANDIDATE_AWAITING_CONTROLLER_SLOT", scope=TASK, board=str(BOARD), output=str(OUT),
        native_state=str(BOARD / "state"), private_scheduler_lock=str(BOARD / "state/scheduler.lock"),
        original_queue=formal["queue"], official_56=formal["previous_event"]["evidence"],
        acceptance_56=formal["prior_formal_receipt"], prior_pair_terminal=formal["prior_pair_release"],
        native_control=exact["exit"], installed_native_plan=S.pin(Path(p["installed_exit"]["stdout"]["path"]).with_name(
            "installed_plan.exit.json")), readonly_preflight=sealed, input_refs=refs, exact_inputs=node["inputs"],
        frozen_sample_plan=ready["sample_plan"], cache=frozen["parts"], caps=inputs["caps"], keys=KEYS, B_samples=SAMPLES,
        installed=installed, peer_monthly_control=peer["monthly_control"], prior_run=previous["result"],
        prior_launcher=S.pin(HERE.with_name("wave14") / "launch56.py"), launcher=S.pin(HERE / "launch57.py"),
        original_prepare_source=reused["original_prepare_source"], recovery_source=reused["recovery_source"],
        shared_lock_path=str(R.LOCK), formal_write_authorized=False)


def predecessor_facts():
    current = formal_position()
    previous = W.checked(current["previous_event"]["evidence"])
    pair = W.checked(current["prior_pair_release"])
    month = W.checked(S.pin(MONTHLY / "PAIR_INTERFACE.json"))
    settled = month["prior_closed_pair"]
    parent = W.checked(settled["parent_wait"])
    lock = R.LOCK.stat()
    joint = W.checked(S.pin(PRIOR_PAIR / "JOINT_SLOT.json"))
    request = W.checked(joint["request"])
    acquire = W.checked(pair["acquisition"])
    require(previous["pair"] == settled["pair"] == current["prior_pair_release"]
            and parent["controller_result"] == settled["pair"] and parent["native_exit"] == 0
            and pair["acquisition"] == settled["pair_acquisition"]
            and acquire["pid"] == joint["controller_pid"] == request["pid"]
            and joint["controller_identity"] == request["identity"], "DAILY56_V3_EXACT_PARENT_WAIT")
    require(pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
            and not pair["drain"]["other_openers"] and (lock.st_dev,lock.st_ino) == (acquire["device"],acquire["inode"])
            and acquire["lock"] == str(R.LOCK) and not D.previous_observer.exact_pid(acquire["pid"],request["identity"]),
            "DAILY56_V3_EXACT_LOCK_RELEASE")
    phases = {}
    for phase, ref in zip(("compute","check"), previous["native_exits"], strict=True):
        terminal = W.checked(ref)
        require(terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
                and terminal["reason"] is None, "DAILY56_V3_EXACT_NATIVE_PHASE")
        phases[phase] = [ref]
    return dict(scope=PRIOR, pid=acquire["pid"], identity=request["identity"],
                completion_evidence=previous["pair"], native_terminals=phases,
                daily_outer_wait=previous["outer_wait"], formal_receipt=current["prior_formal_receipt"],
                pair_parent_wait=settled["parent_wait"])


def checked_predecessors(slot):
    # Same exact original predecessor and release contract consumed by the V3 parent.
    return scope(P.old.previous.checked_predecessors, {
        "P": SimpleNamespace(PRIOR=PRIOR), "predecessor_facts": predecessor_facts})(slot)


def bind_joint(slot, joint):
    require(joint["issuer_chat"] == slot["issuer_chat"] and joint["pair"] == [TASK, MONTH]
            and all(joint[k] == slot[k] for k in (
                "controller_pid", "controller_identity", "shared_lock", "predecessors", "start_at", "end_at"))
            and isinstance(slot["queue_clearance"], dict) and bool(slot["queue_clearance"]),
            "EXACT_DAILY57_MONTH43_V3_JOINT_WINDOW")


def checked_slot(path, digest, bound):
    ref, slot = scope(CORE.checked_slot, {"TASK":TASK, "BOARD":BOARD, "MATERIAL":MATERIAL})(path,digest,bound)
    require(bool(slot.get("joint_control_source")), "DAILY57_V3_JOINT_SOURCE_REQUIRED")
    bind_joint(slot, W.checked(slot["joint_control_source"]))
    return ref, slot


def board_runner():
    runner = scope(CORE.board_runner, {"HERE":HERE, "TASK":TASK, "BOARD":BOARD, "FROZEN":FROZEN,
        "Q":SimpleNamespace(scope_from_formal=formal_position), "atomic_json":atomic_json})()
    runner.KEYS, runner.SAMPLES = KEYS, SAMPLES
    return runner


def claim_owner(owner, token):
    return scope(CORE.claim_owner, {"HERE":HERE, "BOARD":BOARD})(owner, token)


def materialize_controls(runner, bound, fd):
    return scope(CORE.materialize_controls, {"__file__":__file__, "BOARD":BOARD, "FROZEN":FROZEN, "TASK":TASK,
        "atomic_bytes":atomic_bytes, "atomic_json":atomic_json})(runner,bound,fd)


def run(args):
    activate = scope(CORE.run, dict(HERE=HERE, BOARD=BOARD, TASK=TASK, OUT=OUT, RESULT=RESULT, MATERIAL=MATERIAL,
        Q=SimpleNamespace(scope_from_formal=formal_position), prospective_binding=prospective_binding,
        checked_slot=checked_slot, checked_predecessors=checked_predecessors, board_runner=board_runner,
        claim_owner=claim_owner, atomic_json=atomic_json, materialize_controls=materialize_controls))
    try:
        activate(args)
    except Exception as error:
        marker = BOARD / "native/scheduler.launch.json"
        refusal = HERE / f"REFUSAL_OR_FAILURE_{os.getpid()}.json"
        atomic_json(refusal,dict(at=R.now(),scope=TASK,error=str(error),slot=str(args.slot),
            scheduler_started_receipt=S.pin(marker) if marker.is_file() else None,native_result_present=RESULT.is_file(),
            preserved_board=str(BOARD),formal_written=False))
        print(json.dumps(S.pin(refusal),ensure_ascii=False),file=sys.stderr)
        raise


def verify():
    require(not BOARD.exists() and not RESULT.exists(), "DAILY57_ALREADY_HAS_REAL_OWNER")
    bound = prospective_binding()
    atomic_json(MATERIAL,bound)
    daily = {k:bound[k] for k in ("scope","output","launcher","native_control","installed_native_plan")}
    daily.update(owner=bound["board"],state=bound["native_state"],private_lock=bound["private_scheduler_lock"],
                 keys=KEYS,samples=SAMPLES,staging=S.pin(MATERIAL))
    target = HERE / "PAIR_DAILY_BINDING.json"
    atomic_json(target,dict(daily=daily,installed=bound["installed"],lock=str(R.LOCK),preparation_phases=list(PHASES),
        native_result=str(RESULT),prior_formal_receipt=bound["acceptance_56"],candidate_precheck_passed=True,
        controller_slot_supplied=False))
    print(json.dumps(S.pin(target),ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action",required=True)
    actions.add_parser("verify")
    actions.add_parser("predecessor-readback")
    oracle = actions.add_parser("oracle")
    oracle.add_argument("phase",choices=("projection","expected"))
    oracle.add_argument("fd",type=int)
    start = actions.add_parser("run-inherited")
    start.add_argument("--slot",required=True,type=Path)
    start.add_argument("--slot-sha256",required=True)
    start.add_argument("--production-lease-fd",required=True,type=int)
    args = parser.parse_args()
    if args.action == "verify":
        verify()
    elif args.action == "predecessor-readback":
        print(json.dumps(predecessor_facts(),ensure_ascii=False))
    elif args.action == "oracle":
        scope(D.oracle, {"HERE":HERE,"H":SimpleNamespace(TASK=TASK),"board_runner":board_runner})(args.phase,args.fd)
    else:
        run(args)


if __name__ == "__main__":
    main()
