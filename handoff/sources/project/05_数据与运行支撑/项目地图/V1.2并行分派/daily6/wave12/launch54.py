"""Bind 54/2023 to the previously exercised Daily53 launch and supervision machinery."""
import argparse
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave11")))
import accept53_preview54 as previous

BASE = previous.launch
D, S, R, W, H = BASE.D, BASE.S, BASE.R, BASE.W, previous.H
require, scope = BASE.require, BASE.scope
TASK, BOARD, FROZEN = previous.NEXT, previous.BOARD, previous.FROZEN
OUT = BOARD/"outputs/real_first"
MATERIAL, RESULT = HERE/"START_CANDIDATE.json", HERE/"NATIVE_RESULT.json"
PREVIEW = HERE.with_name("wave11")/"ACCEPTANCE_AND_NEXT_PREFLIGHT.json"
PRIOR_ACCEPTANCE = HERE.parent/"moderator_53_acceptance/FORMAL_ACCEPTANCE.json"
TECH_SCOPE = "tech265.03.2010.SHARADAR:192707"
PHASES = ("control_plan", "projection", "expected", "producer_preflight", "production_plan", "installed_final_plan")


def atomic_bytes(path, data):
    scope(D.atomic_bytes, {"HERE": HERE, "RUN": BOARD})(path, data)


def atomic_json(path, body):
    scope(D.atomic_same, {"atomic_bytes": atomic_bytes})(path, body)


def formal_position():
    snapshot, live = previous.formal_position()
    accepted = S.read(PRIOR_ACCEPTANCE)
    prior = S.pin(previous.CANDIDATE)
    observed = live["formal_53"]
    require(live["current_earliest"] == TASK and live["next_after_53"] == TASK and observed,
            "DAILY54_FORMAL_QUEUE_POSITION")
    require(accepted["status"] == "PASS_DAILY6_53_2023_OFFICIAL" and accepted["repeat_added"] == 0
            and accepted["event"] == observed and accepted["candidate"] == observed["evidence"] == prior,
            "EXACT_DAILY53_FORMAL_RECEIPT")
    prior_52, = [event for event in map(json.loads, snapshot["raw"][H.L.EVENTS].splitlines())
                 if event.get("event") == S.EVENT and event.get("task_id") == previous.Q.PRIOR]
    return live | {"formal_53_acceptance": S.pin(PRIOR_ACCEPTANCE), "formal_52": prior_52}


def prospective_binding():
    formal = formal_position()
    preview = S.read(PREVIEW)
    ready = preview["next_preflight"]
    earlier = S.read(BASE.MATERIAL)
    require(preview["status"] == "PASS_53_NATIVE_RECEIPT_AND_54_READONLY_PREFLIGHT"
            and preview["candidate"] == formal["formal_53"]["evidence"]
            and ready["task"] == TASK and ready["candidate_board"] == str(BOARD)
            and (ready["keys"], ready["samples"], ready["frame_count"]) == (66312, 72, 1476), "DAILY54_SEALED_PREFLIGHT_SCOPE")
    proof = ready["native_plan"]
    current_check = proof["dry_runs"]["exact_registry"]
    require(current_check["native_exit"] == 0 and W.checked(current_check["exit"])["native_exit"] == 0
            and proof["dry_runs"]["legacy_registry"]["native_exit"] == 2
            and proof["isolated"] and not proof["native_production_launched"], "DAILY54_PRIOR_NATIVE_CONTROL_PLAN")
    original = W.checked(proof["config"])
    only, = original["tasks"]
    require(only["id"] == TASK and only["resume_policy"] == "fresh_only" and only["max_attempts"] == 1,
            "DAILY54_ORIGINAL_FRESH_ONLY_CONFIGURATION")
    freeze = S.read(FROZEN/"READY.json")
    plan = W.checked(freeze["first_bucket_plan"])
    refs = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    refs += [plan[name] for name in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    all_inputs = {pin["path"]: pin for pin in refs+plan["parts"]}
    require(len(all_inputs) == ready["checked_input"]["verified_references"] == 31
            and len(plan["parts"]) == ready["checked_input"]["verified_prepared_parquet_hashes"] == 12
            and plan["parts"] == ready["cache"], "DAILY54_ACTUAL_ORIGINAL_PERMISSION")
    S.verify_pins([*refs, *only["inputs"]])
    require(all(Path(pin["path"]).stat().st_size == pin["bytes"] for pin in plan["parts"]), "DAILY54_CACHE_LENGTH_DRIFT")
    installed = earlier["installed"]
    S.verify_pins([installed[key] for key in ("entry", "manifest", "scheduler")])
    ran = S.read(BASE.RESULT)
    worker_wait = W.checked(ran["scheduler_exit"])
    worker = W.checked(worker_wait["launch"])
    require(ran["scope_id"] == earlier["scope"] and ran["status"] == "PASS"
            and worker_wait["native_exit"] == 0 and worker["argv"][3] == installed["scheduler"]["path"],
            "VERSIONED_SCHEDULER_WAS_NOT_THE_NATIVE_DAILY53_RUNTIME")
    require(BOARD.resolve()==BOARD and BOARD.is_relative_to(S.BOARD), "DAILY54_ABSOLUTE_BOARD_BOUNDARY")
    return dict(status="CANDIDATE_AWAITING_CONTROLLER_SLOT", scope=TASK, board=str(BOARD), output=str(OUT),
                native_state=str(BOARD/"state"), private_scheduler_lock=str(BOARD/"state/scheduler.lock"),
                original_queue=formal["frozen_queue"], official_53=formal["formal_53"]["evidence"],
                acceptance_53=formal["formal_53_acceptance"], native_control=current_check["exit"],
                readonly_preflight=S.pin(PREVIEW), input_refs=list(all_inputs.values()), exact_inputs=only["inputs"],
                cache=plan["parts"], caps=plan["caps"], keys=66312, B_samples=72, installed=installed,
                source_wave10_launcher=S.pin(Path(BASE.__file__)), source_wave10_runtime=S.pin(BASE.RESULT),
                launcher=S.pin(Path(__file__).resolve()), original_prepare_source=earlier["original_prepare_source"],
                recovery_source=earlier["recovery_source"], shared_lock_path=str(R.LOCK),
                preceding_technical_scope=TECH_SCOPE, formal_write_authorized=False)


def checked_predecessors(slot):
    """Consume the controller's pinned release decisions with the prior launch interface."""
    entries = slot["predecessors"]
    names = [entry["scope"] for entry in entries]
    require(len(names) == len(set(names)) and TECH_SCOPE in names, "PRIOR_192707_SLOT_RESOLUTION_REQUIRED")
    for entry in entries:
        pin = entry["verified_terminal_and_release"]
        release = W.checked(pin)
        require(release["scope"] == entry["scope"] and release["issuer_chat"] == D.COORDINATOR
                and release["disposition"] in ("NATIVE_COMPLETE_AND_RELEASED", "COORDINATOR_RELEASED_RESERVATION"),
                "EXACT_CONTROLLER_PREDECESSOR_RESOLUTION")
        require(type(entry["pid"]) is int and entry["pid"] > 1
                and not D.previous_observer.exact_pid(entry["pid"], entry["identity"]), "PREDECESSOR_PROCESS_STILL_LIVE")
        if release["disposition"] == "NATIVE_COMPLETE_AND_RELEASED":
            S.match(release["completion_evidence"])
            for phase in ("compute", "check"):
                refs = release["native_terminals"][phase]
                require(bool(refs), "MISSING_PREDECESSOR_NATIVE_TERMINALS")
                for ref in refs:
                    code = W.checked(ref)
                    require(code.get("native_exit", code.get("exit_code")) == 0, "NONZERO_PREDECESSOR_NATIVE_EXIT")
    return entries


def checked_slot(path, sha, bound):
    return scope(BASE.checked_slot, {"TASK":TASK, "BOARD":BOARD, "MATERIAL":MATERIAL})(path, sha, bound)


def claim_owner(owner, token):
    return scope(BASE.claim_owner, {"HERE":HERE,"BOARD":BOARD})(owner, token)


def board_runner():
    runner = scope(BASE.board_runner, {"HERE":HERE,"BOARD":BOARD,"FROZEN":FROZEN,"TASK":TASK,
                                      "Q":SimpleNamespace(scope_from_formal=formal_position),
                                      "atomic_json":atomic_json})()
    runner.KEYS = 66312
    return runner


def materialize_controls(runner, bound, fd):
    controls = scope(BASE.materialize_controls, {"__file__":__file__,"BOARD":BOARD,"FROZEN":FROZEN,"TASK":TASK,
                                                 "atomic_bytes":atomic_bytes,"atomic_json":atomic_json})
    return controls(runner, bound, fd)


recorded_scheduler = BASE.recorded_scheduler
replay_scheduler_exit = BASE.replay_scheduler_exit


def run(args):
    activate = scope(BASE.run, {"HERE":HERE,"BOARD":BOARD,"TASK":TASK,"OUT":OUT,"RESULT":RESULT,"MATERIAL":MATERIAL,
        "Q":SimpleNamespace(scope_from_formal=formal_position),
        "prospective_binding":prospective_binding,"checked_slot":checked_slot,"checked_predecessors":checked_predecessors,
        "board_runner":board_runner,"claim_owner":claim_owner,"atomic_json":atomic_json,"materialize_controls":materialize_controls})
    activate(args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action",required=True)
    modes.add_parser("verify")
    child = modes.add_parser("oracle")
    child.add_argument("phase",choices=("projection","expected"))
    child.add_argument("fd",type=int)
    real = modes.add_parser("run-inherited")
    real.add_argument("--slot",type=Path,required=True)
    real.add_argument("--slot-sha256",required=True)
    real.add_argument("--production-lease-fd",type=int,required=True)
    args = parser.parse_args()
    if args.action=="verify":
        binding = prospective_binding()
        atomic_json(MATERIAL,binding)
        out = HERE/"PAIR_DAILY_BINDING.json"
        atomic_json(out, dict(daily=dict(scope=TASK,owner=str(BOARD),state=str(BOARD/"state"),output=str(OUT),
            private_lock=str(BOARD/"state/scheduler.lock"),keys=binding["keys"],samples=binding["B_samples"],
            staging=S.pin(MATERIAL),launcher=binding["launcher"],native_control=binding["native_control"]),
            installed=binding["installed"],lock=str(R.LOCK),preparation_phases=list(PHASES),
            native_result=str(RESULT),prior_formal_receipt=binding["acceptance_53"],
            candidate_precheck_passed=True,controller_slot_supplied=False))
        print(json.dumps(S.pin(out),ensure_ascii=False))
    elif args.action=="oracle":
        scope(D.oracle, {"HERE":HERE,"H":SimpleNamespace(TASK=TASK),"board_runner":board_runner})(args.phase,args.fd)
    else:
        try:
            run(args)
        except Exception as error:
            receipt=HERE/f"REFUSAL_OR_FAILURE_{os.getpid()}.json"
            active=BOARD/"native/scheduler.launch.json"
            atomic_json(receipt,dict(at=R.now(),scope=TASK,error=str(error),slot=str(args.slot),
                scheduler_started_receipt=S.pin(active) if active.is_file() else None,
                native_result_present=RESULT.exists(),preserved_board=str(BOARD),formal_written=False))
            print(json.dumps(S.pin(receipt),ensure_ascii=False),file=sys.stderr)
            raise


if __name__=="__main__":
    main()
