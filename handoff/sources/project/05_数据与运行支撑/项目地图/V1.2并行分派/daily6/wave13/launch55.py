"""Daily55 binding for the proven Daily54 six-step and inherited-lock runtime."""
import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
from types import SimpleNamespace
import sys

HERE = Path(__file__).resolve().parent
source = HERE/"preflight55.py"
spec = spec_from_file_location("_daily55_pinned_preflight",source)
P = module_from_spec(spec)
spec.loader.exec_module(P)
assert P.HERE==HERE
TASK, BOARD, FROZEN = P.TASK, P.BOARD, P.FROZEN
OUT = BOARD/"outputs/real_first"
D, S, R, W = P.D, P.S, P.R, P.W
BASE = P.old.BASE
require,scope = BASE.require,BASE.scope
MATERIAL = HERE/"START_CANDIDATE.json"
RESULT = HERE/"NATIVE_RESULT.json"
PREVIEW = HERE/"PREFLIGHT.json"
PHASES = P.old.PHASES


def atomic_bytes(path, data):
    scope(D.atomic_bytes,{"HERE":HERE,"RUN":BOARD})(path,data)


def atomic_json(path, body):
    scope(D.atomic_same,{"atomic_bytes":atomic_bytes})(path,body)


def formal_position():
    return P.official_position()


def prospective_binding():
    formal = formal_position()
    proof = S.read(PREVIEW)
    old = proof["official"]
    require(proof["status"]=="PASS_DAILY55_FORMAL_AND_ORIGINAL_READONLY_PLAN" and proof["scope"]==TASK
            and formal["current_earliest"]==TASK and formal["formal_54"]==old["formal_54"]
            and formal["prior_axis"]==old["prior_axis"] and formal["frozen_queue"]==old["frozen_queue"],
            "DAILY55_FORMAL_AND_READONLY_PROOF")
    native = proof["original_native"]
    exact = native["dry_runs"]["exact_registry"]
    denied = native["dry_runs"]["legacy_registry"]
    require(W.checked(exact["exit"])["native_exit"]==0 and W.checked(denied["exit"])["native_exit"]==2
            and native["isolated"] and not native["native_production_launched"], "DAILY55_ORIGINAL_NATIVE_CONTROL_PLAN")
    installed = proof["installed"]
    installed_check = W.checked(proof["installed_native"]["stdout"])
    require(installed_check["dry_run"] and installed_check["tasks"]==exact["body"]["tasks"],"DAILY55_INSTALLED_PLAN_CHANGED")
    S.verify_pins([installed[k] for k in ("entry","manifest","scheduler")])
    only, = W.checked(native["config"])["tasks"]
    require(only["id"]==TASK and only["resume_policy"]=="fresh_only" and only["max_attempts"]==1,
            "DAILY55_EXACT_FRESH_SCOPE")
    _,_,plan,_,_,refs,manifest = P.input_plan()
    require(list(manifest.values())==proof["readset"]["hashes"] and len(manifest)==31, "DAILY55_PREPARED_INPUT_IDENTITY")
    S.verify_pins([*refs,*only["inputs"]])
    for ref in plan["parts"]:
        require(Path(ref["path"]).stat().st_size==ref["bytes"],"DAILY55_PREPARED_LENGTH")
    prior = W.checked(formal["formal_54"]["evidence"])
    prior_run = W.checked(prior["result"])
    prior_wait = W.checked(prior_run["scheduler_exit"])
    prior_launch = W.checked(prior_wait["launch"])
    require(prior_launch["argv"][3]==installed["scheduler"]["path"],"DAILY54_REAL_PRIOR_INSTALLED_RUNTIME")
    require(BOARD.resolve()==BOARD and OUT.resolve()==OUT, "DAILY55_PHYSICAL_BOARD_BOUNDARY")
    old_binding = S.read(P.W12/"START_CANDIDATE.json")
    return {"status":"CANDIDATE_AWAITING_CONTROLLER_SLOT","scope":TASK,"board":str(BOARD),"output":str(OUT),
            "native_state":str(BOARD/"state"),"private_scheduler_lock":str(BOARD/"state/scheduler.lock"),
            "original_queue":formal["frozen_queue"],"official_54":formal["formal_54"]["evidence"],
            "acceptance_54":formal["formal_54_acceptance"],"prior_pair_terminal":formal["prior_pair_terminal"],
            "native_control":exact["exit"],"readonly_preflight":S.pin(PREVIEW),
            "input_refs":list(manifest.values()),"exact_inputs":only["inputs"],"cache":plan["parts"],"caps":plan["caps"],
            "keys":P.KEYS,"B_samples":P.SAMPLES,"installed":installed,
            "prior_run":prior["result"],"prior_launcher":S.pin(P.W12/"launch54.py"),
            "launcher":S.pin(HERE/"launch55.py"),"original_prepare_source":old_binding["original_prepare_source"],
            "recovery_source":old_binding["recovery_source"],"shared_lock_path":str(R.LOCK),
            "formal_write_authorized":False}


def predecessor_facts():
    current = formal_position()
    prior = W.checked(current["formal_54"]["evidence"])
    pair = W.checked(current["prior_pair_terminal"])
    joint = S.read(P.PAIR/"JOINT_SLOT.json")
    owner = W.checked(pair["acquisition"])
    require(owner["pid"]==joint["controller_pid"]==joint["controller_identity"][0], "DAILY54_OLD_PAIR_LOCK_OWNER")
    require(owner["lock"]==str(R.LOCK) and (owner["device"],owner["inode"])==(R.LOCK.stat().st_dev,R.LOCK.stat().st_ino),
            "DAILY54_OLD_PAIR_LOCK_INODE")
    require(not D.previous_observer.exact_pid(owner["pid"],joint["controller_identity"]),"DAILY54_OLD_PAIR_STILL_LIVE")
    compute,check = prior["native_exits"]
    for role,ref in (("compute",compute),("check",check)):
        phase=W.checked(ref)
        require(phase["phase"]==role and type(phase["native_exit"]) is int
                and phase["native_exit"]==phase["supervisor_exit"]==0 and phase["reason"] is None,
                "DAILY54_PREDECESSOR_REAL_EXITS")
    return {"scope":P.PRIOR,"pid":owner["pid"],"identity":joint["controller_identity"],
            "completion_evidence":current["prior_pair_terminal"],"native_terminals":{"compute":[compute],"check":[check]},
            "daily_outer_wait":current["prior_daily_wait"],"formal_receipt":current["formal_54_acceptance"]}


def checked_predecessors(slot):
    entries=slot["predecessors"]
    names=[item["scope"] for item in entries]
    require(len(names)==len(set(names)) and P.PRIOR in names,"DAILY54_PAIRED_PREDECESSOR_REQUIRED")
    confirmed=predecessor_facts()
    for entry in entries:
        release=W.checked(entry["verified_terminal_and_release"])
        require(release["scope"]==entry["scope"] and release["issuer_chat"]==D.COORDINATOR
                and release["disposition"] in {"NATIVE_COMPLETE_AND_RELEASED","COORDINATOR_RELEASED_RESERVATION"},
                "EXACT_CONTROLLER_PREDECESSOR_RESOLUTION")
        require(type(entry["pid"]) is int and entry["pid"]>1
                and not D.previous_observer.exact_pid(entry["pid"],entry["identity"]),"PREDECESSOR_PROCESS_STILL_LIVE")
        if entry["scope"]==P.PRIOR:
            require(entry["pid"]==confirmed["pid"] and entry["identity"]==confirmed["identity"]
                    and release["disposition"]=="NATIVE_COMPLETE_AND_RELEASED"
                    and release["completion_evidence"]==confirmed["completion_evidence"]
                    and all(confirmed["native_terminals"][k][0] in release["native_terminals"][k]
                            for k in ("compute","check")),"DAILY54_EXACT_OLD_PAIR_RELEASE")
        if release["disposition"]=="NATIVE_COMPLETE_AND_RELEASED":
            S.match(release["completion_evidence"])
            for phase in ("compute","check"):
                refs=release["native_terminals"][phase]
                require(bool(refs),"MISSING_PREDECESSOR_NATIVE_TERMINALS")
                for ref in refs:
                    code=W.checked(ref)
                    value=code.get("native_exit",code.get("exit_code"))
                    require(type(value) is int and value==0 and code.get("reason") is None,
                            "NONZERO_PREDECESSOR_NATIVE_EXIT")
    return entries


def checked_slot(path, sha, bound):
    ref, receipt = scope(BASE.checked_slot,{"TASK":TASK,"BOARD":BOARD,"MATERIAL":MATERIAL})(path,sha,bound)
    source=receipt.get("joint_control_source")
    if source:
        joint=W.checked(source)
        require(joint["issuer_chat"]==D.COORDINATOR and joint["controller_pid"]==receipt["controller_pid"]
                and joint["controller_identity"]==receipt["controller_identity"]
                and joint["shared_lock"]==receipt["shared_lock"] and joint["predecessors"]==receipt["predecessors"]
                and (joint["start_at"],joint["end_at"])==(receipt["start_at"],receipt["end_at"])
                and len(joint["pair"])==2 and TASK in joint["pair"]
                and any(item.startswith("month61.") for item in joint["pair"]),"DAILY55_JOINT_WINDOW_BINDING")
    return ref,receipt


def claim_owner(owner, token):
    return scope(BASE.claim_owner,{"HERE":HERE,"BOARD":BOARD})(owner,token)


def board_runner():
    runner=scope(BASE.board_runner,{"HERE":HERE,"BOARD":BOARD,"FROZEN":FROZEN,"TASK":TASK,
                                   "Q":SimpleNamespace(scope_from_formal=formal_position),"atomic_json":atomic_json})()
    runner.KEYS=P.KEYS
    return runner


def materialize_controls(runner, bound, fd):
    controls=scope(BASE.materialize_controls,{"__file__":__file__,"BOARD":BOARD,"FROZEN":FROZEN,
        "TASK":TASK,"atomic_bytes":atomic_bytes,"atomic_json":atomic_json})
    return controls(runner,bound,fd)


def guarded_run(args):
    activate=scope(BASE.run,{"HERE":HERE,"BOARD":BOARD,"TASK":TASK,"OUT":OUT,"RESULT":RESULT,"MATERIAL":MATERIAL,
        "Q":SimpleNamespace(scope_from_formal=formal_position),"prospective_binding":prospective_binding,
        "checked_slot":checked_slot,"checked_predecessors":checked_predecessors,"board_runner":board_runner,
        "claim_owner":claim_owner,"atomic_json":atomic_json,"materialize_controls":materialize_controls})
    activate(args)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_subparsers(dest="action",required=True)
    modes.add_parser("verify")
    modes.add_parser("predecessor-readback")
    oracle=modes.add_parser("oracle")
    oracle.add_argument("phase",choices=("projection","expected"))
    oracle.add_argument("fd",type=int)
    run=modes.add_parser("run-inherited")
    run.add_argument("--slot",type=Path,required=True)
    run.add_argument("--slot-sha256",required=True)
    run.add_argument("--production-lease-fd",type=int,required=True)
    args=parser.parse_args()
    if args.action=="verify":
        bound=prospective_binding()
        atomic_json(MATERIAL,bound)
        output=HERE/"PAIR_DAILY_BINDING.json"
        atomic_json(output,{"daily":{"scope":TASK,"owner":str(BOARD),"state":bound["native_state"],"output":str(OUT),
                    "private_lock":bound["private_scheduler_lock"],"keys":P.KEYS,"samples":P.SAMPLES,
                    "staging":S.pin(MATERIAL),"launcher":bound["launcher"],"native_control":bound["native_control"]},
                    "installed":bound["installed"],"lock":str(R.LOCK),"preparation_phases":list(PHASES),
                    "native_result":str(RESULT),"prior_formal_receipt":bound["acceptance_54"],
                    "candidate_precheck_passed":True,"controller_slot_supplied":False})
        print(json.dumps(S.pin(output),ensure_ascii=False))
    elif args.action=="predecessor-readback":
        print(json.dumps(predecessor_facts(),ensure_ascii=False))
    elif args.action=="oracle":
        scope(D.oracle,{"HERE":HERE,"H":SimpleNamespace(TASK=TASK),"board_runner":board_runner})(args.phase,args.fd)
    else:
        try:
            guarded_run(args)
        except Exception as error:
            mark=BOARD/"native/scheduler.launch.json"
            path=HERE/f"REFUSAL_OR_FAILURE_{os.getpid()}.json"
            atomic_json(path,{"at":R.now(),"scope":TASK,"error":str(error),"slot":str(args.slot),
                "scheduler_started_receipt":S.pin(mark) if mark.is_file() else None,
                "native_result_present":RESULT.exists(),"preserved_board":str(BOARD),"formal_written":False})
            print(json.dumps(S.pin(path),ensure_ascii=False),file=sys.stderr)
            raise


if __name__=="__main__":
    main()
