"""Use only the approved Board generation as predecessor of the existing fiscal scope."""
from datetime import datetime
import fcntl
import os
from pathlib import Path
import subprocess
import sys

import follow_cross_retry as earlier
import queue_wait

pair, A, HERE = earlier.pair, earlier.A, earlier.HERE
CONTROL = pair.CROSS.parent / "wave4"
NATIVE = CONTROL / "native" / pair.CROSS_SCOPE
OWNER = A.ROOT / "因子研究与量化选股/V1.2全量验收/cross26_wave3_2016_00_offsets016_024_run_002"
BIND = HERE / "CROSS_BOARD_OWNER_BINDING.json"
SUCCESS = HERE / "DAILY6_FISCAL_TERMINAL.json"


def bind(sha):
    plan_ref, plan = earlier.read_pin(HERE / "BOARD_OWNER_WAIT_PLAN.json")
    old_ref = plan["prior_fiscal_result"]
    assert A.read(A.checked(old_ref))["status"] == "BLOCKED"
    assert plan["fiscal_scope"] == pair.SCOPE and plan["cross_scope"] == pair.CROSS_SCOPE
    assert plan["approved_exact_board_owner"] == str(OWNER.resolve()) == str(OWNER)
    previous_native = A.read(HERE / "CROSS_RETRY_BINDING.json")["fiscal_waiter"]
    assert all(A.process_identity(p) is None for p in (previous_native["pid"], previous_native["ppid"]))
    assert A.checked(plan["prior_fiscal_exit"]).read_text().strip() == "75"
    assert not pair.RUN.exists() and not (HERE / "VERIFICATION.json").exists() and not SUCCESS.exists()
    assert A.pin(pair.STAGING) == plan["fiscal_staging"] and sha == plan["fiscal_staging"]["sha256"]

    prep_ref, prep = earlier.read_pin(CONTROL / "PREFLIGHT.json")
    lock_ref, held = earlier.read_pin(CONTROL / "LOCK_ACQUIRED.json")
    live_ref, observed = earlier.read_pin(CONTROL / "LIVE_NATIVE_LOCK.json")
    frozen = A.read(A.checked(plan["prior_cross_original_preflight"]))
    old = A.read(A.checked(plan["prior_cross_failed_check_result"]))
    assert old["native_check_exit_code"] == 1 and old["actual_keys_in_producer_receipt"] == 15808
    assert prep["old_compute_preserved"] == plan["prior_cross_failed_check_result"]
    assert prep["task"] == held["task"] == pair.CROSS_SCOPE and prep["owner"] == str(OWNER)
    assert prep["exact_source_pins"] == plan["required_source_pins"] == 204
    assert prep["frozen_source_set_sha256"] == frozen["plan"]["sha256"]
    source = A.read(A.checked(frozen["plan"]))
    assert Path(prep["plan"]["path"]) == OWNER / "PLAN.json"
    actual_plan = A.read(A.checked(prep["plan"]))
    assert actual_plan["source_pins"] == source["source_pins"]
    assert actual_plan | {"execution_invocation":source["execution_invocation"]} == source
    assert prep["actual_compute_argv"][-2:] == [str(OWNER/"PLAN_REF.json"),str(OWNER/"output")]
    assert prep["board_plan_native_read_passed"] is True
    assert (prep["expected_keys"],prep["expected_samples"],prep["unchanged_offsets"]) == (15808,16,[16,24])

    cross_owner = held["controller_pid"]
    lock = A.HEAVY.stat()
    assert held["source_preflight"] == prep_ref and observed["actual_parent"] == lock_ref
    assert held["lock"] == str(A.HEAVY) and cross_owner == observed["parent"]
    assert (held["device"],held["inode"]) == (lock.st_dev,lock.st_ino) == (observed["shared_device"],observed["shared_inode"])
    assert Path(observed["actual_child"]["path"]) == NATIVE / "compute.launch.json"
    launch = A.read(A.checked(observed["actual_child"]))
    assert launch["pid"] == observed["producer"] != cross_owner and launch["argv"] == prep["actual_compute_argv"]
    parent, child = A.process_identity(cross_owner), A.process_identity(launch["pid"])
    assert parent and list(parent) == held["controller_identity"]
    command = subprocess.check_output(["/bin/ps","-ww","-p",str(cross_owner),"-o","command="],text=True,timeout=5).strip()
    argv = held["actual_launcher_argv"]
    assert (A.ROOT/argv[3]).resolve() == A.checked(held["launcher"]) == CONTROL/"board_run.py"
    assert command == " ".join(argv)
    if child:
        assert list(child) == launch["identity"]
        ppid = subprocess.check_output(["/bin/ps","-p",str(launch["pid"]),"-o","ppid="],text=True,timeout=5)
        assert int(ppid) == cross_owner
        assert {cross_owner,launch["pid"]}.issubset(earlier.lock_openers())
    else:
        assert A.read(NATIVE/"compute.exit.json")["native_exit"] == 0
    current = os.getpid()
    identity = A.process_identity(current)
    assert identity and current not in earlier.lock_openers()
    record = {"at":A.now(),"status":"NEW_CROSS_BOARD_GENERATION_BOUND_NO_FISCAL_PRODUCTION","scope":pair.SCOPE,
              "fiscal_waiter":{"pid":current,"ppid":os.getppid(),"pgid":identity[0],"start_identity_sha256":identity[1]},
              "previous_fiscal_result":old_ref,"previous_fiscal_exit":plan["prior_fiscal_exit"],
              "prior_cross_failed_check_result":plan["prior_cross_failed_check_result"],"wait_plan":plan_ref,
              "cross_owner_path":str(OWNER),"cross_owner_pid":cross_owner,"cross_producer_pid":launch["pid"],
              "cross_board_pins":204,"cross_preflight":prep_ref,"cross_acquisition":lock_ref,"cross_native_lock":live_ref,
              "cross_launch":observed["actual_child"],"board_plan":prep["plan"],"board_result":str(CONTROL/"RESULT.json"),
              "cross_releasing":str(CONTROL/"LOCK_RELEASING.json"),"fiscal_stage":A.pin(pair.STAGING),
              "current_flock_inode":lock.st_ino,"daily_success_envelope":str(SUCCESS),"fiscal_outputs_created":False}
    A.save(BIND,record)
    return record


def gate(binding):
    result_path = Path(binding["board_result"])
    failure = CONTROL / "FAILURE.json"
    cross_pid = binding["cross_owner_pid"]
    alive = A.process_identity(cross_pid) is not None
    facts = {"ready":False,"technical_completed":True,"technical_alive":False,"technical_error":False,
             "cross_alive":alive,"cross_completed":result_path.is_file(),"cross_owner":cross_pid,
             "cross_approved_board_owner":str(OWNER),"valid_new_result":False}
    if alive or failure.is_file() or not result_path.is_file():
        return facts
    result_ref, result = earlier.read_pin(result_path)
    assert result["status"] == "ISOLATED_BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"
    assert result["task"] == pair.CROSS_SCOPE and result["owner"] == str(OWNER)
    assert result["acquisition"] == binding["cross_acquisition"] and result["board_plan"] == binding["board_plan"]
    assert result["old_rejected_provenance"] == binding["prior_cross_failed_check_result"]
    assert result["source_pins_count"] == 204 and result["checked_keys"] == 15808
    assert result["checked_state_samples"] == 16 and result["differences"] == 0
    assert result["formal_ledger_writes"] == 0 and result["both_native_exit_codes"] == [0,0]

    lock = A.HEAVY.stat()
    released_ref = result["released"]
    assert released_ref["path"] == binding["cross_releasing"]
    released = A.read(A.checked(released_ref))
    assert released["lease_evidence"] == binding["cross_acquisition"]
    assert datetime.fromisoformat(released["at"]) <= datetime.fromisoformat(result["at"])
    assert released["pid"] == cross_pid and released["inode"] == lock.st_ino
    assert (result["lock_after"]["device"],result["lock_after"]["inode"]) == (lock.st_dev,lock.st_ino)
    assert cross_pid not in result["lock_after"]["observed_open_pids"]
    active = set(earlier.lock_openers())
    assert cross_pid not in active
    phase_pids = set()
    for phase, name in (("compute","producer"),("check","checker")):
        exit_ref, launch_ref = result[f"{name}_exit"], A.pin(NATIVE/f"{phase}.launch.json")
        assert Path(exit_ref["path"]) == NATIVE/f"{phase}.exit.json"
        launch = A.read(A.checked(launch_ref))
        terminal = A.read(A.checked(exit_ref))
        assert launch["pid"] == terminal["pid"] == result[f"{name}_pid"]
        assert launch["identity"] == terminal["identity"] and terminal["source"] == "OWN_SUBPROCESS_WAIT"
        assert terminal["native_exit"] == 0 and terminal["reason"] is None
        assert A.process_identity(terminal["pid"]) != tuple(terminal["identity"])
        assert terminal["pid"] not in active and terminal["pid"] not in result["lock_after"]["observed_open_pids"]
        phase_pids.add(terminal["pid"])
    assert len(phase_pids) == 2 and result["compute"]["launch.json"] == binding["cross_launch"]
    assert Path(result["native_ready"]["path"]) == OWNER/"output/SEGMENT_READY.json"
    assert Path(result["completion"]["path"]) == OWNER/"COMPLETED.json"
    assert Path(result["check_report"]["path"]).is_relative_to(OWNER/"validation_output")
    for ref in (result["native_ready"],result["completion"],result["check_report"]):
        A.checked(ref)
    assert len(result["payload"]) == 4
    for ref in result["payload"]:
        assert Path(ref["path"]).parent == OWNER/"output"
        A.checked(ref)
    acquired = A.read(A.checked(binding["cross_acquisition"]))
    tech = acquired["admission"]["predecessors"]["technical"]
    later_daily = acquired["admission"]["predecessors"]["daily"]["successful_evidence"]
    assert tech["completed"] and tech["released"] and len(later_daily) == 1 and later_daily[0]["released"]
    tech_trace, daily = tech["active_trial"],later_daily[0]["result"]
    A.checked(tech_trace)
    A.checked(daily)
    return facts | {"ready":True,"valid_new_result":True,"cross_result":result_ref,
         "cross_board_binding":A.pin(BIND),"cross_pre_fiscal_flock":binding["cross_acquisition"],
         "cross_original_lock_release":released_ref,"technical_trace":tech_trace,"daily_result":daily}


def main(sha):
    with (HERE/"board_wait_once.lock").open("a+b") as local:
        fcntl.flock(local,fcntl.LOCK_EX|fcntl.LOCK_NB)
        evidence = bind(sha)
        pair.prerequisites = lambda: gate(evidence)
        queue_wait.note("EXACT_BOARD_PREDECESSOR_BOUND_NO_FISCAL_LAUNCH",evidence)
        return queue_wait.main(sha)


if __name__ == "__main__":
    digest, = sys.argv[1:]
    raise SystemExit(main(digest))
