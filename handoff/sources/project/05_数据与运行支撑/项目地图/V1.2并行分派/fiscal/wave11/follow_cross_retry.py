"""Reattach the frozen fiscal reservation to the repaired and verified Cross26 generation."""
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import sys

import queue_wait
import run_pair as pair

A = pair.A
HERE = pair.HOME
CROSS = pair.CROSS
RETRY = CROSS / "retry_001"
BIND = HERE / "CROSS_RETRY_BINDING.json"
SUCCESSOR = HERE / "DAILY6_FISCAL_TERMINAL.json"


def read_pin(p):
    ref = A.pin(p)
    return ref, A.read(A.checked(ref))


def lock_openers():
    result = subprocess.run(["lsof", "-Fp", str(A.HEAVY)], text=True, capture_output=True, check=False)
    return [int(line[1:]) for line in result.stdout.splitlines() if line.startswith("p")]


def bind(sha):
    _, original = read_pin(HERE / "QUEUE_REATTACH_NATIVE_READBACK.json")
    old = A.read(HERE / "QUEUE_REATTACH.json")
    old_wrapper = A.read(HERE / "PROCESS_IDENTITY_ROLES.json")["shell_wrapper"]
    old_results = A.read(HERE / "RESULT.json")
    old_wait_exit = HERE / "queue_reattach.exit"
    assert old_results["status"] == "BLOCKED" and old_results["scope"] == pair.SCOPE
    assert old_wait_exit.read_text().strip() == "75"
    old_pids = (original["fiscal_native_waiter"]["pid"], old_wrapper["pid"], old["native_cross_restart_pid"])
    assert all(A.process_identity(pid) is None for pid in old_pids)
    assert not pair.RUN.exists() and not (HERE / "VERIFICATION.json").exists()
    assert A.pin(pair.STAGING)["sha256"] == sha and old["fiscal_staging"] == A.pin(pair.STAGING)

    started_ref, started = read_pin(RETRY / "STARTED.json")
    held_ref, held = read_pin(RETRY / "LOCK_ACQUIRED.json")
    live_ref, live = read_pin(CROSS / "LIVE_NATIVE_LOCK.json")
    assert started["prior_pre_spawn_failure"]["path"] == str(CROSS / "WAIT002_PRE_SPAWN_FAILURE.json")
    failure = A.read(A.checked(started["prior_pre_spawn_failure"]))
    assert failure["actual_previous_exit"] == 1 and failure["prior_lease_released"] is True
    assert failure["prior_native_launches"] == failure["prior_product_members"] == 0
    assert failure["prior_native_exit"] is None and failure["previous_waiter"] == old["cross_wait002_started"]
    assert failure["isolated_preflight"] == held["preflight"] == old["exact_cross_preflight"]
    assert started["runner"] == old["exact_cross_runner"]
    A.checked(started["runner"])
    assert started["task"] == held["scope"] == pair.CROSS_SCOPE
    assert live["state"] == "CROSS26_REAL_COMPUTE_ACTIVE_WITH_ORIGINAL_HEAVY_LEASE"
    assert live["supervisor"] == held_ref and started["identity"] == held["identity"]
    cross_owner = started["pid"]
    assert cross_owner == held["pid"] == live["supervisor_pid"] and cross_owner not in old_pids
    lock = A.HEAVY.stat()
    assert held["path"] == str(A.HEAVY) and held["child_inherits_lease"] is True
    assert (held["device"], held["inode"]) == (live["original_flock_device"], live["original_flock_inode"]) == (
        lock.st_dev, lock.st_ino)
    producer_ref = live["producer_launch"]
    assert Path(producer_ref["path"]) == RETRY / "native" / pair.CROSS_SCOPE / "compute.launch.json"
    producer = A.read(A.checked(producer_ref))
    assert producer["pid"] == live["producer_pid"] != cross_owner
    actual_owner = A.process_identity(cross_owner)
    actual_child = A.process_identity(producer["pid"])
    phase_native = Path(producer_ref["path"]).with_name("compute.exit.json")
    retry_terminal = RETRY / "TERMINAL.json"
    if actual_owner:
        assert list(actual_owner) == started["identity"]
        helper = A.checked(started["helper"])
        argv = started["actual_helper_argv"]
        assert helper == CROSS / "recover_pre_spawn.py" and (A.ROOT / argv[3]).resolve() == helper
        assert len(argv) == 6 and argv[1:3] == ["-B","-u"] and argv[4] == "1" and int(argv[5]) > 0
        command = subprocess.check_output(["/bin/ps","-ww","-p",str(cross_owner),"-o","command="],
                                          text=True,timeout=5).strip()
        assert command == " ".join(argv)
        if actual_child:
            assert list(actual_child) == producer["identity"]
            actual_ppid = subprocess.check_output(["/bin/ps","-p",str(producer["pid"]),"-o","ppid="],
                                                  text=True,timeout=5)
            assert int(actual_ppid) == cross_owner
            assert {cross_owner, producer["pid"]}.issubset(lock_openers())
        else:
            assert A.read(phase_native)["native_exit"] == 0
    else:
        assert retry_terminal.is_file() and A.read(retry_terminal)["actual_return_code"] == 0
        assert A.read(phase_native)["native_exit"] == 0

    held_now = lock_openers()
    own = os.getpid()
    own_ident = A.process_identity(own)
    assert own_ident and own not in held_now
    evidence = {"at":A.now(),"status":"CROSS_RETRY_GENERATION_BOUND_BEFORE_FISCAL_START",
        "scope":pair.SCOPE,"fiscal_waiter":{"pid":own,"ppid":os.getppid(),"pgid":own_ident[0],"start_identity_sha256":own_ident[1]},
        "replaced_waiters_exited":list(old_pids),"previous_fiscal_exit":A.pin(old_wait_exit),
        "previous_fiscal_blocked_result":A.pin(HERE/"RESULT.json"),
        "cross_retry_started":started_ref,"cross_retry_flock":held_ref,"cross_live_lease":live_ref,
        "cross_previous_real_failure":started["prior_pre_spawn_failure"],"cross_producer_launch":producer_ref,
        "cross_retry_owner_pid":cross_owner,"cross_retry_producer_pid":producer["pid"],
        "cross_result_expected_path":str(CROSS/"RESULT.json"),
        "cross_retry_terminal_expected_path":str(retry_terminal),"heavy_lock_path":str(A.HEAVY),
        "heavy_lock_inode":lock.st_ino,"actual_openers":held_now,"fiscal_stage":A.pin(pair.STAGING),
        "fiscal_output_before_reattach":False,"daily_terminal_expected_path":str(SUCCESSOR)}
    A.save(BIND,evidence)
    return evidence


def gate(base_gate, binding):
    facts = base_gate()
    if not facts["ready"]:
        return facts
    terminal_path = Path(binding["cross_retry_terminal_expected_path"])
    if not terminal_path.is_file():
        return facts | {"ready":False}
    terminal_ref, terminal = read_pin(terminal_path)
    assert terminal["actual_return_code"] == 0 and terminal["started"] == binding["cross_retry_started"]
    assert terminal["lock_reacquired"] == binding["cross_retry_flock"]
    cross_result_ref = facts["cross_result"]
    assert terminal["result"] == cross_result_ref and cross_result_ref["path"] == binding["cross_result_expected_path"]
    cross = A.read(A.checked(cross_result_ref))
    assert cross["evidence"]["admission"] == binding["cross_retry_flock"]
    elapsed = datetime.fromisoformat
    assert elapsed(A.read(A.checked(binding["cross_retry_flock"]))["at"]) <= elapsed(cross["at"]) <= elapsed(terminal["at"])
    for phase in ("compute","check"):
        prefix = RETRY / "native" / pair.CROSS_SCOPE
        native = cross["evidence"]["native"][phase]
        assert Path(native["exit"]["path"]) == prefix / f"{phase}.exit.json"
        assert Path(native["launch"]["path"]) == prefix / f"{phase}.launch.json"
        launch = A.read(A.checked(native["launch"]))
        exit_ = A.read(A.checked(native["exit"]))
        assert launch["pid"] == exit_["pid"] and exit_["native_exit"] == 0
        assert exit_["identity"] == launch["identity"] and exit_["source"] == "OWN_SUBPROCESS_WAIT"
        assert A.process_identity(exit_["pid"]) != tuple(exit_["identity"])
    assert cross["evidence"]["native"]["compute"]["launch"] == binding["cross_producer_launch"]
    assert binding["cross_retry_owner_pid"] not in lock_openers()
    return facts | {"cross_retry_terminal":terminal_ref,"cross_pre_fiscal_flock":binding["cross_retry_flock"],
                    "cross_retry_binding":A.pin(BIND)}


def main(sha):
    with (HERE / "recovery_wait_once.lock").open("a+b") as guard:
        fcntl.flock(guard.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        binding = bind(sha)
        pair.CROSS_PID = binding["cross_retry_owner_pid"]
        previous = pair.prerequisites
        pair.prerequisites = lambda: gate(previous, binding)
        queue_wait.note("EXACT_CROSS_RETRY_BOUND_NO_FISCAL_LAUNCH", binding)
        return queue_wait.main(sha)


if __name__ == "__main__":
    stage_digest, = sys.argv[1:]
    raise SystemExit(main(stage_digest))
