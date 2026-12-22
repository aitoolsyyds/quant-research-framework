"""Observe the exact current MONTH61 owner, then invoke the existing isolated entry once."""
import json
from pathlib import Path
import subprocess
import sys
import time

import prepare as p

MONTH = p.PARALLEL / "monthly/wave10"
SCOPE = "month61.33.2012"
BASE = MONTH / SCOPE
ACTIVITY = MONTH / "ACTIVITY.jsonl"
OWNER_PID = 12160
ADMISSION = p.WORK / "EXECUTION_ADMISSION.json"


def monthly_status():
    rows = [json.loads(line) for line in ACTIVITY.read_bytes().splitlines()]
    acquired, = (r for r in rows if r["event"] == "SHARED_HEAVY_LOCK_ACQUIRED" and r["pid"] == OWNER_PID)
    lock = p.lock_state()
    assert acquired["scope"] == SCOPE
    assert (acquired["device"], acquired["inode"]) == (lock["device"], lock["inode"])
    return rows, acquired, lock


def monthly_terminal(rows, acquired, lock):
    attempts = BASE / "native_state/attempts" / SCOPE
    observed = list(attempts.glob("*/exit.json"))
    for path in observed:
        state = p.prior.read(path)
        assert state["native_exit"] == state["supervisor_exit"] == 0 and state["reason"] is None, (
            "MONTHLY_NATIVE_FAILED", path, p.prior.pin(path), state["native_exit"], state["supervisor_exit"])
    proof_path = BASE / "VERIFIED.json"
    if not proof_path.is_file() or any(p.prior.process_identity(pid) for pid in (OWNER_PID, 12167, 12169)):
        return None
    proof = p.prior.read(proof_path)
    verified, = (r for r in rows if r["event"] == "VERIFIED")
    assert p.prior.pin(proof_path) == verified["output"]
    assert proof["status"] == "PASS" and proof["scope"] == SCOPE
    native = {}
    pids = {OWNER_PID}
    for expected_phase, name in (("compute", "native_compute"), ("check", "native_B")):
        phase = proof[name]
        exit_ref = phase["receipt"]
        assert Path(exit_ref["path"]).is_relative_to(attempts)
        exit_data = p.checked(exit_ref)
        assert exit_data["phase"] == expected_phase and exit_data["reason"] is None
        assert phase["exit_code"] == phase["supervisor_exit"] == exit_data["native_exit"] == exit_data["supervisor_exit"] == 0
        assert (phase["adapter_pid"], phase["supervisor_pid"]) == (exit_data["adapter_pid"], exit_data["supervisor_pid"])
        assert exit_data["reconciled_orphan"] is False
        pids.update((phase["adapter_pid"], phase["supervisor_pid"]))
        native[expected_phase] = dict(receipt=exit_ref, adapter_pid=phase["adapter_pid"],
                                      supervisor_pid=phase["supervisor_pid"], native_exit=exit_data["native_exit"])
    assert native["compute"]["adapter_pid"] == 12169 and native["compute"]["supervisor_pid"] == 12167
    summary = proof["B_summary"]
    assert summary["full_keys"] == 32086 and summary["sample_keys"] == 1464
    assert summary["differences"] == dict(structure=0, sample=0)
    comparison = p.checked(proof["B_receipt"])
    assert comparison["task_id"] == SCOPE and comparison["status"] == "passed" and comparison["complete"]
    assert comparison["comparison"]["passed"]
    assert proof["ready"] in comparison["observed"]["pins"] + comparison["artifacts"]
    p.checked(proof["ready"])
    b_report = p.checked(proof["B_report"])
    assert b_report["years"]["2012"] == summary
    if any(p.prior.process_identity(pid) for pid in pids):
        return None
    assert not lock["openers"], ("OTHER_LOCK_OWNER_PRESENT", lock)
    return dict(at=p.wave.now(), month_scope=SCOPE, month_lock_acquired=acquired, month_owner_gone=True,
                monthly_native_exits=native, B_summary=summary, B_receipt=proof["B_receipt"],
                verified=verified["output"], monthly_activity=p.prior.pin(ACTIVITY),
                lock_observed_after_all_owners_left=lock,
                daily=p.daily_admission(p.DAY_RESULT),
                prepared_result=p.prior.pin(p.RESULT), frozen_next_native=p.NATIVE)


def run():
    rows, acquired, lock = monthly_status()
    observation = dict(at=p.wave.now(), monthly_current_owner=acquired, shared_lock=lock,
                       monthly_process_identity=p.prior.process_identity(OWNER_PID),
                       daily_pass=p.daily_admission(p.DAY_RESULT), user_scope="SHARADAR:192451",
                       prepared_inputs=p.verify())
    p.prior.write(p.WORK / "EXECUTION_INITIAL_OBSERVATION.json", observation)
    print(json.dumps(dict(status="OBSERVING_ONLY_MONTHLY", initial_lock=lock["openers"])), flush=True)
    try:
        while True:
            rows, acquired, lock = monthly_status()
            admitted = monthly_terminal(rows, acquired, lock)
            if admitted:
                break
            if p.prior.process_identity(OWNER_PID) is None and not (BASE/"VERIFIED.json").is_file():
                raise RuntimeError(("MONTHLY_OWNER_LEFT_WITHOUT_COMPLETE_PASS", lock, rows[-1]))
            time.sleep(5)
    except (AssertionError, RuntimeError) as error:
        p.prior.write(p.WORK / "EXECUTION_PREDECESSOR_BLOCKED.json",
                      dict(at=p.wave.now(), reason=repr(error), lock_attempted=False))
        raise
    assert not (p.WORK / "TRIALS.jsonl").exists()
    assert not any((p.RUN / leaf).exists() for leaf in ("native","runs","READBACK.json"))
    cmd = p.invocation_commands()["future_only"]
    admitted["execution_command"] = cmd
    p.prior.write(ADMISSION, admitted)
    print(json.dumps(dict(status="MONTHLY_PASS_AND_RELEASE_OBSERVED", admitted=admitted["verified"],
                          source_native=p.NATIVE, command=cmd)), flush=True)
    with (p.WORK/"EXECUTION_NATIVE_SUPERVISOR.log").open("xb") as log:
        child = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        receipt = dict(at=p.wave.now(), pid=child.pid, identity=p.prior.process_identity(child.pid), command=cmd)
        p.prior.write(p.WORK / "EXECUTION_LAUNCH.json", receipt)
        code = child.wait()
    p.prior.write(p.WORK / "EXECUTION_SUPERVISOR_EXIT.json",
                  dict(receipt, exited_at=p.wave.now(), exit_code=code, source="OWN_SUBPROCESS_WAIT"))
    print(json.dumps(dict(exit_code=code, pid=child.pid)), flush=True)
    return code


if __name__ == "__main__":
    sys.exit(run())
