"""Reproduce three remaining review findings against scheduler v1 with synthetic tasks."""

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent / "validation"
sys.path[:0] = [str(VALIDATION), str(HERE.parent / "scheduler")]
from acceptance import Case, wait_for
import pipeline
from processes import Worker, process_identity
import state


def main(root):
    for f in ("synthetic_adapter.py", "validate.py"):
        shutil.copyfile(VALIDATION / f, root / f)
    Case.__init__.__globals__["HERE"] = root
    findings = {}

    location = root / "settle"
    location.mkdir()
    c = Case(location)
    target, _ = c.add("finished")
    c.save()
    state_dir, resource, plan, _ = pipeline.load_plan(location/"config.json", location/"policy.json")
    state_dir.mkdir()
    with state.connect(state_dir, create=True) as db:
        state.register(db, plan)
        assert state.claim(db, "finished", "compute", "fresh") == 1
        process = subprocess.Popen(["/usr/bin/true"], stdout=subprocess.PIPE, start_new_session=True)
        assert process.wait() == 0
        os.set_blocking(process.stdout.fileno(), False)
        attempt = state_dir/"attempts/finished/compute-001"
        attempt.mkdir(parents=True)
        target.mkdir()
        (target/"COMMIT.json").write_text("{}")
        worker = Worker(process.pid, process, "finished", "compute", "fresh", attempt,
                        resource["classes"]["production"], time.monotonic()+5, 4096)
        pipeline.progress_workers(db, {"finished": worker}, plan, state_dir, resource["min_free_disk_bytes"],
                                  stopping="paused")
        row = state.records(db)["finished"]
        assert row["state"] == "paused" and row["calculated"] == 0
        findings["exit_zero_discarded_on_pause"] = {"native_exit": 0, "settled_state": row["state"],
                                                   "calculated": row["calculated"], "phase": row["phase"]}

    location = root / "dependency"
    location.mkdir()
    c = Case(location)
    target, _ = c.add("upstream", resume="reuse_only")
    c.add("downstream", deps=("upstream",))
    target.mkdir()
    body = target/"values.json"
    body.write_text('{"x":3,"y":-1}')
    from hashlib import sha256
    (target/"COMMIT.json").write_text(json.dumps({"task_id":"upstream", "version":"synthetic-v1",
                                                "body_sha256":sha256(body.read_bytes()).hexdigest()}))
    c.save()
    initial = c.call("run")
    assert initial.returncode == 0, initial.stdout
    before = c.rows()["downstream"]
    with state.connect(c.state) as db:
        state.update(db, "upstream", "interrupted", "synthetic interruption")
    c.call("run")
    after = c.rows()["downstream"]
    assert before["state"]=="passed" and before["receipt"] and after["receipt"] is None and after["state"]=="blocked"
    findings["interrupted_dependency_discards_verified_receipt"] = {
        "downstream_before":before["state"], "downstream_after":after["state"], "receipt_lost":True,
        "dependency":"interrupted"}

    location = root / "orphan"
    location.mkdir()
    c = Case(location)
    target, _ = c.add("orphan", mode="resumable", resume="checkpoint")
    c.save()
    runner = subprocess.Popen(c.argv("run"), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    pid = None
    try:
        wait_for(lambda: (target/"PART.json").is_file() and c.rows()["orphan"]["pid"] is not None)
        original = c.rows()["orphan"]
        pid = original["pid"]
        identity = process_identity(pid)
        assert identity is not None and identity[0] == original["pgid"] == pid
        runner.kill()
        runner.communicate(timeout=5)
        pause = c.call("pause")
        blocked = c.call("run")
        assert pause.returncode == 0 and blocked.returncode == 2 and "LOCK" in blocked.stdout
        assert process_identity(pid) == identity
        findings["hard_kill_orphan_retains_lock_after_pause"] = {
            "scheduler_exit":runner.returncode, "pause_exit":pause.returncode, "run_exit":blocked.returncode,
            "worker_pid":pid, "worker_stayed_alive_after_pause":True, "reason":json.loads(blocked.stdout)["reason"]}
    finally:
        if runner.poll() is None:
            runner.kill()
            runner.communicate()
        if pid and process_identity(pid) == identity:
            os.killpg(pid, signal.SIGTERM)
    return findings


if __name__ == "__main__":
    with TemporaryDirectory(dir=HERE, prefix="v1_repros_") as temp:
        result = main(Path(temp))
    print(json.dumps(result, sort_keys=True))
