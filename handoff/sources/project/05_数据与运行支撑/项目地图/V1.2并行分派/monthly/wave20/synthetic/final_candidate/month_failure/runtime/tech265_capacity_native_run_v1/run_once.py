"""Invoke exactly the adopted TECH265 native compute/check without owning the fiscal queue."""
from hashlib import sha256
from pathlib import Path
import fcntl
import json
import os
import shutil
import signal
import sqlite3
import sys
import time
from uuid import uuid4

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT/"scheduler_v2"))
from contracts import load_plan, require
from pipeline import checked_receipt, terminal_proof, worker_limit
from processes import completion_proof, group_rss, launch_proof, spawn, write_marker

GIB = 1 << 30
ATTEMPT = 900001
ID = "price265_2010_44_native122988_capacity"
INPUT = ROOT/"tech265_capacity_queue_append_v1/TECH265_CAPACITY_CONTROL.json"
CONTROL_SHA = "86447e51c47e43abeccd073d415bd89801636ab8cfda6c5e061b561ec1e4c644"
EXPECTED_ID = "20e2904198e1d05aa09d1e0f1f0f975d3d16284ad918087c2ea81c5759c09bd3"


def pinned(ref):
    path = Path(ref["path"])
    data = path.read_bytes()
    require(path.resolve() == path and len(data) == ref["bytes"] and
            sha256(data).hexdigest() == ref["sha256"], f"pin drift {path}")
    return path


def doc(path):
    return json.loads(path.read_bytes())


def preflight():
    require(sha256(INPUT.read_bytes()).hexdigest() == CONTROL_SHA, "capacity control drift")
    control = doc(INPUT)
    root, limits, all_nodes, _ = load_plan(pinned(control["config"]), pinned(control["registry"]), verify_inputs=False)
    node = all_nodes[ID]
    require(node["identity"] == EXPECTED_ID and control["task"] == ID and limits["memory_budget_bytes"] == 9*GIB,
            "unexpected native task")
    release = pinned(control["release_file_expected"])
    require(release.read_bytes() == pinned(control["template_exact_bytes"]).read_bytes(), "new adoption does not match task")
    authority = doc(ROOT/"controller_checks/price265_annual_capacity_execution_adoption.json")
    require(authority["status"] == "ADOPTED_EXECUTION_ONLY_NOT_RESULT_ACCEPTANCE" and authority["no_efficacy"] is True and
            authority["authority_path"] == str(release) and authority["authority_sha256"] == control["release_file_expected"]["sha256"] and
            authority["scope"]["keys"] == 79632 and authority["scope"]["output_cap"] == 256*(1<<20), "root adopted different scope")
    for ref in node["task"]["inputs"]:
        pinned(ref)
    output = Path(node["task"]["outputs"][0])
    state = doc(root/"status.json")
    require(root == ROOT/"runtime/state" and not output.exists() and
            not (root/"attempts"/ID).exists(), "native task path is already occupied")
    with sqlite3.connect((root/"pipeline.sqlite3").as_uri()+"?mode=ro", uri=True) as db:
        require(db.execute("SELECT 1 FROM tasks WHERE id=?",(ID,)).fetchone() is None, "task already owned by fiscal queue")
    require(node["work_resource"]["rss_bytes"] == GIB and node["check_resource"]["rss_bytes"] == GIB and
            state["resources"]["reserved_rss_bytes"] + GIB <= 9*GIB and
            shutil.disk_usage(output.parent).free >= 8*GIB + 3*256*(1<<20), "insufficient joint resources")
    return root, node


def phase(root, node, name, lease, *, mode="fresh", timeout_seconds=None,
          production_lease_fd=None, production_lease_path=None):
    """Start a native phase with the caller's private lease and optional shared lease."""
    if type(lease) is not int:
        raise ValueError("missing standalone lease")
    require(mode in {"fresh", "checkpoint"}, "STANDALONE_PHASE_MODE")
    if timeout_seconds is not None:
        require(type(timeout_seconds) in {int, float} and
                0 < timeout_seconds <= node["task"]["timeout_seconds"], "STANDALONE_PHASE_TIME_BUDGET")
    shared = {}
    if production_lease_fd is not None or production_lease_path is not None:
        from pipeline import inherited_production_lease

        require(type(production_lease_fd) is int, "PRODUCTION_LEASE_ARGUMENTS")
        fd = inherited_production_lease(production_lease_fd, production_lease_path, root)
        private = os.fstat(lease)
        production = os.fstat(fd)
        require((private.st_dev, private.st_ino) != (production.st_dev, production.st_ino),
                "STANDALONE_PRODUCTION_AND_PRIVATE_LEASE_COLLIDE")
        shared["production_lease_fd"] = fd
    resource = node["work_resource" if name=="compute" else "check_resource"]
    worker = spawn(node["task"], node["identity"], name, mode, ATTEMPT, resource, root, lease,
                   1<<20, uuid4().hex, **shared)
    start = time.monotonic()
    if timeout_seconds is not None:
        worker.deadline = min(worker.deadline, start+timeout_seconds)
    write_marker(HERE/(name.upper()+"_LAUNCH.json"),dict(worker_pid=worker.pid,attempt=ATTEMPT,
        attempt_dir=str(worker.directory),task=ID,mode=mode))
    print(f"{name} native worker PID {worker.pid} in {worker.directory}", flush=True)
    reason = None
    error = None
    try:
        while True:
            worker.drain()
            worker.last_rss = group_rss().get(worker.pid, 0)
            worker.peak_rss = max(worker.last_rss, worker.peak_rss)
            reason = worker_limit(worker, node, root, 8*GIB)
            code = worker.process.poll()
            if code is not None or reason:
                if worker.pid in group_rss():
                    worker.stop()
                    reason = reason or "UNSETTLED_GROUP_MEMBER_AFTER_WORKER_EXIT"
                worker.drain(final=True)
                break
            time.sleep(.20)
    except BaseException as exc:
        reason = f"{type(exc).__name__}: {exc}"
        error = exc
        if worker.process.poll() is None:
            worker.stop()
    finally:
        launch = launch_proof(worker.directory, worker.claim_token)
        completion = completion_proof(worker.directory, launch)
        ref = terminal_proof(worker.directory, launch, completion)
        record = ref | dict(phase=name, mode=worker.mode, supervisor_exit=worker.process.returncode,
            peak_group_rss_sampled=worker.peak_rss, log_written_bytes=worker.log_written,
            log_discarded_bytes=worker.log_dropped, reconciled_orphan=False, reason=reason,
            wall_seconds=time.monotonic()-start, sqlite_written=False, attempt=ATTEMPT)
        write_marker(worker.directory/"exit.json",record)
        write_marker(HERE/(name.upper()+"_WAIT.json"),record)
        worker.process.stdout.close()
    if error is not None:
        raise error
    require(reason is None and record["native_exit"] == 0 and record["supervisor_exit"] == 0, "native phase failed: "+str(record))
    return worker.receipt


def stop(_sig, _frame):
    raise KeyboardInterrupt("owned standalone supervisor stopped")


def main():
    for name in (signal.SIGINT,signal.SIGHUP,signal.SIGTERM):
        signal.signal(name, stop)
    start=time.monotonic()
    with (HERE/"standalone.lock").open("xb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            state,node=preflight()
            write_marker(HERE/"PREFLIGHT.json",dict(scope=ID,identity=node["identity"],runner_pid=os.getpid(),
                sqlite_written=False, disk_free_before=shutil.disk_usage(HERE).free,production_allowance=GIB))
            phase(state,node,"compute",lock.fileno())
            receipt=phase(state,node,"check",lock.fileno())
            result=checked_receipt(receipt,node)
            observed=doc(receipt)["observed"]["counts"]
            require(observed["structure"]["checked"]==79632 and observed["numeric"]["checked"]==16, "scope count mismatch")
        except BaseException as error:
            write_marker(HERE/"TERMINAL.json",dict(status="NOT_PASSED",phase_error=repr(error),runner_pid=os.getpid(),
                wall_seconds=time.monotonic()-start,sqlite_written=False))
            raise
        write_marker(HERE/"TERMINAL.json",dict(status="NATIVE_COMPUTE_AND_CHECK_PASSED",runner_pid=os.getpid(),
            receipt=str(receipt),output_identity=result,counts=observed,wall_seconds=time.monotonic()-start,
            sqlite_written=False))
        print("native compute/check complete",flush=True)


if __name__ == "__main__":
    main()
