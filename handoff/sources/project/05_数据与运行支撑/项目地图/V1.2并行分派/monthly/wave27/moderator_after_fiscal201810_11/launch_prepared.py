"""Start the previously verified day/month pair after the actual fiscal posting."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
sys.path.insert(0, str(WAVE))
import coordinator
import queue_next
from pair_binding import CONTRACT, ISSUER, PY, REAL_LOCK, checked, need, pin, read, seal
from pair_parent import observed_openers, runtime


def now():
    return datetime.now(timezone.utc)


def wait_for_request(process, path):
    until = time.monotonic() + 45
    while time.monotonic() < until and process.poll() is None:
        if path.is_file():
            try:
                return read(path)
            except json.JSONDecodeError:
                pass
        time.sleep(0.1)
    raise RuntimeError("Original joint controller did not issue a live request")


def released(wait, lock, tracked):
    need(set(tracked).isdisjoint(observed_openers(REAL_LOCK)), "JOINT_NATIVE_OWNER_STILL_HAS_DESCRIPTOR")
    with REAL_LOCK.open("rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        observed = os.fstat(lease.fileno())
        need((observed.st_dev, observed.st_ino) == (lock["device"], lock["inode"]), "JOINT_RELEASE_WRONG_INODE")
        acquired = now().isoformat()
    return seal(HERE / "JOINT_SAME_LOCK_RELEASE.json", lock | {
        "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "native_parent_wait": wait,
        "acquired_at": acquired, "closed_at": now().isoformat(), "acquired": True, "closed": True,
    })


def main():
    preparation = read(HERE / "PREDECESSOR_READBACK.json")
    release, contract = coordinator.load_release(preparation["release"]["sha256"])
    queue = {name: preparation[name] for name in ("predecessors", "shared_lock")}
    fiscal = Path(contract["queue"]["fiscal_root"])
    formal = fiscal / "formal_post_candidate/FORMAL_ACCEPTANCE.json"
    posted = read(formal)
    need(posted["status"] == "PASS_FISCAL_201810_201811_OFFICIAL" and posted["official_months"] == 108
         and posted["official_keys"] == 41535018 and posted["repeat_added"] == 0, "FISCAL_POST_NOT_CONFIRMED")
    checked(posted["formal_index"])
    joint_queue = queue | {"start_at": now().isoformat()}
    _, identity, available = runtime(contract["installed"])
    need(queue_next.validate(joint_queue, contract["queue"], identity, observed_openers(REAL_LOCK))
         == preparation["real"], "JOINT_PREDECESSORS_DRIFT")
    coordinator.daily_entry(contract).checked_predecessors(joint_queue)
    need(available() >= contract["resource_group"]["rss"] and not observed_openers(REAL_LOCK), "JOINT_RESOURCES_UNAVAILABLE")

    job = WAVE / "controller_runs/moderator_after_fiscal201810_11"
    need(not job.exists(), "USE_EXISTING_JOINT_JOB_HANDLE")
    command = [str(PY), "-I", "-B", str(WAVE / "coordinator.py"), "real", "--release-sha256",
               release["sha256"], "--job", job.name, "--wait-seconds", "120"]
    stdout = HERE / "joint.stdout"
    stderr = HERE / "joint.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err:
        process = subprocess.Popen(command, stdout=out, stderr=err)
        seal(HERE / "JOINT_LAUNCH.json", {"at": now().isoformat(), "pid": process.pid,
                                          "command": command, "formal_fiscal_acceptance": pin(formal)})
        try:
            request_path = job / "REQUEST.json"
            request = wait_for_request(process, request_path)
            need(request["pid"] == process.pid and tuple(request["identity"]) == identity(process.pid)
                 and request["release"] == release and request["contract"] == pin(CONTRACT)
                 and request["pair"] == contract["pair"], "JOINT_REQUEST_SCOPE_OR_IDENTITY_DRIFT")
            start = now()
            slot = queue | {"issuer_chat": ISSUER, "decision": contract["decision"],
                            "controller_pid": process.pid, "controller_identity": request["identity"],
                            "request": pin(request_path), "release": release, "contract": pin(CONTRACT),
                            "pair": contract["pair"], "start_at": start.isoformat(),
                            "end_at": (start + timedelta(minutes=75)).isoformat()}
            queue_next.validate(slot, contract["queue"], identity, observed_openers(REAL_LOCK))
            ref = seal(job / "JOINT_SLOT.json", slot)
            with (job / "JOINT_SLOT.sha256").open("x") as signed:
                signed.write(ref["sha256"] + "\n")
                signed.flush()
                os.fsync(signed.fileno())
            print(json.dumps({"pid": process.pid, "slot": ref}), flush=True)
            status = process.wait()
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait()
    outcome = pin(job / "RESULT.json") if (job / "RESULT.json").is_file() else None
    wait = seal(job / "WAIT.json", {"at": now().isoformat(), "pid": process.pid, "source": "ACTUAL_PARENT_WAIT",
                                    "native_exit": status, "controller_result": outcome,
                                    "stdout": pin(stdout), "stderr": pin(stderr)})
    if status == 0:
        result = read(checked(outcome))
        need(result["status"] == "PASS_PAIR" and result["shared_fd_closed"], "ORIGINAL_JOINT_RESULT_NOT_PASS")
        released(wait, queue["shared_lock"], [process.pid])
    return status


if __name__ == "__main__":
    raise SystemExit(main())
