"""Continue the original 195372 cold resume from the latest real pair release."""
import argparse
from datetime import datetime, timedelta
import fcntl
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
ROOT = next(path for path in HERE.parents if path.name == "量化研究")
LANES = ROOT / "05_数据与运行支撑/项目地图/V1.2并行分派"
PAIR = LANES / "monthly/daily_month_next_after_wave27_managed_candidate"
PRIOR = PAIR / "controller_after_cross_run_001"
ORIGINAL_FINAL = PAIR / "adoption_candidate/FINAL_READBACK.json"
ENTRY = HERE / "controller.py"
ATTEMPT = HERE.parent / "attempt-001"
SCOPE = "tech265.44.2012.195372"
LOCK = LANES / "v12-heavy.lock"

support_path = (LANES / "fiscal/wave27_next_frozen_candidate/managed_candidate/moderator_follow"
                / "controller_fiscal_to_cross.py")
if sha256(support_path.read_bytes()).hexdigest() != "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e":
    raise ValueError("original controller receipt module changed")
spec = spec_from_file_location("_original_195372_controller_receipts", support_path)
support = module_from_spec(spec)
spec.loader.exec_module(support)
need, now, pin, read, seal = support.require, support.now, support.pin, support.read, support.seal
invoke, identity = support.invoke, support.watcher_identity


def wait_pair():
    start = read(PRIOR / "START.json")
    running = identity(start["pid"])
    limit = time.monotonic() + 7200
    while True:
        try:
            result = read(PRIOR / "RESULT.json")
        except (FileNotFoundError, json.JSONDecodeError):
            need(not (PRIOR / "FAILURE.json").is_file(), "prior original day/month pair stopped")
            need(bool(running) and identity(start["pid"]) == running, "prior day/month controller disappeared")
            need(time.monotonic() < limit, "prior day/month pair wait exceeded")
            time.sleep(8)
        else:
            need(result["status"] == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK"
                 and result["formal"] == pin(ORIGINAL_FINAL), "prior pair does not have its original formal receipt")
            return read(ORIGINAL_FINAL)


def validated_offer(offer, pair):
    fields = offer["slot_fields"]
    predecessor = fields["predecessor"]
    need(offer["status"] == "UNSIGNED_195372_FUTURE_SLOT_FIELDS" and fields["scope"] == SCOPE
         and fields["issuer"] == support.CONTROLLER and fields["entry"] == pin(ENTRY)
         and fields["maximum_minutes"] == 30 and fields["formal_credit"] == 0
         and predecessor["latest_required_owner"] == "DAY02_MONTH33"
         and predecessor["latest_required_same_inode_release"] == pair["same_inode_release"]
         and predecessor["shared_inode"]["path"] == str(LOCK), "195372 does not bind the exact latest released predecessor")
    return fields


def native_attempt(out, fields):
    expected = fields["predecessor"]["shared_inode"]
    need(not os.path.lexists(ATTEMPT), "195372 attempt already exists")
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        metadata = os.fstat(lease.fileno())
        need((metadata.st_dev, metadata.st_ino) == (expected["device"], expected["inode"]), "original production inode changed")
        started = now()
        need(datetime.fromisoformat(fields["predecessor"]["minimum_new_slot_start"]) <= started,
             "actual latest predecessor clock is in the future")
        ATTEMPT.mkdir()
        slot = seal(ATTEMPT / "SLOT.json",
                    fields | {"start_at": started.isoformat(), "end_at": (started + timedelta(minutes=30)).isoformat()})
        argv = [sys.executable, "-I", "-B", "-u", str(ENTRY), "attach",
                "--slot-sha256", slot["sha256"], "--lease-fd", str(lease.fileno())]
        with subprocess.Popen(argv, cwd=ROOT, pass_fds=(lease.fileno(),),
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            launched = seal(out / "ACTUAL_ATTACH_LAUNCH.json", {"at": now().isoformat(), "pid": child.pid,
                            "argv": argv, "slot": slot, "inherited_lease": expected})
            stdout, stderr = child.communicate()
        waited = seal(out / "ACTUAL_ATTACH_WAIT.json", {"at": now().isoformat(), "pid": child.pid, "launch": launched,
                      "exit": child.returncode, "stdout": stdout, "stderr": stderr})
    seal(out / "COORDINATOR_DESCRIPTOR_CLOSED.json", {"at": now().isoformat(), "attach_wait": waited, "lease": expected})
    if child.returncode:
        if (ATTEMPT / "controller_launch/WAIT.json").is_file():
            invoke(out, "02-close-preserved-failure", ENTRY, "close", "--slot-sha256", slot["sha256"])
        raise ValueError("original technical lane failed; actual receipts preserved")
    return slot


def run(out, released):
    need(os.environ.get("CODEX_THREAD_ID") == support.CONTROLLER, "wrong current original controller")
    seal(out / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "scope": SCOPE,
         "source": released, "prior_actual_controller": pin(PRIOR / "START.json")})
    pair = wait_pair()
    need(release() == released, "released technical source changed while waiting")
    proposal = invoke(out, "01-actual-preview", ENTRY, "preview")
    slot = native_attempt(out, validated_offer(proposal, pair))
    result = invoke(out, "02-original-close", ENTRY, "close", "--slot-sha256", slot["sha256"])
    final = ATTEMPT / "controller_launch/FINAL_READBACK.json"
    need(result == read(final) and result["status"] == "ACTUAL_195372_PARENT_AND_ORIGINAL_AB_SAME_INODE_CLOSED"
         and result["scope"] == SCOPE and (result["native_scope_keys"], result["new_keys"]) == (79000, 2528)
         and result["original_numeric_samples"] == result["formal_credit"] == 0, "actual original technical result differed")
    seal(out / "RESULT.json", {"status": "ACTUAL_TECH265_195372_NATIVE_READBACK_PASSED",
         "at": now().isoformat(), "native": pin(final), "pair_formal": pin(ORIGINAL_FINAL)})


def release():
    return support.released(HERE, "RELEASE.json",
                           "e7a3d2ce118775856b6c1aaeb2de63dc049ac5f9f0ec3890147a5488bcc49a0e", "members")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("verify", "run"))
    mode = parser.parse_args().mode
    actual = release()
    if mode == "verify":
        print(json.dumps(actual, ensure_ascii=False))
        raise SystemExit(0)
    evidence = HERE / "controller_after_day_month_run_001"
    evidence.mkdir()
    try:
        run(evidence, actual)
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        seal(evidence / "FAILURE.json", {"status": "PRESERVE_ORIGINAL_195372_STATE",
             "at": now().isoformat(), "reason": str(error), "scope": SCOPE})
        print(str(error), file=sys.stderr)
        raise SystemExit(75)
