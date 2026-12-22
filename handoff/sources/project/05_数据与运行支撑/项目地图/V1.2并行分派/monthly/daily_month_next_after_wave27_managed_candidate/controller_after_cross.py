"""Continue the next exact daily/month pair after the actual Cross26 terminal."""
import argparse
from datetime import datetime, timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time


BASE = Path(__file__).resolve().parent
LANES = BASE.parents[1]
MANAGED, ADOPTION = BASE / "managed_pair_candidate", BASE / "adoption_candidate"
ADOPTER = ADOPTION / "adopt.py"
CONTROLLER_ENTRY = MANAGED / "controller.py"
FISCAL = LANES / "fiscal/wave27_next_frozen_candidate"
FOLLOW = FISCAL / "managed_candidate/moderator_follow"
PRIOR = FOLLOW / "controller_fiscal_to_cross_attempt_001"
JOB_NAME = "day02-month33-after-cross016-024"
JOB = MANAGED / "controller_runs" / JOB_NAME
PAIR = ["other39-daily6.02.2024", "month61.33.2018"]
AFTER = {"OTHER39_daily6_formal_axis_current": [905, 54030066],
         "MONTH61_formal_axis_current": [663, 19093915]}

support_path = FOLLOW / "controller_fiscal_to_cross.py"
if sha256(support_path.read_bytes()).hexdigest() != "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e":
    raise ValueError("original controller receipt module changed")
spec = spec_from_file_location("_wave27_controller_receipts", support_path)
support = module_from_spec(spec)
spec.loader.exec_module(support)
need, now, pin, read, seal = support.require, support.now, support.pin, support.read, support.seal
invoke, watcher_identity = support.invoke, support.watcher_identity


def release_manifest():
    sources = []
    for folder, digest, members in (
        (BASE, "47cec1cc36ae679202ae6ac324d009cfdaba1907cb0f022894565e3b5bb8431e", "sources"),
        (ADOPTION, "e98d7e547060e1f05e7502601f9e6fbb043f1d0490f1a17fb05b1a469d4ab6c5", "paths"),
    ):
        path = folder / "RELEASE.json"
        ref = pin(path)
        need(ref["sha256"] == digest, "unexpected original release: " + str(path))
        for source in read(path)[members].values():
            original = Path(source["path"])
            need((original.is_relative_to(BASE) or original.is_relative_to(LANES))
                 and original.resolve() == original and pin(original) == source, "released input changed")
        sources.append(ref)
    return sources


def wait_cross():
    start = read(PRIOR / "START.json")
    identity = watcher_identity(start["pid"])
    deadline = time.monotonic() + 4500
    while True:
        try:
            value = read(PRIOR / "RESULT.json")
        except (FileNotFoundError, json.JSONDecodeError):
            if (PRIOR / "FAILURE.json").is_file():
                raise ValueError("fiscal-to-Cross controller has a preserved failure")
            need(watcher_identity(start["pid"]) == identity and bool(identity), "original Cross monitor disappeared")
            need(time.monotonic() < deadline, "timed out observing the prior original task")
            time.sleep(8)
        else:
            need(value["status"] == "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK"
                 and value["cross_formal_bucket_credit"] == 0, "actual Cross predecessor result did not pass")
            return value


def signed_slot(out, binding, stage, cross, request, request_ref):
    proof = binding["wave27_handoff"]["cross_if_preceded"]
    need(binding["issuer_chat"] == support.CONTROLLER and binding["pair"] == PAIR
         and binding["decision"] == "RUN_DAILY02_2024_AND_MONTH33_2018_AFTER_FISCAL130"
         and binding["request"] == request_ref and binding["controller_pid"] == request["pid"]
         and binding["controller_identity"] == request["identity"]
         and binding["contract_sha256"] == stage["contract_sha256"] == request["contract_sha256"]
         and binding["fiscal_formal"] == stage["fiscal"]
         and proof["terminal"] == cross["cross_terminal"], "wrong unsigned pair request or predecessor")
    start = now()
    close = datetime.fromisoformat(proof["closed_at"])
    need(start >= close, "Cross predecessor close is still in the future")
    path = JOB / "JOINT_SLOT.json"
    digest = JOB / "JOINT_SLOT.sha256"
    need(not path.exists() and not digest.exists(), "unknown or previously issued pair slot")
    slot = seal(path, binding | {"start_at": start.isoformat(), "end_at": (start + timedelta(minutes=25)).isoformat()})
    with digest.open("x", encoding="ascii") as marker:
        marker.write(slot["sha256"] + "\n")
        marker.flush()
        os.fsync(marker.fileno())
    need(digest.read_text().strip() == slot["sha256"], "signature marker readback changed")
    seal(out / "SLOT_PUBLISHED.json", {"slot": slot, "marker": pin(digest), "cross": cross["cross_terminal"]})


def execute_native(out, stage, cross):
    fiscal = stage["fiscal"]
    args = ["--job", JOB_NAME, "--formal", fiscal["path"], "--formal-sha256", fiscal["sha256"],
            "--contract-sha256", stage["contract_sha256"], "--wait-seconds", "180"]
    argv = [sys.executable, "-I", "-B", str(CONTROLLER_ENTRY), "dispatch", *args]
    with (out / "dispatch.stdout").open("xb") as stdout, (out / "dispatch.stderr").open("xb") as stderr:
        proc = subprocess.Popen(argv, cwd=support.ROOT, stdout=stdout, stderr=stderr, start_new_session=True)
    launch = seal(out / "DISPATCH_LAUNCH.json", {"pid": proc.pid, "argv": argv, "at": now().isoformat()})
    request_path = JOB / "REQUEST.json"
    launch_path = JOB / "LAUNCH.json"
    expires = time.monotonic() + 174
    while not request_path.is_file() or not launch_path.is_file():
        need(proc.poll() is None and time.monotonic() < expires, "original pair parent did not present a live request")
        time.sleep(.2)
    request, native_launch = read(request_path), read(launch_path)
    need(request["pid"] == native_launch["pid"] and native_launch["dispatcher_pid"] == proc.pid
         and request["pair"] == PAIR and bool(watcher_identity(request["pid"])), "foreign or unavailable pair parent")
    binding = invoke(out, "02-slot-binding", CONTROLLER_ENTRY, "slot-binding", *args)
    need(proc.poll() is None and time.monotonic() < expires, "original parent signing window elapsed")
    signed_slot(out, binding, stage, cross, request, pin(request_path))
    code = proc.wait(timeout=1800)
    seal(out / "DISPATCH_WAIT.json", {"source": "ACTUAL_CHILD_WAIT", "pid": proc.pid,
         "exit": code, "launch": launch, "at": now().isoformat(),
         "stdout": pin(out / "dispatch.stdout"), "stderr": pin(out / "dispatch.stderr")})
    need(code == 0, "original daily/month dispatcher failed; preserve the actual files")
    wait = read(JOB / "WAIT.json")
    need(wait["native_exit"] == 0 and wait["source"] == "ACTUAL_PARENT_WAIT", "original native wait did not pass")


def run(out, sealed):
    need(os.environ.get("CODEX_THREAD_ID") == support.CONTROLLER, "wrong controller chat")
    seal(out / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "pair": PAIR,
         "seals": sealed, "prior_actual_controller": pin(PRIOR / "START.json")})
    cross = wait_cross()
    need(release_manifest() == sealed, "original release moved while watching the predecessor")
    stage = invoke(out, "01-stage", CONTROLLER_ENTRY, "stage")
    need(stage["status"] == "READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE" and stage["pair"] == PAIR
         and stage["stage"] is True and stage["fiscal"] == cross["fiscal_formal"] and not JOB.exists(),
         "exact prepared day/month production scope was not ready")
    execute_native(out, stage, cross)
    job_args = ["--job", JOB_NAME]
    released = invoke(out, "03-release", MANAGED / "release.py", "release", *job_args)
    readback = invoke(out, "04-terminal-readback", MANAGED / "release.py", "terminal-readback", *job_args)
    need(released == readback and readback["status"] == "ACTUAL_PAIR_DAY02_MONTH33_RELEASED"
         and readback["pair"] == PAIR and readback["actual_parent_wait"] == pin(JOB / "WAIT.json")
         and readback["same_inode_release"] == pin(JOB / "SAME_INODE_RELEASE.json")
         and readback["formal_write"] is False, "actual pair terminal could not be reproduced")
    invoke(out, "05-gate", ADOPTER, "gate", *job_args)
    review = invoke(out, "06-review", ADOPTER, "review", *job_args)
    plan = invoke(out, "07-plan", ADOPTER, "plan", *job_args)
    need(review["status"] == "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED" and review["formal_write"] is False
         and review["evidence"] == plan["evidence"] and plan["issuer_chat"] == support.CONTROLLER and plan["pair"] == PAIR
         and plan["evidence"]["projected_counts"] == AFTER and plan["formal_output"] == str(ADOPTION / "FORMAL_POST.json"),
         "independent original review differs from formal plan")
    grant = seal(ADOPTION / "CONTROLLER_ACTUAL_DAY02_MONTH33_GRANT.json", plan)
    final_args = [*job_args, "--grant", grant["path"], "--grant-sha256", grant["sha256"]]
    posted = invoke(out, "08-post-once", ADOPTER, "post-once", *final_args)
    final = invoke(out, "09-final-readback", ADOPTER, "final-readback", *final_args)
    formal_path = ADOPTION / "FINAL_READBACK.json"
    need(final == posted == read(formal_path) and final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and final["scope"] == PAIR and final["counts"] == AFTER and final["repeat_added"] == 0
         and final["formal_grant"] == grant and final["same_inode_release"] == readback["same_inode_release"]
         and (final["key_total_this_pair"], final["sample_total_this_pair"]) == (94065, 1536),
         "original formal pair did not read back")
    seal(out / "RESULT.json", {"status": "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK",
         "at": now().isoformat(), "job": JOB_NAME, "pair": PAIR, "formal": pin(formal_path),
         "cross_terminal": cross["cross_terminal"], "counts": AFTER})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("verify", "run"))
    mode = parser.parse_args().mode
    sealed = release_manifest()
    if mode == "verify":
        print(json.dumps(sealed, ensure_ascii=False))
        return 0
    out = BASE / "controller_after_cross_run_001"
    out.mkdir()
    try:
        run(out, sealed)
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        seal(out / "FAILURE.json", {"status": "PRESERVE_NATIVE_PAIR_ATTEMPT",
             "at": now().isoformat(), "reason": str(error), "job": JOB_NAME})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
