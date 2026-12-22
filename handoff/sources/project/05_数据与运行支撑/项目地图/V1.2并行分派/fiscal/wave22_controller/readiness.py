"""Read the exact next fiscal scope after the actual Wave32 handoff."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
ISSUER = "REF_REDACTED"
SCOPE = "fiscal162.201910.201911"
JOB = "moderator-after-technical196163-196419"
WAVE32 = LANES / "monthly/wave32_candidate"
FOLLOW = WAVE32 / "moderator_follow_candidate"
FINAL = FOLLOW / JOB / "FINAL_READBACK.json"
FORMAL = WAVE32 / "accepted_native_pair/FORMAL_POST.json"
PRECHECK = HERE.with_name("next_after_wave32_readonly_candidate") / "preflight.py"
READINESS = HERE / "READINESS.json"
PAIR = ["month61.36.2017", "other39-daily6.63.2023"]


def require(value, reason):
    if not value:
        raise ValueError(reason)


def pin(path):
    require(path.is_absolute() and path.is_relative_to(PROJECT) and path.resolve() == path,
            "EXPECTED_CANONICAL_PROJECT_FILE")
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def pinned_json(ref, expected=None):
    path = Path(ref["path"])
    require(expected is None or path == expected, "UNEXPECTED_PREREQUISITE_FILE")
    require(pin(path) == ref, "PREREQUISITE_DIGEST_CHANGED")
    body = json.loads(path.read_bytes())
    require(pin(path) == ref, "PREREQUISITE_CHANGED_WHILE_READING")
    return body


def process(pid):
    result = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "stat=", "-o", "lstart=", "-o", "command="],
                            capture_output=True, text=True, timeout=5, check=False)
    if result.returncode == 1 and not result.stdout.strip():
        return None
    require(result.returncode == 0, "WAVE32_PROCESS_LOOKUP_FAILED")
    state, *details = result.stdout.split(maxsplit=6)
    require(len(details) == 6, "WAVE32_PROCESS_LOOKUP_SHAPE_CHANGED")
    command = details[-1].strip()
    if state.startswith("Z"):
        return None
    script = f"{FOLLOW.relative_to(PROJECT)}/follow.py"
    require(f"{script} follow --job {JOB} " in command, "PID_IS_NOT_THE_ORIGINAL_WAVE32_FOLLOWER")
    return {"pid": pid, "born": " ".join(details[:5]), "command": command}


def formal():
    final_ref = pin(FINAL)
    final = pinned_json(final_ref, FINAL)
    body = pinned_json(final["formal_post"], FORMAL)
    require(final["status"] == body["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
            and final["job"] == JOB and final["repeat_added"] == body["repeat_added"] == 0
            and body["formal_write"] is True
            and [row["slots"] for row in body["events"]] == [[scope] for scope in PAIR]
            and all(row["effects"] is False for row in body["events"]), "EXPECTED_WAVE32_FORMAL_APPEND_REQUIRED")
    for key in ("parent_actual_wait", "same_inode_release", "daily_candidate", "month_candidate"):
        pinned_json(body[key])
    return final_ref, final


def prepare():
    verified, final = formal()
    completed = subprocess.run([sys.executable, "-B", str(PRECHECK)], cwd=PROJECT, capture_output=True,
                               text=True, timeout=250, check=True)
    result_ref = pin(Path(completed.stdout.strip()))
    preview = pinned_json(result_ref)
    prerequisites = preview["predecessors"]["downstream_predecessor_records"]
    require(prerequisites["wave32_formal_joint_post"] == final["formal_post"], "FISCAL_PRECHECK_WAVE32_DRIFT")
    for key in ("technical_native_wait", "technical_supplement", "technical_same_inode_release"):
        require("sha256" in prerequisites[key], "TECHNICAL_TERMINAL_REQUIRED")
        pinned_json(prerequisites[key])
    require(preview["scope"] == SCOPE and preview["precheck"]["native"]["keys"] == 779868
            and preview["current_formal_months"] == 118 and preview["current_formal_keys"] == 45401796
            and not any(preview[key] for key in ("production_lock_opened_or_acquired", "production_started",
                                                   "formal_written")), "EXPECTED_UNTOUCHED_FISCAL_SCOPE_REQUIRED")
    return {"status": "READY_FOR_FISCAL_COORDINATOR_STAGING", "scope": SCOPE, "wave32_final": verified,
            "wave32_formal": final["formal_post"], "readonly_precheck": result_ref, "keys": 779868,
            "authorization_issued": False, "production_started": False, "formal_written": False}


def follow(pid, timeout, poll):
    require(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_COORDINATOR_REQUIRED")
    deadline = time.monotonic() + timeout
    observed = None
    while not FINAL.is_file():
        current = process(pid)
        if FINAL.is_file():
            break
        require(current is not None and (observed is None or observed == current),
                "WAVE32_FOLLOWER_LOST_WITHOUT_FINAL_RECEIPT")
        if observed is None:
            print(json.dumps({"status": "WAITING_FOR_WAVE32", "observed": current}), flush=True)
            observed = current
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return 75
        time.sleep(min(poll, remaining))
    if READINESS.is_file():
        verified, final = formal()
        saved = pinned_json(pin(READINESS))
        require(saved["wave32_final"] == verified and saved["wave32_formal"] == final["formal_post"],
                "EXISTING_FISCAL_STAGE_RECEIPT_DRIFT")
        pinned_json(saved["readonly_precheck"])
    else:
        saved = prepare()
        with READINESS.open("x", encoding="utf-8") as stream:
            json.dump(saved, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        require(pinned_json(pin(READINESS)) == saved, "FISCAL_STAGE_RECEIPT_READBACK_FAILED")
    print(json.dumps(saved, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", required=True, type=int)
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument("--poll", type=int, default=5)
    args = parser.parse_args()
    try:
        require(args.pid > 1 and 0 <= args.timeout <= 14400 and 1 <= args.poll <= 30,
                "BOUNDED_COORDINATOR_WAIT_REQUIRED")
        raise SystemExit(follow(args.pid, args.timeout, args.poll))
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED", "reason": str(error)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(2)
