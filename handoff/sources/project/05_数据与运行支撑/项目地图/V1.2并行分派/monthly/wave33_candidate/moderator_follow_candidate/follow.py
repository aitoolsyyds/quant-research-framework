"""Run the original pair handoff from the sole coordinator once Fiscal124 is proved."""

import argparse
import ast
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
CANDIDATE = HERE.parent
sys.path.insert(0, str(CANDIDATE))
from borrow import checked as template
from contract import DAY, ISSUER, MONTH, PAIR, PY, REAL_LOCK, ROOT, checked, need, pin, read, read_pin
from fiscal_gate import FINAL as FISCAL_FINAL, Pending, custody as verify_custody, exact, timestamp, zero
from prepare_pair import publish, publish_bytes
from release import release_once
from review import original_functions


CONTROLLER = CANDIDATE / "controller.py"
STAGER = CANDIDATE / "preflight_candidate.py"
REVIEW = CANDIDATE / "review.py"
ADOPT = CANDIDATE / "admission/adopt.py"
ACCEPTED = CANDIDATE / "accepted_native_pair"
FORMAL_PAIR = ACCEPTED / "FORMAL_POST.json"
GRANT = ADOPT.parent / "MODERATOR_WAVE33_ACTUAL_PAIR_GRANT.json"
RUNS = CANDIDATE / "controller_runs"
SCOPES = {DAY: (59502, 72), MONTH: (24400, 1464)}
COUNTS = {"MONTH61_formal_axis_current": [661, 19041943], "OTHER39_daily6_formal_axis_current": [903, 53891400]}
DECISION = "RUN_DAILY00_2024_AND_MONTH43_2017_AFTER_FISCAL124_AND_CROSS176_184"
POST = "POST_WAVE33_ACTUAL_DAILY00_2024_AND_MONTH43_2017_TOGETHER"
PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"
NATIVE_WAIT_SECONDS = 180
PAIR_MINUTES = 25
DEFAULT_JOB = "moderator-after-fiscal124"


wanted = {"now", "command", "json_output", "completed", "process", "args_for", "signed_slot", "start_dispatch",
          "assert_dispatch_live", "slot", "native_terminal", "review_once", "verify_plan", "read_formal", "post_once"}
source = template("moderator_follow_candidate/follow.py")
for old, new in (
    ('"technical_handoff"', '"cross26_handoff"'),
    ('saved["technical"]["technical_closed_at"]', 'saved["cross"]["cross_closed_at"]'),
    ('saved["technical"]', 'saved["cross"]'),
    ('timestamp(saved["cross"]["cross_closed_at"])',
     'max(timestamp(saved["cross"]["cross_closed_at"]), timestamp(saved["fiscal_closed_at"]))'),
    ('WAVE32', 'WAVE33'),
):
    need(old in source, "WAVE33_FOLLOW_TEMPLATE_POINT_DRIFT")
    source = source.replace(old, new)
functions = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in wanted]
need(len(functions) == len(wanted), "WAVE33_REQUIRED_FOLLOW_FUNCTIONS_DRIFT")
exec(compile(ast.Module(body=functions, type_ignores=[]), str(Path(__file__)), "exec"), globals())


def wait_custody(seconds, poll):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return verify_custody()
        except Pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(remaining, poll))


def ready_stage(state, dependent, *, already):
    fiscal, cross = dependent
    cross = cross | {"cross_closed_at": cross["closed_at"]}
    path = state / "STAGED.json"
    beginning = max(fiscal["at"], fiscal["original"]["closed_at"], key=timestamp)
    if path.is_file():
        past = read(path)
        data = past["result"]
        need(past["fiscal_formal"] == fiscal["official"] and past["fiscal_final"] == fiscal["final"]
             and past["cross"] == cross and past["fiscal_closed_at"] == beginning
             and exact(data["custody"], CANDIDATE / "PREDECESSORS.json") == {"fiscal": fiscal, "cross": cross},
             "PRESERVE_DIFFERENT_WAVE33_STAGE")
        return past
    need(not already, "EXISTING_DISPATCH_WITHOUT_SEALED_STAGE_PRESERVE")
    value = completed(command(STAGER, "stage"), 180)
    need(value["status"] == "READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE" and value["stage_only"] is True
         and value["pair"] == PAIR and value["fiscal"] == fiscal["official"]
         and exact(value["custody"], CANDIDATE / "PREDECESSORS.json") == {"fiscal": fiscal, "cross": cross},
         "EXACT_WAVE33_STAGE_ONLY_RESULT")
    saved = dict(result=value, cross=cross, fiscal_formal=fiscal["official"], fiscal_final=fiscal["final"],
                 fiscal_closed_at=beginning)
    publish(path, saved)
    return saved


def final_proof(job, state, report):
    plan_ref = pin(state / "FORMAL_PLAN.json")
    plan = read_pin(plan_ref)
    grant = pin(GRANT)
    need(read_pin(grant) == plan, "WAVE33_EXACT_ORIGINAL_GRANT_REQUIRED")
    observed = read(state / "REVIEW_READY.json")
    form = read_pin(report["formal_post"])
    post_ref, launch_ref, intent_ref = [pin(state / n) for n in ("POST_WAIT.json", "POST_LAUNCH.json", "POST_INTENT.json")]
    post, launch, intent = map(read_pin, (post_ref, launch_ref, intent_ref))
    argv = command(ADOPT, "post-for-coordinator", "--job", job.name, "--grant", grant["path"], "--grant-sha256", grant["sha256"])
    stdout, stderr = pin(state / "post.stdout"), pin(state / "post.stderr")
    response = json_output(checked(stdout).read_text())
    need(post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["native_exit"]) and post["pid"] == launch["pid"]
         and post["launch"] == launch_ref and post["stdout"] == stdout and post["stderr"] == stderr
         and launch["intent"] == intent_ref and intent["argv"] == argv and intent["grant"] == grant
         and response["formal_post"] == report["formal_post"] and response["status"] == PASS
         and zero(response["repeat_added"]) and timestamp(intent["at"]) <= timestamp(launch["at"]) <= timestamp(post["at"]),
         "WAVE33_EXACT_FORMAL_CHILD_WAIT_REQUIRED")
    fields = {
        **report, "scope": PAIR, "post_wait": post_ref, "post_launch": launch_ref, "post_intent": intent_ref,
        "formal_plan": plan_ref, "formal_grant": grant, "formal_events": form["events"], "counts": form["counts"],
        "native_wait": observed["parent_wait"], "native_result": observed["pair"],
        "same_inode_release": observed["release"], "fiscal_final": read(state / "STAGED.json")["fiscal_final"],
    }
    path = state / "FINAL_READBACK.json"
    if path.is_file():
        past = read(path)
        need(all(past[k] == v for k, v in fields.items()) and timestamp(post["at"]) <= timestamp(past["at"]),
             "WAVE33_SEALED_FINAL_READBACK_DRIFT")
        return past
    read_formal(job, observed, plan, exact_totals=True)
    books = {name: pin(Path(prior["path"])) for name, prior in plan["books"].items()}
    final = fields | {"formal_books": books, "at": now().isoformat()}
    publish(path, final)
    return final


def follow(job, state, wait_seconds, poll):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    state.mkdir(exist_ok=True)
    with (state / "follower.lock").open("ab") as private:
        try:
            fcntl.flock(private.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise Pending("WAVE33_PRIVATE_FOLLOWER_ALREADY_RUNNING") from error
        if FORMAL_PAIR.is_file():
            need((state / "POST_WAIT.json").is_file(), "WAVE33_FORMAL_RECEIPT_WITHOUT_ORIGINAL_POST_WAIT_PRESERVE")
            return final_proof(job, state, post_once(job, state, read(state / "REVIEW_READY.json")))
        print(f"WAITING_FOR_WAVE24_ACTUAL_FORMAL124_AND_CROSS16 pid={os.getpid()}", flush=True)
        dependent = wait_custody(wait_seconds, poll)
        already = job.exists() or (state / "DISPATCH_INTENT.json").is_file()
        saved = ready_stage(state, dependent, already=already)
        parent = None if already else start_dispatch(job, state, saved)
        if not (job / "WAIT.json").is_file():
            slot(job, state, saved)
        wait, result, lease = native_terminal(job, state, saved, parent)
        need({"path": lease["lock"], "device": lease["device"], "inode": lease["inode"]} == dependent[0]["same_inode"],
             "WAVE33_PAIR_AND_FISCAL124_INODE_DRIFT")
        released = release_once(job, wait, result, lease, lock=REAL_LOCK)
        reviewed = review_once(job, state, wait, result, released)
        return final_proof(job, state, post_once(job, state, reviewed))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("status", "follow"))
    cli.add_argument("--job", default=DEFAULT_JOB)
    cli.add_argument("--wait-seconds", type=int, default=14400)
    cli.add_argument("--poll-seconds", type=int, default=5)
    args = cli.parse_args()
    try:
        need(args.job == DEFAULT_JOB and 0 <= args.wait_seconds <= 14400 and 1 <= args.poll_seconds <= 30,
             "EXACT_WAVE33_OWNER_AND_WAIT_BOUND")
        job, state = RUNS / args.job, HERE / args.job
        need(job.resolve() == job and state.resolve() == state, "WAVE33_NATIVE_JOB_PATH_ALIAS")
        if args.mode == "status":
            fiscal, cross = wait_custody(0, args.poll_seconds)
            value = {"status": "WAVE24_CROSS16_PREDECESSORS_VERIFIED", "fiscal_final": fiscal["final"], "cross16": cross}
        else:
            value = follow(job, state, args.wait_seconds, args.poll_seconds)
        print(json.dumps(value, ensure_ascii=False))
        return 0
    except (Pending, subprocess.TimeoutExpired) as error:
        print(json.dumps({"status": "PENDING_OR_EXISTING_ATTEMPT_PRESERVED", "reason": str(error)}, ensure_ascii=False))
        return 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        print(json.dumps({"status": "REFUSED_PRESERVE_EXISTING_ATTEMPT", "reason": str(error)}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
