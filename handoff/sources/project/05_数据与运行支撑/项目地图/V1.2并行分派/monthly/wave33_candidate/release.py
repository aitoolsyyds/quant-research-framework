"""Read both genuine native exits and recover the original release receipt contract."""

import argparse
import ast
from datetime import datetime, timezone
import fcntl
import json
import os
import re
import time

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from borrow import checked as source
from contract import DAY, HERE, ISSUER, MONTH, PAIR, PY, REAL_LOCK, need, pin, read
from fiscal_gate import Pending, cross_gate, exact, timestamp, zero
from prepare_pair import publish
from review import original_functions


def now():
    return datetime.now(timezone.utc)


tree = ast.parse(source("moderator_follow_candidate/follow.py"))
original = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "release_once")
exec(compile(ast.Module(body=[original], type_ignores=[]), str(HERE / "release.py"), "exec"))


def release(job_name):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", job_name), "INVALID_WAVE33_JOB")
    job = HERE / "controller_runs" / job_name
    need(job.resolve() == job, "INVALID_WAVE33_OWNER")
    if not (job / "WAIT.json").is_file():
        raise Pending("WAITING_FOR_WAVE33_ACTUAL_PAIR_PARENT")
    wait = read(job / "WAIT.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
         "ACTUAL_WAVE33_PARENT_FAILED_PRESERVE")
    result, wait_ref, result_ref, custody = original_functions()["native_waits"](job, {"daily": DAY, "month": MONTH})
    launch = exact(wait["launch"], job / "LAUNCH.json")
    claim = read(HERE / "PAIR_ISSUED.json")
    slot = exact(claim["slot"], job / "JOINT_SLOT.json")
    need(wait_ref == pin(job / "WAIT.json") and result["production"] is True
         and claim["pair"] == PAIR and slot["pair"] == PAIR and slot["request"] == claim["request"]
         and wait["pid"] == launch["pid"] == slot["controller_pid"]
         and launch["argv"][:7] == [str(PY), "-I", "-B", "-u", str(HERE / "controller.py"), "parent", "--job"]
         and launch["argv"][7:8] == [job_name] and claim["actual_acquisition"] == result["acquisition"]
         and slot["cross26_handoff"] == claim["fiscal"]["cross26_handoff"]
         == cross_gate(slot["shared_lock"], slot["fiscal_formal"], historical=(job / "SAME_INODE_RELEASE.json").is_file()), "WAVE33_ACTUAL_PARENT_OR_CLAIM_DRIFT")
    need((job / "SAME_INODE_RELEASE.json").is_file() or os.environ.get("CODEX_THREAD_ID") == ISSUER,
         "MAIN_CONTROLLER_CHAT_ONLY_FOR_SHARED_RELEASE")
    return release_once(job, wait_ref, result_ref, custody)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(release(args.job), ensure_ascii=False))
        return 0
    except Pending as error:
        print(str(error), file=sys.stderr)
        return 75
    except (OSError, RuntimeError, TypeError, ValueError, KeyError) as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
