"""Replay the original physical daily and monthly acceptance after actual waits."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path
import re

from handoff import (DAY, DAY_OWNER, HERE, LANES, MONTH, MONTH_OWNER, PREVIOUS, Pending, checked, exact, load,
                     lock_identity, need, no_shared_access, pin, read, timestamp)
from pair_parent import seal

SOURCE = PREVIOUS / "accept_pair.py"
SOURCE_SHA = "6e5cd5e22da539cee98a6fbb851bfedc89047d71dd9849d0feaf5d54e64eb2f2"


def original_functions():
    data = SOURCE.read_bytes()
    need(sha256(data).hexdigest() == SOURCE_SHA, "WAVE30_INDEPENDENT_ACCEPTANCE_SOURCE_DRIFT")
    names = {"native_waits", "evidence", "verify_daily", "verify_month"}
    selected = [n for n in ast.parse(data).body if isinstance(n, ast.FunctionDef) and n.name in names]
    need({n.name for n in selected} == names, "WAVE30_REQUIRED_CHECKS_MISSING")
    from collections import Counter
    from datetime import datetime
    from fractions import Fraction
    import gzip
    import math
    journal = load("_wave31_original_pair_journal", PREVIOUS / "pair_journal.py")
    original = journal.original
    context = {"Counter": Counter, "datetime": datetime, "Fraction": Fraction, "gzip": gzip, "math": math,
               "Path": Path, "sha256": sha256, "json": json, "re": re, "original": original,
               "HERE": PREVIOUS, "LOCK": LANES / "v12-heavy.lock", "pin": original.pin,
               "read": original.read, "checked": original.checked, "save": original.save}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(SOURCE), "exec"), context)
    return context


def replay(job):
    need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", job.name) is not None and
         job.parent == HERE / "controller_runs" and job.resolve() == job, "WRONG_NATIVE_PARENT_REVIEW_OWNER")
    receipt = job / "SAME_INODE_RELEASE.json"
    if not receipt.is_file() or not (job / "WAIT.json").is_file():
        raise Pending("WAITING_FOR_REAL_PAIR_PARENT_AND_SAME_INODE_RELEASE")
    original = original_functions()
    pair, wait_ref, result_ref, lease = original["native_waits"](job, {"daily": DAY, "month": MONTH})
    release_ref = pin(receipt)
    release = exact(release_ref, receipt)
    shared = {"path": lease["lock"], "device": lease["device"], "inode": lease["inode"]}
    need(lock_identity(release) == shared and release["pair_result"] == result_ref and
         release["parent_actual_wait"] == wait_ref and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and
         release["acquired"] is release["closed"] is True and
         timestamp(read(checked(wait_ref))["at"]) <= timestamp(release["acquired_at"]) <= timestamp(release["closed_at"]),
         "SAME_INODE_ACTUAL_PAIR_PARENT_RELEASE_REQUIRED")
    out = HERE / "accepted_native_pair" / job.name
    out.parent.mkdir(exist_ok=True)
    out.mkdir(exist_ok=True)
    need(out.resolve() == out and not any(out.iterdir()), "KEEP_EXISTING_PHYSICAL_REVIEW_ARTIFACTS")
    day = original["verify_daily"](pair["business"]["daily"], DAY, DAY_OWNER, 67032, 72, release_ref, job, out)
    month = original["verify_month"](pair["business"]["month"], MONTH, MONTH_OWNER, 23973, 1464, release_ref, out)
    candidates = {
        "daily": seal(out / "DAILY_CANDIDATE.json", day),
        "monthly": seal(out / "MONTH_CANDIDATE.json", month),
    }
    return {"status": "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED", "pair": result_ref,
            "parent_wait": wait_ref, "release": release_ref, "candidates": candidates, "formal_write": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    args = parser.parse_args()
    no_shared_access()
    try:
        print(json.dumps(replay(HERE / "controller_runs" / args.job), ensure_ascii=False))
    except Pending as error:
        print(json.dumps({"status": "PENDING_NO_REVIEW", "reason": str(error)}))
        raise SystemExit(75)
