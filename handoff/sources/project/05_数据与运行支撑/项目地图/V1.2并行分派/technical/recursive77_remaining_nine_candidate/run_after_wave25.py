"""Accept the actual prerequisites and supervise the original nine-bucket stages."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

from inventory import HERE, LOCK, PROJECT, need, raw_pin, read
import priority


TAIL = priority.CROSS_TAIL / "moderator_follow/FINAL_READBACK.json"
CROSS = priority.CROSS_WHOLE / "FINAL_READBACK.json"
FISCAL = priority.FISCAL / "adoption_candidate/FINAL_READBACK.json"
ADOPT = HERE / "adoption_candidate/adopt.py"
FINAL = ADOPT.parent / "FINAL_READBACK.json"
FOLLOW = HERE / "follow_batches.py"
FOLLOW_FINAL = HERE / "moderator_follow_batches/FOLLOW_BATCHES_TERMINAL.json"
FOLLOW_RELEASE = HERE / "FOLLOW_BATCHES_RELEASE.json"
FOLLOW_RELEASE_SHA = "e9e66291bca07ee7cc158092506dd798d6f576a01c1a361d8a48216bb5d5e83e"
ADOPTION_SOURCES = {
    ADOPT: "c721366285fe8ade46597385df33e500394115f10bea9567339ce4b6b2bfffc4",
    ADOPT.parent / "native_proof.py": "e57085fb818df799f3400cc5480aa2ad904feb07827fe99e51001b13453dc7e7",
}


def verify_sources():
    _, raw = raw_pin(FOLLOW_RELEASE, FOLLOW_RELEASE_SHA)
    files = json.loads(raw)
    paths = [ref for ref in files["sources"] if ref["path"] == str(FOLLOW)]
    need(len(paths) == 1, "PRICE77_ORIGINAL_FOLLOWER_RELEASE_REQUIRED")
    for ref in paths + files["existing_sources_read_only"]:
        need(raw_pin(Path(ref["path"]), ref["sha256"])[0] == ref, "PRICE77_SEALED_ORIGINAL_SOURCE_DRIFT")
    for path, sha in ADOPTION_SOURCES.items():
        raw_pin(path, sha)


def declare():
    st = LOCK.lstat()
    identity = {"path": str(LOCK), "device": st.st_dev, "inode": st.st_ino}
    price = priority.price55(identity)
    tech = priority.technical(price, identity)
    tail = priority.cross_tail(tech, identity)
    cross_ref, cross = priority.required(CROSS, "WAIT_FOR_ACTUAL_CROSS26_WHOLE_FORMAL")
    fiscal_ref, fiscal = priority.required(FISCAL, "WAIT_FOR_ACTUAL_WAVE25_FORMAL_126")
    need(tail["final"] == read(TAIL)[0]
         and cross["status"] == "PASS_2016_00_CROSS26_FORMAL_READBACK"
         and cross["scope"] == "cross26.00.2016"
         and fiscal["status"] == "WAVE25_FISCAL126_READBACK"
         and fiscal["scope"] == "fiscal162.202004.202005",
         "PRICE77_REQUIRED_ACTUAL_FORMAL_SCOPES")
    priority.formal_wait(cross["formal_wait"], priority.CROSS_WHOLE, "native_exit")
    priority.formal_wait(fiscal["post_wait"], priority.FISCAL, "exit")
    for final, folder in ((cross, priority.CROSS_WHOLE), (fiscal, priority.FISCAL)):
        release = priority.final_ref(final["same_inode_release"], folder)
        need(priority.released(release, identity), "PRICE77_REQUIRED_FORMAL_PREDECESSOR_RELEASE")
    body = {
        "schema": "PRICE77_PRIORITY_ORIGINAL_FORMAL_RECEIPTS_V1", "cross26_tail": tail["final"],
        "cross26_whole": {"final": cross_ref, "post_wait": cross["formal_wait"]},
        "fiscal126": {"final": fiscal_ref, "post_wait": fiscal["post_wait"],
                      "same_inode_release": fiscal["same_inode_release"]},
    }
    target = priority.DECLARED
    if not target.exists():
        with NamedTemporaryFile("w", dir=HERE, encoding="utf-8") as temp:
            json.dump(body, temp, ensure_ascii=False, indent=2)
            temp.write("\n")
            temp.flush()
            os.fsync(temp.fileno())
            try:
                os.link(temp.name, target)
            except FileExistsError:
                pass
    need(read(target)[1] == body, "PRICE77_EXISTING_DECLARATION_DIFFERS")
    return priority.overall(identity)


def run(entry, *args):
    command = [sys.executable, "-B", str(entry), *args]
    result = subprocess.run(command, cwd=PROJECT, capture_output=True, text=True, check=False)
    need(result.returncode == 0,
         f"PRICE77_ORIGINAL_STEP_NOT_SUCCESSFUL:{entry.name}:{result.returncode}:{result.stdout[-1600:]}:{result.stderr[-1600:]}")
    return json.loads(result.stdout)


def terminal():
    ref, body = read(FINAL)
    need(body["status"] == "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
         and (body["accepted_buckets"], body["accepted_keys"], body["added_keys"]) == (64, 277130, 33170)
         and body["numeric_samples"] + body["nonfinite_samples"] == 620, "PRICE77_UNEXPECTED_FORMAL_RESULT")
    return {"status": body["status"], "original_formal_readback": ref}


def follow(wait_seconds):
    need(os.environ.get("CODEX_THREAD_ID") == priority.OWNER and __debug__, "ORIGINAL_COORDINATOR_REQUIRED")
    verify_sources()
    deadline = time.monotonic() + wait_seconds
    with (HERE / "coordinator_nine.lock").open("a+b") as guard:
        fcntl.flock(guard.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if FINAL.is_file():
            run(ADOPT, "final-readback")
            return terminal(), 0
        while True:
            try:
                declare()
                break
            except priority.Pending as error:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"status": "PENDING", "reason": str(error)}, 75
                time.sleep(min(10, remaining))
        if not FOLLOW_FINAL.is_file():
            verify_sources()
            run(FOLLOW, "follow", "--wait-seconds", str(max(600, int(deadline - time.monotonic()))))
        handoff = read(FOLLOW_FINAL)[1]
        need(handoff["status"] == "ALL_FIVE_ORIGINAL_PRICE77_BATCHES_A_B_AND_RELEASES_VERIFIED"
             and (handoff["keys"], handoff["fixed_numeric_or_state_checks"]) == (33170, 620),
             "PRICE77_NINE_ORIGINAL_FOLLOWER_INCOMPLETE")
        verify_sources()
        plan = run(ADOPT, "plan")
        run(ADOPT, "post-once", plan["sha256"])
        run(ADOPT, "final-readback")
        return terminal(), 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    need(args.wait_seconds >= 0, "NONNEGATIVE_WAIT_REQUIRED")
    outcome, code = follow(args.wait_seconds)
    print(json.dumps(outcome, ensure_ascii=False))
    raise SystemExit(code)
