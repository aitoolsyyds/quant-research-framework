"""Resume two unchanged C100 windows after the real Wave33 pair is posted."""

import argparse
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from verify_resumed_bucket import CONTROL, HERE, PRODUCER, RECOVERY_GATE, digest, read, require


LANES = HERE.parents[1]
LOCK = LANES / "v12-heavy.lock"
PAIR = LANES / "monthly/wave33_candidate"
JOB = "moderator-after-fiscal124"
FOLLOW = PAIR / "moderator_follow_candidate" / JOB
NATIVE = PAIR / "controller_runs" / JOB
BOOKS = {"阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json"}
AXES = {"MONTH61_formal_axis_current": [661, 19041943], "OTHER39_daily6_formal_axis_current": [903, 53891400]}
SCOPES = {"other39-daily6.00.2024", "month61.43.2017"}
OWNER = "REF_REDACTED"
BOARD = HERE / "original_resume_dispatch"
WAITING = "WAITING_FOR_WAVE33_FORMAL_READBACK"


def stamp():
    return datetime.now(timezone.utc).isoformat()


def pin(path):
    return {"path": str(path), **digest(path)}


def bind(record, path):
    require(path.resolve() == path and pin(path) == record, "PREDECESSOR_FINGERPRINT_OR_PATH_CHANGED")
    return read(path)


def write(path, data):
    with path.open("x", encoding="utf-8") as output:
        json.dump(data, output, ensure_ascii=False, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())


def actual_wait(value):
    require(value["source"] == "ACTUAL_PARENT_WAIT" and type(value["native_exit"]) is int and
            value["native_exit"] == 0 and type(value["pid"]) is int and value["pid"] > 1,
            "REQUIRE_SUCCESSFUL_ORIGINAL_CHILD_WAIT")


def predecessor():
    path = FOLLOW / "FINAL_READBACK.json"
    if not path.is_file():
        return None
    final = read(path)
    require(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["job"] == JOB and
            set(final["scope"]) == SCOPES and final["counts"] == AXES and
            type(final["repeat_added"]) is int and final["repeat_added"] == 0, "WAVE33_SCOPE_OR_COUNTS_CHANGED")
    posted = bind(final["post_wait"], FOLLOW / "POST_WAIT.json")
    parent = bind(final["native_wait"], NATIVE / "WAIT.json")
    actual_wait(posted)
    actual_wait(parent)
    launch = bind(final["post_launch"], FOLLOW / "POST_LAUNCH.json")
    result = bind(final["native_result"], NATIVE / "RESULT.json")
    release = bind(final["same_inode_release"], NATIVE / "SAME_INODE_RELEASE.json")
    formal = bind(final["formal_post"], PAIR / "accepted_native_pair/FORMAL_POST.json")
    require(posted["pid"] == launch["pid"] and posted["launch"] == final["post_launch"] and
            posted["at"] <= final["at"] and result["production"] is True and
            release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and
            release["path"] == str(LOCK) and release["acquired"] is True and release["closed"] is True and
            release["pair_result"] == final["native_result"] and release["parent_actual_wait"] == final["native_wait"] and
            formal["formal_write"] is True and formal["events"] == final["formal_events"] and
            formal["counts"] == AXES and formal["same_inode_release"] == final["same_inode_release"] and
            formal["parent_actual_wait"] == final["native_wait"] and len(final["formal_events"]) == 2,
            "EXACT_WAVE33_NATIVE_RELEASE_AND_FORMAL_POST_REQUIRED")
    require(set(final["formal_books"]) == BOOKS and all(pin(CONTROL / key) == final["formal_books"][key] for key in BOOKS),
            "SHARED_BOOKS_MOVED_AFTER_WAVE33_REQUIRE_COORDINATOR_REVIEW")
    return {"final": pin(path), "device": release["device"], "inode": release["inode"]}


def prepare():
    gate = read(RECOVERY_GATE)
    require(gate["status"] == "TWO_ORIGINAL_READ_ONLY_RESUME_GATES_PASS" and
            gate["actual_resume_started"] is False and gate["prepared_upstream_body_opens"] == 0,
            "REQUIRE_VALID_OLD_WINDOWS")
    for path, recorded in ((PRODUCER / "entry.py", gate["original_entry"]), (Path(gate["authority"]["path"]), gate["authority"])):
        require(pin(path) == recorded, "ORIGINAL_RELEASE_OR_CODE_CHANGED")
    rows = gate["rows"]
    require([(r["bucket"], r["expected_keys"], r["original_plan_lane"]) for r in rows] == [(5, 3745, 1), (6, 3638, 0)],
            "REQUIRE_TWO_DISTINCT_ORIGINAL_LANES")
    for row in rows:
        home = PRODUCER / "buckets" / f'bucket_{row["bucket"]:02d}'
        require(not (home / "bucket_commit.json").exists() and not (home / "checkpoint_recovery").exists() and
                digest(home / "run1/window.parquet") == row["valid_window"], "OLD_OWNER_MOVED_PRESERVE_EXISTING")
        for record in row["manifest_and_oracle"]:
            path = Path(record["path"])
            require(path.parent == home / "run1" and pin(path) == record, "OLD_WINDOW_METADATA_CHANGED")
    return rows


def launch(predecessor_proof):
    require(os.environ.get("CODEX_THREAD_ID") == OWNER and __debug__, "USE_ORIGINAL_COORDINATOR_CHAT")
    rows = prepare()
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(lease.fileno())
        require((st.st_dev, st.st_ino) == (predecessor_proof["device"], predecessor_proof["inode"]) and
                (st.st_dev, st.st_ino) == (LOCK.stat().st_dev, LOCK.stat().st_ino) and
                predecessor() == predecessor_proof, "WRONG_OR_MOVED_PRODUCTION_LEASE")
        BOARD.mkdir()
        write(BOARD / "LEASE.json", {"at": stamp(), "predecessor": predecessor_proof, "parent_pid": os.getpid()})
        owned = {}
        try:
            for row in rows:
                slot = BOARD / f'bucket_{row["bucket"]:02d}'
                slot.mkdir()
                argv = [sys.executable, "-B", "-u", str(PRODUCER / "entry.py"), *row["resume_argv"]]
                with (slot / "native.log").open("xb") as log:
                    child = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, pass_fds=(lease.fileno(),))
                owned[child] = slot
                write(slot / "LAUNCH.json", {"at": stamp(), "argv": argv, "pid": child.pid})
        finally:
            exits = {}
            while owned:
                for child, slot in list(owned.items()):
                    code = child.poll()
                    if code is None:
                        continue
                    exits[slot.name] = code
                    write(slot / "WAIT.json", {"source": "OWN_SUBPROCESS_WAIT", "at": stamp(), "pid": child.pid,
                                               "native_exit": code, "launch": pin(slot / "LAUNCH.json")})
                    del owned[child]
                if owned:
                    time.sleep(2)
    return exits


def readback(exits):
    accepted = {}
    for scope, code in exits.items():
        if code != 0:
            continue
        slot = BOARD / scope
        bucket = int(scope.removeprefix("bucket_"))
        check = subprocess.run([sys.executable, "-B", str(HERE / "verify_resumed_bucket.py"), str(bucket)],
                               capture_output=True, text=True, timeout=45)
        output = {"at": stamp(), "actual_exit": check.returncode, "native_wait": pin(slot / "WAIT.json")}
        if check.returncode == 0:
            output["result"] = json.loads(check.stdout)
        else:
            output["error"] = check.stderr
        write(slot / "INDEPENDENT_REVIEW.json", output)
        accepted[scope] = check.returncode
    return accepted


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "launch-after-wave33"))
    args = parser.parse_args()
    prepare()
    if args.mode == "preflight":
        proof = predecessor()
        print(json.dumps({"status": "READY" if proof else WAITING, "original_windows_verified": 2}))
        return 0 if proof else 75
    require(os.environ.get("CODEX_THREAD_ID") == OWNER, "USE_ORIGINAL_COORDINATOR_CHAT")
    with (HERE / "resume_coordinator_waiter.lock").open("ab") as watcher:
        fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not BOARD.exists(), "EXISTING_ATTEMPT_RETAINED")
        deadline = time.monotonic() + 14400
        proof = predecessor()
        print(json.dumps({"status": "READY" if proof else WAITING, "pid": os.getpid()}), flush=True)
        while proof is None:
            require(time.monotonic() < deadline, "WAIT_EXPIRED_NO_START")
            time.sleep(20)
            proof = predecessor()
        exits = launch(proof)
        verified = readback(exits)
    print(json.dumps({"native": exits, "independent": verified}))
    return 0 if len(verified) == 2 and set(verified.values()) == {0} else 2


if __name__ == "__main__":
    raise SystemExit(main())
