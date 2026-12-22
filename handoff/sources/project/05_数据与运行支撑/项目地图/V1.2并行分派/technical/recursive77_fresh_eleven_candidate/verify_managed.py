"""Bounded private checks for the two fresh paths without executing production mode."""
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import audit
import custody
import managed


def mark(call, reason):
    try:
        call()
    except (ValueError, PermissionError) as issue:
        custody.need(reason in str(issue), f"PRIVATE_WRONG_REFUSAL:{issue}")
    else:
        raise ValueError("PRIVATE_UNSAFE_PASS:" + reason)


def write(path, obj):
    path.write_text(json.dumps(obj), encoding="utf-8")
    return custody.pin(path)


def predecessor_trials(tmp):
    old = tmp / "private-old"
    old.mkdir()
    fixture_lock = tmp / "only-private.lock"
    fixture_lock.write_text("")
    final_ref = write(tmp / "fixture-wave33.json", {"at": "2026-12-08T15:00:00+00:00"})
    lock = custody.stat_shape(fixture_lock)
    wave = {"final": final_ref, "device": lock["device"], "inode": lock["inode"]}
    lease = write(old / "LEASE.json", {"at": "2026-12-08T15:01:00+00:00", "predecessor": wave, "parent_pid": 777})
    rows, accepted = [], []
    for k, expected in custody.TARGETS.items():
        n = 35 if k == 5 else 34
        args = ["--resume-bucket", str(k), "--release", "fixture-only"]
        rows.append({"bucket": k, "expected_keys": expected, "target_natives": n, "resume_argv": args})
        target = old / f"bucket_{k:02d}"
        target.mkdir()
        launch = write(target / "LAUNCH.json", {"pid": 1000 + k, "at": "2026-12-08T15:01:01+00:00",
                       "argv": [sys.executable, "-B", "-u", "fixture.py", *args]})
        wait = write(target / "WAIT.json", {"source": "OWN_SUBPROCESS_WAIT", "native_exit": 0,
                     "pid": 1000 + k, "at": "2026-12-08T15:02:00+00:00", "launch": launch})
        review = write(target / "INDEPENDENT_REVIEW.json", {"at": "2026-12-08T15:03:00+00:00",
                       "actual_exit": 0, "native_wait": wait, "result": {"status": custody.STATE, "bucket": k,
                       "keys": expected, "natives": n, "sources": 77, "independent_numeric_cases": 2 * n,
                       "independent_nonfinite_cases": 0, "effects": False, "fullhistory": False,
                       "all77_independent_arithmetic": False}})
        accepted.append({"bucket": k, "wait": wait, "review": review})
    release_path = old / "SAME_INODE_RELEASE.json"
    release = lock | {"original_lease": lease, "accepted_buckets": accepted,
                      "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "closed": True, "acquired": True,
                      "acquired_at": "2026-12-08T15:04:00+00:00", "closed_at": "2026-12-08T15:04:01+00:00"}
    with patch.object(custody, "LOCK", fixture_lock):
        check = lambda: custody.verified_pair(old, wave, rows, lock, Path("fixture.py"), sys.executable)
        mark(check, "WAIT_OLD_PRICE77_ACTUAL_SAME_INODE_RELEASE")
        write(release_path, release | {"inode": lock["inode"] + 1})
        mark(check, "PRICE77_OLD_RELEASE_NOT_OWNED")
        write(release_path, release | {"accepted_buckets": accepted[:1]})
        mark(check, "PRICE77_OLD_RELEASE_NOT_OWNED")
        write(release_path, release | {"acquired_at": "2026-12-08T15:02:00+00:00"})
        mark(check, "PRICE77_FRESH_PREDECESSOR_TIME_ORDER")
        needed = write(release_path, release)
        sample = check()
        custody.need(sample["same_inode_release"] == needed and sample["actual_reviews"] == accepted,
                     "PRIVATE_VALID_EXACT_OLD_PAIR_REQUIRED")
        raw = custody.audit.doc(old / "bucket_06/WAIT.json")[1]
        write(old / "bucket_06/WAIT.json", raw | {"native_exit": 7})
        mark(check, "PRICE77_OLD_BUCKET_06_FAILED_PRESERVE")
    return sample


def window_trials(precedent):
    # The path references in this test are private and never reach STAGING/ORDER.
    planned = {"input": {"predecessor_old_pair": precedent}, "entry": {"fixture": True}}
    sref = {"private_fixture": True}
    at = custody.iso(precedent["closed_at"])
    order = managed.unsigned(planned, sref) | {"issuer_chat": managed.OWNER, "status": "RELEASED_FOR_THIS_SCOPE",
        "start_at": at.isoformat(), "end_at": (at + timedelta(minutes=10)).isoformat()}
    managed.check_order(order, planned, sref, (at + timedelta(seconds=1)).isoformat())
    mark(lambda: managed.check_order(order, planned, sref, order["end_at"]), "PRICE77_FRESH_ORDER_NOT_LIVE")
    past = order | {"start_at": (at - timedelta(seconds=1)).isoformat(), "end_at": (at + timedelta(minutes=2)).isoformat()}
    mark(lambda: managed.check_order(past, planned, sref, at.isoformat()), "PRICE77_FRESH_ORDER_NOT_LIVE")
    mark(lambda: managed.check_order(order | {"buckets": [28, 5]}, planned, sref, at.isoformat()),
         "PRICE77_FRESH_ORDER_SCOPE_OR_OWNER_DRIFT")
    expanded = order | {"end_at": (at + timedelta(minutes=11)).isoformat()}
    mark(lambda: managed.check_order(expanded, planned, sref, at.isoformat()), "PRICE77_FRESH_ORDER_NOT_LIVE")
    mark(lambda: managed.check_order(order | {"issuer_chat": "foreign"}, planned, sref, at.isoformat()),
         "PRICE77_FRESH_ORDER_SCOPE_OR_OWNER_DRIFT")


def prior_output_trials(tmp):
    old = tmp / "mock-c100"
    out = tmp / "new-attempt"
    old.mkdir()
    with patch.object(audit, "C100", old), patch.object(managed, "ATTEMPT", out):
        managed.attempt_absent()
        (old / "buckets/bucket_28").mkdir(parents=True)
        mark(managed.attempt_absent, "PRICE77_PRIOR_BUCKET_OUTPUT_NOW_EXISTS")
        out.mkdir()
        mark(managed.attempt_absent, "PRICE77_EXISTING_FRESH_ATTEMPT_PRESERVE")



def original_narrow_plan(tmp):
    candidate = audit.doc(custody.CANDIDATE, custody.CANDIDATE_SHA)[1]
    historical = audit.doc(Path(candidate["artifacts"]["ELEVEN_BUCKETS.json"]["path"]),
                           candidate["artifacts"]["ELEVEN_BUCKETS.json"])[1]
    restricted = [row for row in historical["buckets"] if row["bucket"] in custody.FRESH]
    source_ref = historical["references"]["c96_scope_and_readplan"]
    source = audit.doc(Path(source_ref["path"]), source_ref)[1]
    plan_ref = historical["references"]["c98_batch_plan"]
    plan = audit.doc(Path(plan_ref["path"]), plan_ref)[1]
    for lane, k in enumerate(custody.FRESH):
        worker = managed.load_worker(historical["references"]["c100_entry"])
        worker.up = SimpleNamespace(setup=lambda: SimpleNamespace(a={"scope_plan": plan["scope"]},
                                                         s=source, idsources=plan["source_ids"]))
        managed.narrow_worker(worker, k, tmp / "unused-private-output", "fixture", restricted)
        actual, _, _, _, meta = worker.set_up()
        custody.need(actual["lanes"][lane] == [k] and actual["lanes"][1 - lane] == []
                     and meta[k]["keys"] == next(item for item in restricted if item["bucket"] == k)["keys"],
                     "PRIVATE_ACTUAL_C100_BOUND_ONE_FROZEN_HEAD_REQUIRED")

def actual_processes(tmp):
    root = tmp / "private-actual"
    root.mkdir()
    shared = root / "test-only.lock"
    shared.write_text("")
    stub = root / "test-only.py"
    stub.write_text("import fcntl,json,os,sys,time\n"
                    "k, fd=map(int,sys.argv[1:]); fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)\n"
                    "st=os.fstat(fd); time.sleep(.15)\n"
                    "print(json.dumps([k,st.st_dev,st.st_ino,os.getppid()]))\n"
                    "sys.exit(0 if k==28 else 7)\n")
    with shared.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        results = managed.child_waits(root, lambda k: [sys.executable, "-B", str(stub), str(k), str(held.fileno())],
                                      write, lease_fd=held.fileno())
        st = os.fstat(held.fileno())
    need = custody.need
    need([results[k]["native_exit"] for k in custody.FRESH] == [0, 7], "PRIVATE_ACTUAL_CHILD_EXITS_DRIFT")
    for k in custody.FRESH:
        actual = results[k]
        box = root / f"bucket_{k:02}"
        log = json.loads((box / "native.log").read_text())
        need(log == [k, st.st_dev, st.st_ino, os.getpid()] and custody.pin(box / "native.log") == actual["stdout"]
             and audit.doc(box / "WAIT.json")[1] == actual, "PRIVATE_INHERITED_LOCK_OR_ACTUAL_WAIT_DRIFT")
    return [{"bucket": k, "pid": results[k]["pid"], "exit": results[k]["native_exit"]} for k in custody.FRESH]


def readers(tmp):
    path = tmp / "fixture_only.parquet"
    path.write_bytes(b"do not read even this fixture")
    st = path.stat()
    tracked = {"device": st.st_dev, "inode": st.st_ino, "bytes": st.st_size, "mtime_ns": st.st_mtime_ns}
    dummy = {"d74": {"prepared_parts": [{"frozen_body_reference": {"path": str(path)}, "observed_stat": tracked}]}}
    hits = set()
    gate = managed.authorized_reader(dummy, tmp / "out", tmp / "calendar.csv.gz", hits)
    gate("open", (str(path), "rb", os.O_RDONLY))
    mark(lambda: gate("open", (str(path), "rb", os.O_RDONLY)), "PRICE77_FIRST_PASS_PREPARED_REPEAT")
    foreign = audit.FACTOR / "研究数据/Sharadar全历史_2026-12-01/clean/stocks.parquet"
    mark(lambda: gate("open", (str(foreign), "rb", os.O_RDONLY)), "PRICE77_FIRST_PASS_UNAPPROVED_ORIGINAL_DATA_BODY")
    custody.need(hits == {path}, "PRIVATE_READER_DID_NOT_BOUND_SINGLE_STAT")


if __name__ == "__main__":
    with TemporaryDirectory(dir=managed.HERE, prefix="price77-managed-test-") as folder:
        tmp = Path(folder).resolve()
        previous = predecessor_trials(tmp)
        window_trials(previous)
        prior_output_trials(tmp)
        original_narrow_plan(tmp)
        waits = actual_processes(tmp)
        readers(tmp)
    print(json.dumps({"status": "PASS_PRICE77_FRESH_MANAGED_PRIVATE", "private_actual_waits": waits,
                      "test_signed_window_and_private_predecessor_only": True,
                      "old_output_and_missing_release_refused": True, "replayed_private_failure_retained": True,
                      "wrong_release_inode_and_partial_pair_refused": True, "actual_inherited_private_inode": True, "actual_narrow_c100_setups_verified": [28, 31],
                      "prepared_repeated_or_original_body_open_refused": True, **audit.ZERO}, indent=2))
