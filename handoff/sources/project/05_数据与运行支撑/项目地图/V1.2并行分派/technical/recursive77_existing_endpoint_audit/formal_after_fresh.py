"""Post the verified C100 endpoint results after the two original producer runs close."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import sys
import time
from types import FunctionType

import rehearse_adoption as six
import resume_pair


FRESH = six.HERE.with_name("recursive77_fresh_eleven_candidate")
FRESH_BOARD = FRESH / "fresh-001/controller_launch"
BOARD = six.HERE / "formal_after_fresh"
OLD_TASK = "price77.20201231.verified-existing-six"
NEW_TASK = "price77.20201231.resumed-05-06-and-first-28-31"
TASKS = [OLD_TASK, NEW_TASK]
KEYS = {5: 3745, 6: 3638, 28: 3638, 31: 4601}
TOTAL = 243960
REVIEW_STATUS = "PASS_FULL_BUCKET_KEYS_ORDERED_DEPENDENCIES_AND_INDEPENDENT_EMA_RSI_ONLY"
WORK = six.LEDGER.parent / "export_work"


class Pending(RuntimeError):
    pass


def pinned_doc(ref):
    path = Path(ref["path"])
    six.require(path.resolve() == path and six.pin(path) == ref, "PRICE77_ACCEPTANCE_PIN_CHANGED")
    return six.read(path)


def review_scope(item, reference):
    result = pinned_doc(reference)["result"]
    bucket = item["bucket"]
    six.require(result["status"] == REVIEW_STATUS and result["bucket"] == bucket
                and result["keys"] == KEYS[bucket] == 107 * result["natives"] and result["sources"] == 77
                and result["independent_numeric_cases"] + result["independent_nonfinite_cases"] == 2 * result["natives"]
                and result["effects"] is result["fullhistory"] is result["all77_independent_arithmetic"] is False,
                "PRICE77_NEW_FOUR_INDEPENDENT_ARITHMETIC_SCOPE_DRIFT")
    return {"bucket": bucket, "keys": result["keys"], "natives": result["natives"],
            "numeric": result["independent_numeric_cases"], "nonfinite": result["independent_nonfinite_cases"],
            "independent": reference, "native_wait": item["wait"]}


def verify_producers(*, first_post):
    # WAIT is the actual parent receipt. Stop on failed attempts even when no release exists.
    fresh_wait = FRESH_BOARD / "WAIT.json"
    if not fresh_wait.is_file():
        raise Pending("WAIT_PRICE77_FRESH_ACTUAL_PARENT_EXIT")
    try:
        wait_pin = six.pin(fresh_wait)
        wait = pinned_doc(wait_pin)
    except json.JSONDecodeError as error:
        if time.time() - fresh_wait.stat().st_mtime < 5:
            raise Pending("WAIT_PRICE77_FRESH_PARENT_RECEIPT_FLUSH") from error
        raise
    resume_pair.actual_wait(wait)
    for name, expected in {
        "managed.py": "999e3a43812fae4747c36d72c9e06e228309cf06af215133715bac7ff00feedb",
        "custody.py": "16ad5c5b653432a1624d2935e5f77b4e13b9265226ce77a73266b1470f9b093a",
    }.items():
        six.require(six.digest(FRESH / name)["sha256"] == expected, "PRICE77_FRESH_VERIFIER_CODE_MOVED")
    sys.path.insert(0, str(FRESH))
    try:
        import custody
        import managed
    finally:
        sys.path.remove(str(FRESH))
    six.require(Path(managed.__file__).resolve() == FRESH / "managed.py"
                and Path(custody.__file__).resolve() == FRESH / "custody.py", "PRICE77_WRONG_FRESH_VERIFIER")
    terminal = managed.final_readback()
    six.require(terminal["status"] == "PASS_PRICE77_FRESH_TWO_BUCKETS_TERMINAL"
                and terminal["parent_wait"] == wait_pin, "PRICE77_FRESH_WRONG_ACTUAL_PARENT")
    try:
        release_pin = managed.close_proof()
    except FileExistsError as error:
        raise Pending("WAIT_PRICE77_OTHER_CONTROLLER_PUBLISHED_RELEASE") from error
    except json.JSONDecodeError as error:
        release_file = FRESH_BOARD / "SAME_INODE_RELEASE.json"
        if release_file.is_file() and time.time() - release_file.stat().st_mtime < 5:
            raise Pending("WAIT_PRICE77_SAME_INODE_RELEASE_RECEIPT_FLUSH") from error
        raise
    release = pinned_doc(release_pin)
    custody.ordered(wait["at"], release["acquired_at"], release["closed_at"])
    stage = pinned_doc(terminal["stage"])
    old = stage["input"]["predecessor_old_pair"]
    wave = old["wave33"]
    six.require(Path(wave["final"]["path"]) == resume_pair.FOLLOW / "FINAL_READBACK.json"
                and old["same_inode"] == terminal["same_inode"], "PRICE77_WRONG_WAVE33_OR_INODE")
    if first_post:
        six.require(resume_pair.predecessor() == wave, "PRICE77_WAVE33_BASELINE_NOT_CURRENT")
    _, specs = custody.old_rows()
    six.require(custody.verified_pair(custody.BOARD, wave, specs, terminal["same_inode"],
                                     managed.SOURCE, sys.executable) == old,
                "PRICE77_OLD_PAIR_ACTUAL_CUSTODY_MOVED")
    rows = [review_scope(row, row["review"]) for row in old["actual_reviews"]]
    rows.extend(review_scope(row, row["independent"]) for row in terminal["accepted"])
    six.require({row["bucket"]: row["keys"] for row in rows} == KEYS and len(rows) == len(KEYS),
                "PRICE77_REQUIRE_EXACT_FOUR_NEW_REVIEWS")
    return {"wave33": wave["final"], "old_release": old["same_inode_release"], "fresh_release": release_pin,
            "lock": terminal["same_inode"], "reviews": rows, "existing_six": six.actual_review()}


def prepare(snapshot, proof):
    ledger = six.ledger
    tasks, after = six.change(six.CONTROL, snapshot, proof["existing_six"])
    six.require(tasks == [OLD_TASK] and len(proof["reviews"]) == len(KEYS), "PRICE77_EXACT_BASELINE_REQUIRED")
    progress = json.loads(after[ledger.PROGRESS])
    axis = progress[six.AXIS]
    rows = proof["reviews"]
    six.require({row["bucket"]: row["keys"] for row in rows} == KEYS
                and not set(axis["accepted_buckets"]).intersection(KEYS), "PRICE77_FOUR_NEW_KEYS_OR_BUCKETS_DRIFT")
    axis["accepted_buckets"].extend(KEYS)
    axis["accepted_keys"] += sum(KEYS.values())
    axis["accepted_natives"] += sum(row["natives"] for row in rows)
    axis["independent_numeric_cases"] += sum(row["numeric"] for row in rows)
    axis["independent_nonfinite_cases"] += sum(row["nonfinite"] for row in rows)
    axis["latest_receipts"].extend(row["independent"]["path"] for row in rows)
    axis["percent"] = 100 * axis["accepted_keys"] / axis["planned_keys"]
    axis["scope"] = ("One fixed endpoint, 55 complete buckets; full keys and ordered dependencies plus "
                     "independent EMA30/WilderRSI14 Decimal90 cases; other arithmetic and full dates pending")
    six.require(len(axis["accepted_buckets"]) == len(set(axis["accepted_buckets"])) == 55
                and axis["accepted_keys"] == TOTAL == 107 * axis["accepted_natives"]
                and axis["independent_numeric_cases"] + axis["independent_nonfinite_cases"] == 2 * axis["accepted_natives"],
                "PRICE77_FINAL_POST_ARITHMETIC_DRIFT")
    event = {"event": six.EVENT, "task_id": NEW_TASK, "period": "20201231", "buckets": list(KEYS),
             "added_keys": sum(KEYS.values()), "accepted_keys": TOTAL, "evidence": proof,
             "fixed_endpoint_only": True, "all77_independent_arithmetic": False, "effects": False,
             "at": progress["at"]}
    after[ledger.EVENTS] += (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    after[ledger.PROGRESS] = ledger.wire(progress)
    return after


@contextmanager
def existing_lock(path, expected=None):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise Pending(f"WAIT_BUSY_EXISTING_LOCK:{path}") from error
        handle, current = os.fstat(lock.fileno()), path.stat()
        identity = {"path": str(path), "device": handle.st_dev, "inode": handle.st_ino}
        six.require((handle.st_dev, handle.st_ino) == (current.st_dev, current.st_ino)
                    and (expected is None or expected == identity), "PRICE77_POST_LOCK_INODE_DRIFT")
        yield


def file_hashes(contents):
    return {name: six.ledger.sha(raw) for name, raw in contents.items()}


def publish(path, value):
    ledger = six.ledger
    tmp = path.with_suffix(".tmp")
    if tmp.is_file():
        tmp.unlink()
    ledger.durable(tmp, ledger.wire(value))
    os.replace(tmp, path)
    ledger.sync_dir(path.parent)


def post(ctl, work, board, proof, *, before_replace=lambda _: None):
    ledger = six.ledger
    current = six.snapshot(ctl)
    hashes = file_hashes(current["raw"])
    intent = board / "INTENT.json"
    journal = work / "active.json"
    expected_base = {name: value["sha256"] for name, value in pinned_doc(proof["wave33"])["formal_books"].items()}
    if intent.is_file():
        plan = six.read(intent)
        six.require(plan["proof"] == proof and plan["before"] == expected_base, "PRICE77_DURABLE_INTENT_DRIFT")
    else:
        if journal.exists():
            raise Pending("WAIT_OTHER_ACTIVE_SHARED_LEDGER_JOURNAL")
        six.require(hashes == expected_base, "PRICE77_REQUIRE_EXACT_WAVE33_BASE_BOOKS")
        after = prepare(current, proof)
        plan = {"proof": proof, "before": hashes, "after": file_hashes(after)}
        for name, raw in after.items():
            target = board / name
            if target.exists():
                target.unlink()
            ledger.durable(target, raw)
        publish(intent, plan)
    after = {name: ledger.read(board / name) for name in ledger.NAMES}
    six.require(file_hashes(after) == plan["after"], "PRICE77_OWN_DURABLE_OUTPUTS_CHANGED")
    if journal.exists():
        observed = six.read(journal)
        six.require(observed["tasks"] == TASKS and observed["before"] == plan["before"]
                    and observed["after"] == plan["after"], "PRICE77_FOREIGN_ACTIVE_SHARED_JOURNAL_PRESERVED")
        six.require(ledger.recover(ctl, work) == TASKS, "PRICE77_ORIGINAL_JOURNAL_RECOVERY_FAILED")
    elif hashes != plan["after"]:
        six.require(hashes == plan["before"], "PRICE77_SHARED_BOOKS_CHANGED_PRESERVE")
        commit = FunctionType(ledger.commit.__code__, vars(ledger) | {"changes": lambda *_: (TASKS, after)},
                              ledger.commit.__name__, ledger.commit.__defaults__)
        six.require(commit(ctl, work, current, (), before_replace=before_replace) == TASKS, "PRICE77_ORIGINAL_COMMIT_FAILED")
    six.require(six.snapshot(ctl)["raw"] == after, "PRICE77_SHARED_POST_READBACK_CHANGED")
    events = [json.loads(line) for line in after[ledger.EVENTS].splitlines()]
    six.require(all(sum(row.get("task_id") == task for row in events) == 1 for task in TASKS), "PRICE77_DUPLICATE_FINAL_EVENT")
    return {"status": "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK", "accepted_buckets": 55,
            "accepted_keys": TOTAL, "transactions": TASKS, "books": plan["after"], "formal_written": True}


def run(wait_seconds):
    six.require(os.environ.get("CODEX_THREAD_ID") == resume_pair.OWNER, "PRICE77_ORIGINAL_COORDINATOR_ONLY")
    BOARD.mkdir(exist_ok=True)
    expires = time.monotonic() + wait_seconds
    with (BOARD / "watch.lock").open("a+b") as watch:
        fcntl.flock(watch, fcntl.LOCK_EX | fcntl.LOCK_NB)
        recorded_wait = None
        while True:
            try:
                proof = verify_producers(first_post=not (BOARD / "INTENT.json").is_file())
                with existing_lock(resume_pair.LOCK, proof["lock"]), existing_lock(WORK / "export.lock"):
                    result = post(six.CONTROL, WORK, BOARD, proof)
                    final = BOARD / "FINAL_READBACK.json"
                    if not final.is_file():
                        publish(final, result | {"at": six.ledger.now()})
                    six.require(all(six.read(final)[key] == value for key, value in result.items()), "PRICE77_FINAL_RECEIPT_DRIFT")
                    return six.pin(final)
            except (Pending, BlockingIOError) as issue:
                if time.monotonic() >= expires:
                    raise
                if str(issue) != recorded_wait:
                    recorded_wait = str(issue)
                    publish(BOARD / "WAITING.json", {"reason": recorded_wait, "at": six.ledger.now(), "pid": os.getpid()})
                time.sleep(min(5, max(0, expires - time.monotonic())))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    six.ledger = six.load_original()
    try:
        print(json.dumps(run(args.wait_seconds), ensure_ascii=False))
    except Pending as issue:
        print(issue, file=sys.stderr)
        raise SystemExit(75)
