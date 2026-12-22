"""Reopen the two exact native D111 entries after 202101/02, with writes and data bodies disabled."""

from contextlib import closing, redirect_stdout
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
from pathlib import Path
import json
import os
import sqlite3
import sys


HERE = Path(__file__).resolve().parent
BATCH = HERE.parent
DRAFT = BATCH / "ACTUAL_PREFLIGHT.json"
SOURCE = BATCH / "preflight.py"
SLOTS = ("fiscal162.202103.202104", "fiscal162.202105.202106")
spec = spec_from_file_location("_wave29_proven_original_metadata_policy", SOURCE)
previous = module_from_spec(spec)
sys.modules[spec.name] = previous
spec.loader.exec_module(previous)
P, W = previous.P, previous.W


def protect(event, args):
    P.guard(event, args)
    if event in {"fcntl.flock", "fcntl.lockf"} or event.startswith("socket."):
        raise PermissionError("NO_FISCAL_METADATA_LOCK_OR_NETWORK")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path in payloads or path.name.endswith((".parquet", ".ndjson.gz")):
            raise PermissionError("NO_FISCAL_NUMERIC_BODY_READ")
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("NO_FISCAL_METADATA_WRITE")


def check_bookmarks(config):
    progress = config["FISCAL162_formal_axis_current"]
    assert (len(progress["accepted_periods"]), progress["accepted_keys"]) == (132, 50_920_974)
    assert {"202101", "202102", "202103", "202104", "202105", "202106"}.isdisjoint(progress["accepted_periods"])


def record(task_id):
    global payloads
    assert task_id in SLOTS
    draft = P.exact(DRAFT, P.pin(DRAFT))
    queue = draft["queue"]
    change = previous.bound(queue["queue_revision"])
    approved, original = (previous.bound(change[key]) for key in ("config", "original_config"))
    order = [[row["id"] for row in table["tasks"] if row["id"] in change["changed79"]] for table in (approved, original)]
    ordinal = order[0].index(task_id)
    assert order[0] == order[1] and order[0][49:52] == [draft["scope"], *SLOTS] and ordinal in (50, 51)
    task, = [r for r in approved["tasks"] if r["id"] == task_id]
    baseline, = [r for r in previous.bound(queue["prior_ALL79_exact_metadata"])["results"] if r["scope"] == task_id]
    refs = [P.pin(Path(ref["path"])) for ref in task["inputs"]]
    assert all(expected.items() <= present.items() for expected, present in zip(task["inputs"], refs, strict=True))
    output, = map(Path, task["outputs"])
    attempt = P.LIVE / "attempts" / task_id
    assert output.resolve() == output and attempt.resolve() == attempt and not output.exists() and not attempt.exists()
    assert task["resume_policy"] == "fresh_only"
    payloads = {Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]}
    assert len(payloads) == 709
    sys.addaudithook(protect)
    assert not (W.JOURNAL / "active.json").exists()
    books = {name: P.pin(W.CONTROL / name) for name in W.BOOKS}
    check_bookmarks(previous.bound(books[W.BOOKS[0]]))

    def scheduler():
        dbpath = P.LIVE / "pipeline.sqlite3"
        with closing(sqlite3.connect(dbpath.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA query_only=ON")
            row = dict(db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone())
        assert row["identity"] == change["changed79"][task_id]["new"]
        assert (row["state"], row["phase"], row["compute_attempts"], row["check_attempts"], row["calculated"]) == (
            "pending", "compute", 0, 0, 0)
        assert all(row[key] is None for key in ("pid", "claim_token", "receipt", "result_identity"))
        return row

    before = scheduler()
    sys.path.insert(0, str(P.WRAPPER.parent))
    import versioned

    command = [str(P.WRAPPER), "preflight", task_id, str(P.POLICY), draft["native_preflight"]["argv"][-1]]
    original_args = sys.argv[:]
    out = StringIO()
    try:
        sys.argv = command
        with redirect_stdout(out):
            versioned.main()
    finally:
        sys.argv = original_args
    native = json.loads(out.getvalue())
    assert native["scope"] == task_id and native["keys"] == baseline["keys"]
    assert native["ready"] == baseline["ready"] and native["numeric_body_opens"] == 0 and native["effects"] is False
    assert native["prepared_bytes"] == draft["A_metadata"]["bytes"]
    assert all(ref["sha256"] == previous.ANNUAL_SHA for ref in native["ready"].values())
    oracle = previous.bound(next(iter(native["ready"].values())))
    sample_counts = {period: oracle["months"][period]["keys"] for period in native["periods"]}
    assert list(sample_counts.values()) == [2916, 2916]
    assert scheduler() == before and not output.exists() and not attempt.exists()
    assert not (W.JOURNAL / "active.json").exists() and all(P.pin(Path(item["path"])) == item for item in books.values())
    return {"status": "read_only_following_d111_preflight_passed", "observed_at": datetime.now(timezone.utc).isoformat(),
            "queue_ordinal": ordinal + 1, "native": native, "scheduler": before, "formal_books_unchanged": books,
            "same_prepared_members": len(payloads), "fixed_samples": sample_counts, "original_output_absent": str(output),
            "original_attempt_absent": str(attempt), "waiting_for_predecessor_formal_sequence": True,
            "production_started": False, "production_lock_opened": False, "formal_written": False}


if __name__ == "__main__":
    print(json.dumps(record(sys.argv[1]), ensure_ascii=False, indent=2))
