"""Independently compare the already computed daily6 bucket-year in an isolated directory."""

import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType, SimpleNamespace
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
BOARD = PROJECT / "因子研究与量化选股"
OLD_RUN = BOARD / "Goal接手推进_2026-12-03/other6_native_49_2023_v1"
ORIGINAL = BOARD / "本地自动流水线_2026-12-03/other39_production"
LEDGER = BOARD / "中控/新中控接手_2026-12-01/验收记录.jsonl"
TASK = "other39-daily6.49.2023"
STATE = OLD_RUN / "state"
ATTEMPT = STATE / "attempts" / TASK
HISTORICAL_RECEIPT = ATTEMPT / "check-001/receipt.json"


def load_checker():
    sys.path.insert(0, str(ORIGINAL))
    import support

    release = OLD_RUN / "RELEASE.json"
    pins = json.loads(release.read_bytes())["pins"]
    for reference in pins:
        support.consume(reference)
    paths = {entry["path"] for entry in pins}
    if not {str(ORIGINAL / name) for name in ("check.py", "support.py")} <= paths:
        raise ValueError("Missing frozen checker pins")
    spec = spec_from_file_location("frozen_daily6_check", ORIGINAL / "check.py")
    checker = module_from_spec(spec)
    spec.loader.exec_module(checker)
    return checker, support


def historical_proof(checker, support):
    """Use a byte-checked SQLite copy, leaving the historical scheduler files read-only."""
    env = {
        "PIPELINE_TASK_ID": TASK,
        "PIPELINE_RECEIPT": str(HISTORICAL_RECEIPT),
    }
    with TemporaryDirectory(dir=HERE) as scratch:
        snapshot = Path(scratch) / "pipeline.sqlite3"
        original = STATE / snapshot.name
        original_paths = [original, original.with_name(original.name + "-wal")]
        source_pins = [support.pin(path) for path in original_paths]
        for reference in source_pins:
            path = Path(reference["path"])
            (snapshot.parent / path.name).write_bytes(support.consume(reference))

        snapshot_uri = snapshot.as_uri() + "?mode=ro"
        with sqlite3.connect(snapshot_uri, uri=True) as db:
            identity, = db.execute("SELECT identity FROM tasks WHERE id=?", (TASK,)).fetchone()
            env["PIPELINE_TASK_IDENTITY"] = identity

        def connect(database, *, uri):
            if database != original.as_uri() + "?mode=ro" or uri is not True:
                raise ValueError("Unexpected database requested by the frozen checker")
            return sqlite3.connect(snapshot_uri, uri=True)

        original_settlement = checker.settled_attempt
        settlement = FunctionType(
            original_settlement.__code__,
            original_settlement.__globals__ | {"sqlite3": SimpleNamespace(connect=connect)},
        )
        ready = json.loads((OLD_RUN / "outputs/real_first/RESULT_READY.json").read_bytes())
        with patch.dict(os.environ, env):
            proofs = settlement(HISTORICAL_RECEIPT, ready["pid"], True)
        if source_pins != [support.pin(path) for path in original_paths]:
            raise ValueError("Historical scheduler database changed while taking the snapshot")
    return proofs, source_pins, identity


def verify_not_posted():
    with LEDGER.open("rb") as src:
        for line in src:
            event = json.loads(line)
            if event.get("event") == "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1" and TASK in (
                *event.get("slots", []), event.get("task_id")
            ):
                raise ValueError("Bucket-year already formally recorded")
    if HISTORICAL_RECEIPT.exists() or (OLD_RUN / "ROOT_ACCEPTANCE.json").exists():
        raise ValueError("Historical check settled. Review the original or use a different bucket-year")


def main():
    if "PIPELINE_TASK_ID" in os.environ:
        raise ValueError("Run outside the historical scheduler")
    with (HERE.parent / "v12-heavy.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("V1.2 heavy lock held by another process", file=sys.stderr)
            return 75
        verify_not_posted()
        checker, support = load_checker()
        processes = subprocess.check_output(["ps", "-axo", "pid=,stat=,command="], text=True)
        legacy = []
        for line in processes.splitlines():
            pid, status, command = line.split(maxsplit=2)
            if str(OLD_RUN) in command and ("pipeline.py" in command or "processes.py worker" in command):
                legacy.append({"pid": int(pid), "status": status})
        if any(not row["status"].startswith("T") for row in legacy):
            raise ValueError("Historical scope has a running writer")

        proofs, state_pins, identity = historical_proof(checker, support)
        native_exit = support.document(proofs[0])
        if native_exit["supervisor_exit"] != 0:
            raise ValueError("Historical compute supervisor did not exit cleanly")

        def checked_prior_proof(receipt, producer_pid, real_required):
            if receipt != HERE / "daily6_49_2023_check.json" or producer_pid != native_exit["pid"] or not real_required:
                raise ValueError("Unexpected producer or output in independent comparison")
            return proofs

        compare = FunctionType(
            checker.compare.__code__, checker.compare.__globals__ | {"settled_attempt": checked_prior_proof}
        )
        result = HERE / "daily6_49_2023_check.json"
        receipt_ref, receipt = compare(
            support.pin(OLD_RUN / "REQUEST.json"),
            support.pin(OLD_RUN / "EXPECTED_READY.json"),
            OLD_RUN / "outputs/real_first",
            result,
        )
        verify_not_posted()
        print(json.dumps({
            "receipt": receipt_ref,
            "historical_task": TASK,
            "historical_task_identity": identity,
            "historical_processes": legacy,
            "historical_db_snapshot_inputs": state_pins,
            "historical_release": support.pin(OLD_RUN / "RELEASE.json"),
            "ledger": support.pin(LEDGER),
            "observed": receipt["observed"],
        }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
