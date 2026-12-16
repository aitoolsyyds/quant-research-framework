"""Rebuild and check an existing Portal run from closed host records only.

The owner stores canonical portal-<digest>.json artifacts. portal.account pins
the independent trusted index, portal.records pins the account bundle and the
byte digest of a closed portal-<digest>.sqlite3 research journal. Neither
source is a client parameter. This code never issues access or registers runs.
"""
import argparse
from contextlib import closing, contextmanager
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat

from domains.control import contracts, service, storage, tasks
from domains.control.contracts import _fields, _hash, _require, _text, _time, digest
from . import account, routes

RECORDS = account.RECORDS


def _now():
    return datetime.now(UTC).isoformat()


def _check_file(path, expected):
    storage.check_database(path)
    for suffix in ("-journal", "-wal", "-shm"):
        _require(not storage.regular_file(path.with_name(path.name + suffix)), "JOURNAL_NOT_CLOSED")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        meta = os.fstat(f.fileno())
        _require(stat.S_ISREG(meta.st_mode) and meta.st_nlink == 1
                 and meta.st_dev == path.parent.stat().st_dev
                 and hashlib.file_digest(f, "sha256").hexdigest() == expected
                 and os.path.samestat(meta, path.lstat()), "JOURNAL_CHANGED")
        return meta.st_dev, meta.st_ino, meta.st_size, meta.st_mtime_ns, meta.st_ctime_ns


@contextmanager
def _journal(state, pin):
    _hash(pin)
    file = state / f"portal-{pin}.sqlite3"
    before = _check_file(file, pin)
    with closing(sqlite3.connect(file.as_uri() + "?mode=ro&immutable=1", uri=True,
                                 isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        _require(db.execute("PRAGMA quick_check").fetchall()[0][0] == "ok", "INVALID_JOURNAL")
        yield db
    _require(_check_file(file, pin) == before, "JOURNAL_REPLACED")


def _record(control, key, now):
    """Use the same read transaction for the run, task definition and recording event."""
    result = contracts.handle(control, "get_run", {"run_id": _text(key)}, now=now)
    manifest = result["manifest"]
    _require(manifest["run_id"] == key and result["digest"] == digest(manifest)
             and _time(result["recorded_at"]) <= _time(now), "HOST_RUN_CONFLICT")
    # Only the submitted definition belongs to this review. A later pause,
    # lease or health check must not change the clock of a closed receipt.
    task = tasks._task(control, manifest["task_id"])
    _require(_time(task["created_at"]) <= _time(result["recorded_at"])
             and contracts._lookup(control, "run", key)["request_sha256"] == result["digest"],
             "HOST_TASK_CONFLICT")
    service._check_run(tasks._definition(task), manifest)
    matches = control.execute("""SELECT count(*) FROM control_events
        WHERE operation='contracts.record_run' AND request_sha256=?
          AND result_sha256=? AND recorded_at=?""",
        (result["digest"], digest(result), result["recorded_at"])).fetchone()[0]
    _require(matches == 1, "HOST_RECORD_EVENT")
    return result


def _readers(state, control, records, trusted, now):
    """Resolve only explicit keys from the frozen bundle and the separate index."""
    def artifact(pin):
        return routes._artifact(state, pin)

    def terms(key, version, at):
        _require(type(version) is int and version > 0, "TERMS_VERSION")
        return records["terms"].get(key, {}).get(str(version))

    def context_records(key):
        return [r for r in records["context_evidence"] if r["id"] == key]

    study = trusted.get("experiments", {})
    return dict(host=dict(resolve=records["documents"].get, review_terms=terms),
                context_host=dict(read_context=lambda k: artifact(trusted["contexts"][k]),
                                  resolve_context_evidence=context_records),
                review_host=dict(reviewed_at=now,
                                 read_experiment_proof=lambda k: artifact(study[k]["input_proof"]),
                                 read_experiment=lambda k: artifact(study[k]["archive"]),
                                 read_validation=lambda k: artifact(study[k]["validation"]),
                                 read_task_run=lambda k: _record(control, k, now)))


def _replay(state, inputs, now, snapshot_sha256=None):
    state = storage.verify_state(state)
    trusted = routes._artifact(state, inputs[account.SOURCE])
    records = routes._artifact(state, inputs[RECORDS])
    _fields(records, ("current", "prior", "statuses", "config", "published_at", "journal_sha256",
                      "inputs_sha256", "documents", "terms", "context_evidence"))
    _require(records["inputs_sha256"] == inputs[account.SOURCE] and type(trusted) is dict
             and type(records["documents"]) is dict and type(records["terms"]) is dict
             and type(records["context_evidence"]) is list, "HOST_INPUT_BINDING")
    args = {k: records[k] for k in ("current", "prior", "statuses", "config")}
    with service._transaction(state) as control, _journal(state, records["journal_sha256"]) as db:
        args.update(_readers(state, control, records, trusted, now), trusted=trusted, now=now)
        if snapshot_sha256 is None:
            result = account.build_snapshot(db, published_at=records["published_at"], **args)
        else:
            saved = routes._artifact(state, snapshot_sha256)
            _require(saved["published_at"] == records["published_at"], "HOST_SNAPSHOT_TIME")
            result = account.verify_snapshot(db, snapshot=saved, expected_sha256=snapshot_sha256, **args)
            result["records_sha256"] = inputs[RECORDS]
    storage.verify_state(state)
    return result


def build_candidate(state, inputs):
    """Offline host only. Return an unregistered candidate to the caller."""
    return _replay(state, inputs, _now())


def verify_candidate(state, inputs, snapshot_sha256):
    """Read the saved bytes afresh. Return a review without publishing it."""
    _hash(snapshot_sha256)
    return _replay(state, inputs, _now(), snapshot_sha256)


def verify_registered(state, run_id, account_id, snapshot_sha256):
    """Reverify a previously registered account. Never export an underlying record."""
    _hash(snapshot_sha256)
    state = storage.verify_state(state)

    def access():
        clock = _now()
        page = routes.open_run(state, run_id, account_id, clock).query("overview")
        _require(page["snapshot_sha256"] == snapshot_sha256, "HOST_SNAPSHOT_CONFLICT")
        with service._transaction(state) as db:
            receipt = _record(db, run_id, clock)
        m = receipt["manifest"]
        _require(m["artifacts"]["portal.snapshot"] == snapshot_sha256
                 and RECORDS in m["inputs"] and account.SOURCE in m["inputs"]
                 and account.REVIEW in m["artifacts"], "HOST_RECORDS_REQUIRED")
        return m

    manifest = access()
    review = routes._artifact(state, manifest["artifacts"][account.REVIEW])
    _require(_time(review["checked_at"]) <= _time(manifest["as_of"]) <= _time(_now()), "HOST_TIME")
    proof = _replay(state, manifest["inputs"], review["checked_at"], snapshot_sha256)
    _require(digest(proof) == digest(review) and digest(access()) == digest(manifest), "HOST_REVIEW_CONFLICT")
    return dict(snapshot_sha256=snapshot_sha256, review_sha256=digest(proof), status=proof["status"],
                business=proof["business"], execution_eligible=proof["execution_eligible"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--state-dir", type=Path, default=storage.STATE)
    for field in ("run-id", "account-id", "snapshot-sha256"):
        parser.add_argument("--" + field, required=True)
    args = parser.parse_args(argv)
    try:
        result = verify_registered(args.state_dir, args.run_id, args.account_id, args.snapshot_sha256)
    except (KeyError, TypeError, ValueError, RuntimeError, OSError, sqlite3.Error, OverflowError, AttributeError):
        parser.exit(2, "Portal source verification failed. No result released.\n")
    print(json.dumps(result, allow_nan=False, sort_keys=True))


if __name__ == "__main__":
    main()
