"""Standalone opt-in managed-close scheduler. Never started by the Portal."""

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
from threading import Event

from domains.control import storage


INTERVAL = timedelta(minutes=5)
JOB_ID = "managed-close-due"
STATUS_FILE = "managed-close-scheduler.json"


def utc_now():
    return datetime.now(timezone.utc)


def _target(state, isolated):
    state = Path(state)
    if type(isolated) is not bool or (state == storage.STATE) == isolated:
        raise ValueError("Unexpected scheduler state")
    if isolated:
        storage.verify_state(state)
    else:
        storage.verify_storage()
    storage.regular_file(state / STATUS_FILE)
    return state


def write_status(state, status, *, isolated):
    state = _target(state, isolated)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=state, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            json.dump(status, handle)
            handle.close()
            _target(state, isolated)
            os.replace(temporary, state / STATUS_FILE)
        finally:
            temporary.unlink(missing_ok=True)


def _execution_target(state, isolated):
    state = _target(state, isolated)
    # Mirror managed_batch_close.isolated_folder before importing its live dependencies.
    if isolated and not state.is_relative_to(storage.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派"):
        raise ValueError("Isolated due check outside permitted scope")
    return state


def check_due(state, clock, isolated):
    state = _execution_target(state, isolated)
    from ..historical_performance import managed_close_due

    if isolated and not managed_close_due.batch.isolated_folder(state):
        raise ValueError("Isolated due check outside permitted scope")
    checked_at = utc_now()
    cutoff = clock()
    status = {"schema": "05.managed-close-scheduler.v1", "job": JOB_ID, "checked_at": checked_at.isoformat()}
    try:
        result = managed_close_due.run_due(state, cutoff.isoformat(), isolated=isolated)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        write_status(state, {**status, "status": "check_failed"}, isolated=isolated)
        raise
    status.update({key: result[key] for key in ("status", "scope", "approved_run_count",
                                               "registry_sha256", "schedule_sha256")})
    write_status(state, {**status, "session_count": len(result["sessions"]), "error_count": len(result["errors"])},
                 isolated=isolated)
    return result


def install(scheduler, state, *, first_check, clock=utc_now, isolated=False, interval=INTERVAL):
    state = _execution_target(state, isolated)
    scheduler.add_job(check_due, "interval", seconds=interval.total_seconds(), next_run_time=first_check,
                      id=JOB_ID, args=(state, clock, isolated), coalesce=True, max_instances=1,
                      misfire_grace_time=None)


def latest_status(state):
    try:
        path = Path(state) / STATUS_FILE
        if path.resolve() != path or not storage.regular_file(path):
            return None
        row = json.loads(path.read_bytes())
        checked_at = datetime.fromisoformat(row["checked_at"])
        if (row["job"] == JOB_ID and row["schema"] == "05.managed-close-scheduler.v1"
                and isinstance(row["status"], str)):
            return {**row, "stale": not timedelta() <= utc_now() - checked_at < 2 * INTERVAL}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError):
        pass
    return None


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--enable-scheduler", required=True, action="store_true")
    parser.parse_args(argv)
    state = _target(storage.STATE, False)
    from apscheduler.schedulers.background import BackgroundScheduler
    parent = os.getppid()
    if parent <= 1:
        return
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    lock_path = state / ".managed-close-scheduler.lock"
    storage.regular_file(lock_path)
    with os.fdopen(os.open(lock_path, os.O_CREAT | os.O_NOFOLLOW | os.O_WRONLY, 0o600), "w") as lease:
        while os.getppid() == parent and not stop.is_set():
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                stop.wait(1)
        else:
            return
        scheduler = BackgroundScheduler(timezone=timezone.utc)
        install(scheduler, state, first_check=utc_now())
        scheduler.start()
        try:
            while os.getppid() == parent and not stop.wait(1):
                pass
        finally:
            scheduler.shutdown(wait=True)


if __name__ == "__main__":
    main()
