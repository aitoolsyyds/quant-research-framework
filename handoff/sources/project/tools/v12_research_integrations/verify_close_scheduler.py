"""Exercise actual APScheduler dispatch with the existing isolated due fixtures."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
from queue import Queue
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import mkdtemp
from urllib.request import urlopen

from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
from apscheduler.schedulers.background import BackgroundScheduler


PROJECT = Path(__file__).resolve().parents[2]
PORTAL = (PROJECT / "Investment_OS_2.0").resolve()
MAP = PROJECT / "05_数据与运行支撑/项目地图"
LANES = MAP / "V1.2并行分派/portal"
EVIDENCE = MAP / "同步记录/2026-12-10_Portal实施架构评审/S09_APScheduler日终定时与重启验收.json"
sys.path.insert(0, str(PORTAL))
from domains.data_support import close_scheduler
from domains.historical_performance import managed_batch_close, managed_local_notice
from domains.user_config import managed_close


def load(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def bind(state, registry):
    managed_close.REGISTRY = registry
    managed_close.REGISTRY_SHA = digest(registry)
    managed_close.REGISTRY_STATE = state / "policies.sqlite3"
    managed_close.REGISTRY_RELEASES = state / "unused-registry-releases"


def run_scheduled(state, cutoffs, *, delay=0):
    results = Queue()
    cutoffs_to_use = iter(cutoffs)
    start = datetime.now(timezone.utc) + timedelta(seconds=delay)
    scheduler = BackgroundScheduler(timezone=timezone.utc)
    scheduler.add_listener(results.put, EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)
    close_scheduler.install(scheduler, state, first_check=start, isolated=True,
                            interval=timedelta(seconds=2) if len(cutoffs) > 1 else close_scheduler.INTERVAL,
                            clock=lambda: datetime.fromisoformat(next(cutoffs_to_use)))
    scheduler.start()
    try:
        observations = []
        for _ in cutoffs:
            item = results.get(timeout=20)
            if item.exception:
                raise item.exception
            observed = datetime.now(timezone.utc)
            assert observed >= item.scheduled_run_time and item.job_id == close_scheduler.JOB_ID
            observations.append({"job_id": item.job_id, "scheduled_at": item.scheduled_run_time.isoformat(),
                                 "observed_at": observed.isoformat(), "result": item.retval})
        return observations
    finally:
        scheduler.shutdown(wait=True)


def receipts(state, db_name, kind):
    db = state / db_name
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        return [json.loads(row[0]) for row in conn.execute(
            "SELECT body FROM portal_records WHERE kind=? ORDER BY id", (kind,))]


def canonical_status():
    with urlopen("http://127.0.0.1:8765/api/research-tools", timeout=5) as response:
        return json.load(response)["close_scheduler"]


def main():
    files = tuple(PORTAL / "local" / name for name in
                  ("policies.sqlite3", "data_support/quote_batches.sqlite3", "opportunities.sqlite3"))
    original = {str(path.relative_to(PROJECT)): digest(path) for path in files}
    prior = load("prior_due", LANES / "current_due_canonical/verify_due.py")
    workspace = Path(mkdtemp(prefix="s09_scheduler_", dir=LANES))
    state = workspace / "source_bound"
    bind(state, prior.fixture(state, prior.ANCHOR_BOOK))
    first, pending = run_scheduled(state, [prior.NOT_CLOSED, prior.NOT_SEEN], delay=.4)
    assert first["result"]["status"] == "not_due" and not first["result"]["sessions"]
    earlier, = pending["result"]["sessions"]
    assert earlier["status"] == "awaiting_05_quote_receipt" and earlier["native_close"]["status"] == "closed"
    assert prior.counts(state) == {"native_03": 1, "reports_04": 0, "sources_04": 0}

    # The first scheduler is stopped across the licensed quote receipt boundary.
    catchup, = run_scheduled(state, [prior.SEEN])
    current, = catchup["result"]["sessions"]
    book = current["native_close"]
    report = current["daily_report"]
    assert catchup["result"]["status"] == "completed" and book["status"] == "replayed"
    assert earlier["native_close"]["ledger_snapshot_id"] == book["ledger_snapshot_id"] == report["ledger_snapshot_id"]
    assert book["event_upper_seq"] == report["event_upper_seq"]
    later = (datetime.fromisoformat(prior.SEEN) + timedelta(seconds=1)).isoformat()
    repeated, = run_scheduled(state, [later])
    repeated_session, = repeated["result"]["sessions"]
    assert repeated_session["daily_report"] == report
    repeat_notice, = repeated["result"]["local_inbox_delivery"]
    assert repeat_notice["status"] == "already_received"
    assert prior.counts(state) == {"native_03": 1, "reports_04": 1, "sources_04": 1}

    interrupted = workspace / "interrupted"
    reg = prior.fixture(interrupted, prior.ANCHOR_BOOK)
    fault = subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()), "--kill-after-03",
                            str(interrupted), str(reg), prior.SEEN], capture_output=True, text=True, timeout=25)
    assert fault.returncode == -signal.SIGKILL, fault.stderr
    assert prior.counts(interrupted) == {"native_03": 1, "reports_04": 0, "sources_04": 0}
    committed, = receipts(interrupted, "policies.sqlite3", "03_managed_daily_close")
    bind(interrupted, reg)
    restored, = run_scheduled(interrupted, [later])
    restored_row, = restored["result"]["sessions"]
    assert restored_row["native_close"]["status"] == "replayed"
    assert restored_row["daily_report"]["ledger_snapshot_id"] == committed["ledger_snapshot_id"]
    assert restored_row["daily_report"]["event_upper_seq"] == committed["event_upper_seq"]
    assert prior.counts(interrupted) == {"native_03": 1, "reports_04": 1, "sources_04": 1}

    fixture = load("prior_week", LANES / "wave32/moderator_canonical_week_entry.py")
    fixture.WAVE = workspace
    week = workspace / "week"
    shutil.copytree(LANES / "business_first_week_correction_recovery/run-003/state", week)
    registry = week / "isolated_registry.json"
    bind(week, registry)
    fixture.synthetic_feed(week / "synthetic_quotes.json", registry)
    now = datetime.now(timezone.utc)
    w1, w2 = run_scheduled(week, [now.isoformat(), (now + timedelta(seconds=.1)).isoformat()], delay=.4)
    notices = receipts(week, "managed_close_inbox.sqlite3", "managed_close_notice")
    weekly, = [item for item in notices if item["notice"]["period"] == "week"]
    assert len(notices) == len(w2["result"]["local_inbox_delivery"]) == 6
    assert all(item["status"] == "already_received" for item in w2["result"]["local_inbox_delivery"])
    for item in notices:
        managed_local_notice.verify_receipt(week, item, datetime.now(timezone.utc).isoformat())
    active = canonical_status()
    assert not active["stale"] and active["approved_run_count"] == 0 and active["status"] == "no_approved_run"
    assert all(digest(PROJECT / path) == expected for path, expected in original.items())
    result = {"status": "passed_isolated_continuous_close_and_live_idle", "production_readback": active,
              "canonical_financial_files_unchanged": original, "workspace": str(workspace.relative_to(PROJECT)),
              "licensed_quote_checks": {"before_market_close": first, "before_quote_receipt": pending,
                                        "catchup": catchup, "later_repeat": repeated, "after_sigkill": restored},
              "week_control": {"quote_source": "explicit synthetic historical overlay",
                               "statuses": [w1["result"]["status"], w2["result"]["status"]],
                               "unchanged_local_receipts": len(notices), "verified_week_notice": weekly},
              "current_session_completed": False, "external_delivery": "not_sent"}
    EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(EVIDENCE)


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--kill-after-03":
        state, registry = map(Path, sys.argv[2:4])
        assert state.is_relative_to(LANES) and registry.parent == state
        bind(state, registry)

        def interrupt(*args, **kwargs):
            os.kill(os.getpid(), signal.SIGKILL)

        managed_batch_close.publish = interrupt
        run_scheduled(state, [sys.argv[4]])
    else:
        main()
