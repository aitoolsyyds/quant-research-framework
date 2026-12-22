"""Run the real bounded worker and an isolated original Portal with its candidate route."""
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
MAP = Path("05_数据与运行支撑/项目地图")
ARCHIVE = HERE.parent / "wave11/moderator_recheck/input"
LEGACY = HERE.parent / "wave9/source_manifest.json"
THROUGH = "2021-12-03T21:17:00Z"
ROUTE = "/api/research-close-worker"


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def read_line(process):
    with selectors.DefaultSelector() as select:
        select.register(process.stdout, selectors.EVENT_READ)
        if not select.select(timeout=10):
            raise RuntimeError("Timed out waiting for subprocess ready line")
        return process.stdout.readline().strip()


def forced_pause(state):
    from worker import drain

    def break_at(key):
        if key == "early-close-deadline":
            print("CHECKPOINT_COMMITTED_BEFORE_WORKER_RECEIPT " + key, flush=True)
            signal.pause()

    drain(Path(state), THROUGH, 1, after_apply=break_at)
    raise RuntimeError("Expected a real SIGKILL")


def request(port, path, expected, *, method="GET", host=None, expect_json=True):
    cnn = HTTPConnection("127.0.0.1", port, timeout=8)
    try:
        cnn.request(method, path, headers={"Host": host} if host else {})
        response = cnn.getresponse()
        body = response.read()
        assert response.status == expected, (method, path, response.status, body[:300])
        assert response.getheader("Cache-Control") == "no-store"
        return json.loads(body) if body and expect_json else body
    finally:
        cnn.close()


def main(name):
    output = (HERE / name).resolve()
    assert output.parent == HERE
    output.mkdir()
    state = output / "worker_state"
    commands, requests, assertions = [], [], []
    original = PROJECT / PORTAL
    pinned = {str(path): sha(path) for path in [
        original / "serve.py", original / "domains/historical_performance/close_reports.py",
        original / "domains/historical_performance/page.py", LEGACY,
        *ARCHIVE.iterdir(),
    ] if path.is_file()}
    for path in (ARCHIVE.parent / "verification.json", HERE.parent / "wave11/run_due_calendar.py",
                 HERE.parent / "wave11/calendar_authority.json"):
        pinned[str(path)] = sha(path)
    mirror = output / "mirror"
    portal = mirror / PORTAL
    portal.mkdir(parents=True)
    shutil.copyfile(original / "serve.py", portal / "serve.py")
    for kind in ("apps", "domains"):
        shutil.copytree(original / kind, portal / kind, symlinks=True, ignore=shutil.ignore_patterns("__pycache__"))
    for relative in (MAP, Path("01_投资目标与研究")):
        (mirror / relative).symlink_to(PROJECT / relative, target_is_directory=True)

    def check(label, condition):
        assert condition, label
        assertions.append(label)

    def command(label, argv, *, expected=0, why=None, cwd=PROJECT):
        process = subprocess.run([str(arg) for arg in argv], cwd=cwd, text=True, capture_output=True, timeout=20)
        (output / (label + ".log")).write_text(process.stdout + process.stderr)
        commands.append({"label": label, "command": shlex.join(str(arg) for arg in argv),
                         "exit": process.returncode, "cwd": str(cwd)})
        check(label + " exit", process.returncode == expected)
        if why is not None:
            check(label + " refusal reason", why in process.stderr)
        return process.stdout

    @contextmanager
    def service(label, *, db=None):
        args = [sys.executable, "-B", str(portal / "serve.py"), "--port", "0",
                "--state-dir", str(output / "portal_state"), "--research-close-source", str(LEGACY)]
        if db is not None:
            args += ["--research-close-worker-db", str(db)]
        with (output / (label + ".log")).open("w") as log:
            process = subprocess.Popen(args, cwd=portal, stdout=subprocess.PIPE, stderr=log, text=True)
            try:
                url = read_line(process)
                match = re.search(r"127\.0\.0\.1:(\d+)", url)
                assert match, url
                yield int(match[1])
            finally:
                process.terminate()
                code = process.wait(timeout=8)
                process.stdout.close()
                commands.append({"label": label, "command": shlex.join(args), "cwd": str(portal),
                                 "exit": code, "pid": process.pid,
                                 "termination": "SIGTERM after HTTP checks"})

    def http(label, port, target, status=200, **options):
        result = request(port, target, status, **options)
        requests.append({"label": label, "target": target, "status": status, **options})
        if isinstance(result, dict):
            (output / (label + ".json")).write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
        return result

    def api(label, port, at, status=200):
        return http(label, port, ROUTE + "?" + urlencode({"reported_at": at}), status)

    def worker(label, *, limit=1, through=THROUGH, **options):
        return command(label, [sys.executable, "-B", HERE / "worker.py", "drain",
                               "--state", state, "--through", through, "--limit", limit], **options)

    patch = ["patch", "-p1", "-f", "-i", HERE / "portal_worker.patch"]
    command("patch_dry_run", [*patch, "--dry-run"], cwd=mirror)
    command("patch_applied_isolated", patch, cwd=mirror)
    check("Portal uses same module as worker CLI",
          sha(portal / "domains/historical_performance/worker_status.py") == sha(HERE / "worker_status.py"))
    worker("empty_before_first_slot", limit=2, through="2021-11-05T20:14:59.999999Z")
    worker_db, close_db = state / "worker.sqlite3", state / "close.sqlite3"
    check("no close writes before first due slot", not close_db.exists())
    initial = json.loads(worker("bounded_first_two", limit=2))
    check("bounded invocation automatically stops after 2 even with 3 further due",
          initial["completed_now"] == ["ordinary-week", "before-early-close"] and initial["remaining_due"] == 3)

    with service("configured_portal", db=worker_db) as port:
        first = api("two_completed_reported_now", port, now())
        check("HTTP sees correct ordinary week and before-early close",
              first["completed"] == first["observed_attempts"] == 2 and
              [row["key"] for row in first["events"]] == initial["completed_now"] and
              first["events"][1]["checkpoint"]["weeks"][-1]["status"] == "pending_close")
        at_first = first["events"][0]["published_at_utc"]
        prior_us = (datetime.fromisoformat(at_first) - timedelta(microseconds=1)).isoformat()
        hidden, one = api("before_first_published", port, prior_us), api("at_first_published", port, at_first)
        check("actual publication microsecond visibility",
              hidden["completed"] == 0 and one["completed"] == 1)
        check("historical market cutoff cannot masquerade as receipt time",
              api("historical_asof_empty", port, THROUGH)["completed"] == 0)

        args = [sys.executable, "-B", __file__, "--crash", str(state)]
        with (output / "forced_worker_exit.log").open("w") as log:
            child = subprocess.Popen(args, cwd=PROJECT, stdout=subprocess.PIPE, stderr=log, text=True)
            try:
                proof = read_line(child)
                check("child reached after checkpoint commit and before receipt",
                      proof == "CHECKPOINT_COMMITTED_BEFORE_WORKER_RECEIPT early-close-deadline")
                log.write(proof + "\n")
                log.flush()
                committed_sha = sha(close_db)
                with sqlite3.connect(close_db.as_uri() + "?mode=ro", uri=True) as db:
                    delayed = json.loads(db.execute("SELECT body FROM observations WHERE week=? ORDER BY sequence DESC",
                                                    ("2021-11-22",)).fetchone()[0])
                check("actual checkpoint overdue was committed before worker process death",
                      delayed["weekly"]["status"] == "receipt_delayed")
                pending = api("running_receipt_still_hidden", port, now())
                check("read-only Portal exposes 3 attempts but keeps pending receipt hidden",
                      pending["completed"] == 2 and pending["observed_attempts"] == 3)
                worker("second_producer_refused", expected=1, why="WORKER_STATE_ALREADY_LEASED")
            finally:
                child.kill()
                code = child.wait(timeout=8)
                child.stdout.close()
                commands.append({"label": "forced_worker_exit", "command": shlex.join(args), "pid": child.pid,
                                 "exit": code, "cwd": str(PROJECT), "termination": "native SIGKILL"})
            check("actual killed worker exits -9", code == -signal.SIGKILL)
        fail_cutoff = now()
        resumed = json.loads(worker("resume_same_event", through="2021-11-26T18:15:00Z"))
        check("restart adds receipt without any duplicate checkpoint/outbox bytes",
              resumed["completed_now"] == ["early-close-deadline"] and sha(close_db) == committed_sha)
        frozen = api("receipt_missed_at_kill", port, fail_cutoff)
        verify_recovered = api("recovered_receipt", port, now())
        recovered = verify_recovered["events"][-1]
        check("receipt recovered at actual time and keeps previously missing close",
              frozen["completed"] == 2 and verify_recovered["completed"] == 3
              and recovered["key"] == "early-close-deadline"
              and recovered["checkpoint"]["weeks"][-1]["status"] == "receipt_delayed"
              and recovered["checkpoint"]["checkpoint_sha256"] == committed_sha
              and all(row["new_pending"] == 0 for row in recovered["checkpoint_outcomes"]))
        with sqlite3.connect(worker_db.as_uri() + "?mode=ro", uri=True) as db:
            pids = db.execute("SELECT pid FROM worker_attempts WHERE event_key='early-close-deadline' ORDER BY id").fetchall()
        check("one original crashed PID and different recovery PID are durably recorded",
              pids == [(child.pid,), (recovered["pid"],)] and child.pid != recovered["pid"])

        worker("advance_next_week", through="2021-12-03T21:16:00Z")
        next_week = api("following_week_still_delayed", port, now())
        check("next historical Friday progresses with an unresolved prior anchor",
              next_week["completed"] == 4 and next_week["events"][-1]["checkpoint"]["weeks"][-1]["status"] == "receipt_delayed")
        worker("all_weeks_backfilled")
        final_asof = now()
        final = api("all_closed_from_real_worker", port, final_asof)
        last = final["events"][-1]["checkpoint"]
        check("five applied checkpoints, five weekly aggregates, 24 daily and 33 local notices",
              final["completed"] == 5 and final["observed_attempts"] == 6
              and sum(row["ready_days"] for row in last["weeks"]) == 24
              and len(last["weeks"]) == 5 and all(row["status"] == "ready" for row in last["weeks"])
              and last["weeks"][-2]["closing_nav"] == "987.98" and last["weeks"][-1]["closing_nav"] == "964.33"
              and last["local_pending"] == 33 and last["external_delivered"] == 0)
        check("actual receipts, archive time and scheduled history stay separate",
              all(row["scheduled_market_at"] < row["archive_prepared_at_utc"] < row["started_at_utc"] <
                  row["published_at_utc"] and row["live_vendor_arrived_at_utc"] is None
                  for row in final["events"]))
        sealed = (sha(worker_db), sha(close_db))
        duplicate = json.loads(worker("repeated_events_no_addition", limit=5))
        check("same five event keys deduplicate after independent process reopen",
              duplicate["already_completed"] == [event["key"] for event in final["events"]]
              and duplicate["attempted"] == 0 and sealed == (sha(worker_db), sha(close_db)))
        plan = json.loads((HERE / "historical_plan.json").read_bytes())
        plan["plan_id"] = "wrong-worker-plan"
        different = output / "wrong_plan.json"
        different.write_text(json.dumps(plan))
        command("foreign_plan_refused", [sys.executable, "-B", HERE / "worker.py", "drain", "--state", state,
                                        "--limit", "5", "--through", THROUGH, "--plan", different],
                expected=1, why="WORKER_ALREADY_BOUND_TO_OTHER_PLAN")
        check("worker file digests unchanged on duplicate or conflicting plan", sealed == (sha(worker_db), sha(close_db)))
        query = ROUTE + "?" + urlencode({"reported_at": final_asof})
        check("HEAD is a bodyless read", http("head_worker", port, query, method="HEAD") == b"")
        check("POST refused", http("post_refused", port, query, 405, method="POST") == {"error": "READ_ONLY"})
        api("missing_timezone", port, "2021-11-26T18:00:00", 400)
        http("duplicate_query", port, query + "&reported_at=x", 400)
        http("cross_host_read_refused", port, query, 400, host="not-loopback.invalid")
        legacy = "/api/research-close?" + urlencode({"date": "2021-06-07", "period": "week", "strategy": "combined",
                                                      "reported_at": "2026-12-07T16:07:28.595070Z"})
        page = http("original_api_unchanged", port, legacy)
        check("original accepted 2021 reader still returns 2045.57 USD",
              page["phase"] == "backfilled" and page["metrics"]["closing_nav"] == "2045.57")

    partial_restore = output / "partial_restore"
    partial_restore.mkdir()
    shutil.copyfile(worker_db, partial_restore / worker_db.name)
    command("checkpoint_missing_after_partial_restore", [sys.executable, "-B", HERE / "worker.py", "drain",
                                                        "--state", partial_restore, "--limit", "5",
                                                        "--through", THROUGH], expected=1,
            why="WORKER_CHECKPOINT_DB_MISSING")
    check("worker refuses a restored cursor without its checkpoint DB",
          not (partial_restore / close_db.name).exists())

    with service("reopened_portal", db=worker_db) as port:
        check("HTTP reopen returns byte-equivalent JSON at same real observation cutoff",
              api("reopen_reads_same", port, final_asof) == final)
    with service("unconfigured_portal") as port:
        check("no default route source", api("unconfigured", port, final_asof, 404) == {"error": "CLOSE_WORKER_NOT_CONFIGURED"})
    tamper = output / "changed_receipt.sqlite3"
    shutil.copyfile(worker_db, tamper)
    with sqlite3.connect(tamper) as db:
        db.execute("UPDATE worker_receipts SET body='{}' WHERE ordinal=5")
    with service("tampered_portal", db=tamper) as port:
        check("bad read digest refuses report",
              api("tampered_receipt", port, final_asof, 409) == {"error": "CLOSE_WORKER_BINDING_INVALID"})
    check("read-only HTTPs and input handling preserve all real originals plus results",
          sealed == (sha(worker_db), sha(close_db)) and all(sha(Path(path)) == value for path, value in pinned.items()))
    for path in (worker_db, close_db):
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
            check(path.name + " SQLite quick_check", db.execute("PRAGMA quick_check").fetchone()[0] == "ok")
    (output / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": assertions, "commands": commands, "requests": requests, "source_pins": pinned,
        "worker_db_sha256": sealed[0], "checkpoint_db_sha256": sealed[1], "summary": last,
        "actual_worker_receipts": Counter(entry["archive_role"] for entry in final["events"]),
    }, indent=2, ensure_ascii=False) + "\n")
    print(f"PASS {len(assertions)} checks, {len(commands)} subprocesses, {len(requests)} HTTP requests")


if __name__ == "__main__":
    if sys.argv[1] == "--crash":
        forced_pause(sys.argv[2])
    else:
        main(sys.argv[1])
