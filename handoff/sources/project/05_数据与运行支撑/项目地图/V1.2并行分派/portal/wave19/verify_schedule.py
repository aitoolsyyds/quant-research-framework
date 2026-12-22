"""Drive the bounded scheduler and read actual host, worker and receiver SQLite."""
from contextlib import closing
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave17"))
from verify_wave17 import PROJECT, ENV, mirror_worker, write


HOLIDAY = "2021-11-25T21:15:00Z"
HALF = "2021-11-26T18:15:00Z"
FRIDAY = "2021-12-03T21:15:00Z"
RESTORED = "2021-12-03T21:16:00Z"


def as_utc(value):
    return datetime.fromisoformat(value)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def sql(path, query):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.25)) as db:
        return db.execute(query).fetchall()


def verify(out):
    out.mkdir()
    native, pins = mirror_worker(out)
    state = native / "scheduled"
    host_db = state / "host.sqlite3"
    worker_db = state / "worker_state/worker.sqlite3"
    close_db = state / "worker_state/close.sqlite3"
    receive_db = state / "inbox.sqlite3"
    scheduler = native / "close_schedule.py"
    shutil.copyfile(HERE / "close_schedule.py", scheduler)
    commands = []

    def record(label, argv, code, stdout, stderr, pid=None):
        (out / (label + ".jsonl")).write_text(stdout)
        (out / (label + ".stderr")).write_text(stderr)
        commands.append({"label": label, "argv": argv, "pid": pid, "exit_code": code})
        return [json.loads(line) for line in stdout.splitlines()] if argv[2] == str(scheduler) else None

    def command(label, argv, expected=0):
        with subprocess.Popen(argv, cwd=PROJECT, env=ENV, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as child:
            out_text, err = child.communicate(timeout=32)
            result = record(label, argv, child.returncode, out_text, err, child.pid)
            assert child.returncode == expected, (label, child.returncode, out_text, err)
        return result if result is not None else json.loads(out_text)

    def invocation(start, through, *, rate=1, max_seconds=16):
        return [sys.executable, "-B", str(scheduler), "run", "--state", str(state), "--historical-start", start,
                "--through", through, "--rate", str(rate), "--max-seconds", str(max_seconds)]

    def host(label, verb):
        return command(label, [sys.executable, "-B", str(native / "close_host.py"), verb, "--state", str(state)])

    def inbox(label):
        return command(label, [sys.executable, "-B", str(native / "local_delivery.py"), "read", "--db", str(receive_db)])

    def current_weeks():
        records = {}
        for body, in sql(close_db, "SELECT body FROM observations ORDER BY sequence"):
            row = json.loads(body)
            records[row["week"]] = row
        return records

    def native_dispatches(rows):
        dispatches = [row for row in rows if row["event"] == "dispatch_due"]
        starts = [row for row in rows if row["event"] == "native_host_started"]
        stops = [row for row in rows if row["event"] == "native_host_exit"]
        assert len(dispatches) == len(starts) == len(stops)
        assert {row["native_pid"] for row in starts} == {row["native_pid"] for row in stops}
        assert all(as_utc(row["clock_utc"]) >= as_utc(row["due_utc"]) for row in dispatches)
        return dispatches, stops

    plan = command("real_calendar_read", [sys.executable, "-B", str(scheduler), "calendar"])[0]
    checks = plan["checkpoints"]
    assert [row["market_event"] for row in checks] == ["holiday_audit", "close_deadline", "after_deadline",
                                                        "close_deadline", "archive_recheck"]
    assert checks[0]["market_date"] == "2021-11-25" and checks[0]["close_utc"] is None
    assert checks[1]["close_utc"] == "2021-11-26T18:00:00Z" and checks[1]["close_type"] == "early"
    assert checks[1]["is_week_final_session"] and checks[1]["due_melbourne"] == "2021-11-27T05:15:00+11:00"
    assert checks[3]["close_type"] == "regular" and checks[3]["due_nyse"] == "2021-12-03T16:15:00-05:00"
    assert checks[3]["due_melbourne"] == "2021-12-04T08:15:00+11:00" and checks[3]["is_week_final_session"]

    future = invocation("2026-12-08T05:00:00+11:00", "2026-12-08T05:01:00+11:00")
    rejected = command("reject_outside_approved_historical_scope", future, expected=1)
    assert rejected[-1]["reason"] == "ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED" and not state.exists()
    before = command("one_microsecond_before_first_due", invocation("2021-11-25T21:14:58Z",
                                                                    "2021-11-25T21:14:59.999999Z"))
    assert native_dispatches(before)[0] == [] and not worker_db.exists()

    argv = invocation("2021-11-25T21:14:55Z", HOLIDAY)
    env = {**ENV, "PYTHONUNBUFFERED": "1"}
    logfile = out / "holiday_tick.live"
    with logfile.open("w") as handle, (out/"holiday_tick.live.stderr").open("w") as err:
        with subprocess.Popen(argv, cwd=PROJECT, env=env, stdout=handle, stderr=err, text=True) as process:
            deadline = time.monotonic() + 8
            while "waiting" not in logfile.read_text():
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.03)
            assert not worker_db.exists()
            second = command("parallel_scheduler_refused_while_waiting", argv, expected=2)
            assert second[-1]["reason"] == "SCHEDULE_INSTANCE_ALREADY_RUNNING"
            assert process.wait(timeout=18) == 0
        holiday = record("native_holiday_due_replay", argv, process.returncode, logfile.read_text(),
                         (out/"holiday_tick.live.stderr").read_text(), process.pid)
    assert holiday[-1]["status"] == "cutoff_reached"
    first, exits = native_dispatches(holiday)
    assert len(first) == 1 and first[0]["market_event"] == "holiday_audit" and exits[0]["exit_code"] == 0
    assert any(as_utc(row["clock_utc"]) < as_utc(row["next_due"]) for row in holiday if row["event"] == "waiting")
    early = current_weeks()["2021-11-22"]
    assert early["weekly"]["status"] == "pending_close" and early["weekly"]["holidays"] == [
        {"date":"2021-11-25","reason":"Thanksgiving Day"}]
    assert "2021-11-25" not in [row["key"] for row in early["sessions"]]
    initial_inbox = inbox("read_after_holiday")
    assert len(initial_inbox["messages"]) == 21 and initial_inbox["pending"] == 0

    half = invocation("2021-11-26T18:14:58Z", HALF, rate=4)
    trace = out/"interrupt_half_day.live"
    receiver = None
    with trace.open("w") as handle, (out/"interrupt_half_day.live.stderr").open("w") as err:
        with subprocess.Popen(half, cwd=PROJECT, env=env, stdout=handle, stderr=err, text=True) as sched:
            cutoff = time.monotonic() + 10
            while time.monotonic() < cutoff:
                if host_db.exists():
                    try:
                        last = sql(host_db, "SELECT through,host_pid,phase,child_pid,status FROM invocations ORDER BY id DESC LIMIT 1")[0]
                    except sqlite3.OperationalError:
                        continue
                    if (last[0], last[2], last[4]) == ("2021-11-26T18:15:00.000000Z", "receiver", "running"):
                        native_pid, receiver = last[1], last[3]
                        started = [json.loads(line) for line in trace.read_text().splitlines() if line.startswith("{")]
                        assert any(row.get("native_pid") == native_pid for row in started)
                        os.kill(native_pid, signal.SIGKILL)
                        break
                assert sched.poll() is None, trace.read_text()
                time.sleep(0.004)
            assert receiver, "Failed to stop the owned host after worker/staging commit"
            assert sched.wait(timeout=8) == 2
        killed = record("half_day_native_host_sigkill", half, sched.returncode, trace.read_text(),
                        (out/"interrupt_half_day.live.stderr").read_text(), sched.pid)
    dispatched, cuts = native_dispatches(killed)
    assert dispatched[0]["close_type"] == "early" and cuts[0]["exit_code"] == -signal.SIGKILL
    assert sql(worker_db, "SELECT event_key FROM worker_receipts ORDER BY ordinal") == [
        ("thanksgiving-non-trading",), ("half-day-price-overdue",)]
    delayed = current_weeks()["2021-11-22"]["weekly"]
    assert delayed["status"] == "receipt_delayed" and "closing_nav" not in delayed
    waiting = host("native_pid_after_interrupt", "pid")
    if waiting["lease_active"]:
        assert waiting["active_host_pid"] is None and waiting["active_child_pid"] == receiver
        busy = command("scheduler_when_orphan_receiver_holds_lease", half, expected=2)
        assert busy[-1]["reason"] == "SCHEDULE_NATIVE_HOST_BUSY"
    parent_deadline = time.monotonic() + 17
    while time.monotonic() < parent_deadline:
        current = subprocess.run(["ps", "-o", "stat=", "-p", str(receiver)], capture_output=True, text=True)
        if current.returncode != 0 or current.stdout.strip().startswith("Z"):
            break
        time.sleep(0.2)
    assert host("native_host_reopen_ready", "check")["status"] == "interrupted"
    hashes_before = {p:digest(p) for p in (worker_db, close_db)}
    recovery = command("resume_same_half_day_cutoff", half)
    assert native_dispatches(recovery)[0][0]["verb"] == "restart"
    assert all(digest(p) == value for p,value in hashes_before.items())
    resumed = inbox("read_after_restart")
    assert resumed["messages"][:21] == initial_inbox["messages"] and resumed["pending"] == 0

    week_run = command("regular_and_week_deadlines", invocation("2021-11-29T21:15:54Z", FRIDAY, rate=86400))
    dispatch, stops = native_dispatches(week_run)
    assert [x["key"] for x in dispatch] == ["following-monday-missing-anchor","following-full-week-overdue"]
    assert all(x["exit_code"] == 0 for x in stops)
    incomplete = current_weeks()
    assert incomplete["2021-11-29"]["weekly"]["status"] == "receipt_delayed"
    assert incomplete["2021-11-29"]["weekly"]["missing_sessions"] == ["2021-11-29"]
    last_before = inbox("read_before_archive_recheck")
    assert len(last_before["messages"]) == 29
    wall_before = digest(close_db)
    just_before = command("one_microsecond_before_archive_release",
                          invocation("2021-12-03T21:15:55Z", "2021-12-03T21:15:59.999999Z", rate=16))
    assert native_dispatches(just_before)[0] == [] and digest(close_db) == wall_before
    archive = command("late_archive_arrives_at_next_tick",
                      invocation("2021-12-03T21:15:55Z", RESTORED, rate=8))
    dispatch, stops = native_dispatches(archive)
    assert dispatch[0]["market_event"] == "archive_recheck" and stops[0]["exit_code"] == 0
    after = current_weeks()
    assert sum(len(week["sessions"]) for week in after.values()) == 24 and len(after) == 5
    assert all(week["weekly"]["status"] == "ready" and all(day["status"] == "ready" for day in week["sessions"])
               for week in after.values())
    navs = [after[key]["weekly"]["closing_nav"] for key in ("2021-11-22","2021-11-29")]
    assert navs == ["987.98","964.33"]
    delivered = inbox("final_receiver_native_read")
    assert delivered["pending"] == 0 and len(delivered["messages"]) == 33
    assert delivered["messages"][:29] == last_before["messages"]
    assert len({row["receipt"]["event_id"] for row in delivered["messages"]}) == 33
    assert sql(close_db, "SELECT COUNT(*) FROM inbox") == [(0,)]
    assert delivered["batch"]["stream"]["04_report_id"] == plan["manifest"]["04_report_id"]
    assert all(row["receipt"]["channel"] == "portal_local_inbox" for row in delivered["messages"])

    stable = {p:digest(p) for p in (receive_db, close_db, worker_db, host_db)}
    again = command("exact_reopen_without_new_work", invocation("2021-12-03T21:15:55Z", RESTORED, rate=8))
    assert again[-1]["status"] == "plan_completed" and native_dispatches(again)[0] == []
    assert all(digest(p)==value for p,value in stable.items())
    closed = host("no_native_pid_after_bounded_exit", "pid")
    assert not closed["lease_active"] and closed["active_host_pid"] is None and closed["active_child_pid"] is None
    assert all(digest(Path(path))==value for path,value in pins.items())

    write(out/"wmt_weeks.json",after)
    write(out/"receipt.json", {
        "status": "PASS", "commands":commands, "calendar":plan,
        "child_exits": [row for label in commands if label["argv"][2] == str(scheduler)
                         for row in (json.loads(line) for line in (out/(label["label"]+".jsonl")).read_text().splitlines())
                         if row["event"] == "native_host_exit"],
        "worker_receipts": [json.loads(body) for body, in sql(worker_db,"SELECT body FROM worker_receipts ORDER BY ordinal")],
        "inbox": {"unique":33,"before_archive":29,"pending":0,"external":0,"report_id":delivered["batch"]["stream"]["04_report_id"]},
        "ready_days":24,"ready_weeks":5,"navs":navs,
        "owner_scope_sha256":pins, "unchanged_after_reopen":{str(p):value for p,value in stable.items()},
    })


if __name__ == "__main__":
    out = Path(sys.argv[1]).resolve()
    assert out.parent == HERE
    verify(out)
