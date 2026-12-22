"""Run the authorized NYSE history plan once under an accelerated foreground clock."""
import argparse
from datetime import datetime, time, timedelta
import fcntl
import json
from math import isfinite
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from time import monotonic, sleep
from zoneinfo import ZoneInfo

import close_host
from calendar_adapter import calendar, digest
from run_due import GRACE
from worker import load_plan
from worker_status import clock, view


PLAN_SHA256 = "d7d5b66f993da8560f96c44e54396541069f09149f9dafb00b15cd891f5ed052"
MELBOURNE = ZoneInfo("Australia/Melbourne")


def approved_schedule():
    if digest(close_host.PLAN) != PLAN_SHA256:
        raise ValueError("SCHEDULE_REQUIRES_APPROVED_HISTORICAL_PLAN")
    plan, manifest = load_plan(close_host.PLAN)
    dated = calendar()
    authority, trading = dated["authority"], dated["trading_with_anchors"]
    final_days = {week["sessions"][-1]["date"] for week in dated["weeks"]}
    rows = []
    for item in plan["events"]:
        due_utc = clock(item["scheduled_market_at"])
        due = datetime.fromisoformat(due_utc)
        ny = due.astimezone(close_host.NY)
        day = ny.date().isoformat()
        session = trading.get(day)
        if session is None:
            if day not in authority["holidays"]:
                raise ValueError("SCHEDULE_CHECKPOINT_OUTSIDE_NYSE_SESSIONS")
            nominal = datetime.combine(ny.date(), time.fromisoformat(authority["normal_close"]), close_host.NY)
            if due != nominal + GRACE:
                raise ValueError("SCHEDULE_HOLIDAY_AUDIT_TIME_MISMATCH")
            event = "holiday_audit"
        else:
            deadline = datetime.fromisoformat(session["close_at"]) + GRACE
            if due < deadline:
                raise ValueError("SCHEDULE_BEFORE_NYSE_CLOSE_DEADLINE")
            event = "archive_recheck" if item["archive"] == "close_bundle.json" else (
                "close_deadline" if due == deadline else "after_deadline")
        rows.append({"key": item["key"], "due_utc": due_utc, "due_nyse": ny.isoformat(),
                     "due_melbourne": due.astimezone(MELBOURNE).isoformat(), "market_date": day,
                     "market_event": event, "close_type": session["close_type"] if session else None,
                     "close_utc": session["close_at"] if session else None,
                     "is_week_final_session": day in final_days, "archive": item["archive"]})
    return manifest, rows


def output(event, **details):
    print(json.dumps({"event": event, "schedule_pid": os.getpid(), "wall_utc": close_host.now(), **details},
                     ensure_ascii=False), flush=True)


def worker_cursor(state, manifest, schedule):
    path = state / "worker_state/worker.sqlite3"
    if not path.exists():
        return 0
    current = view(path, close_host.now())
    expected = [(row["key"], row["due_utc"]) for row in schedule[:current["completed"]]]
    actual = [(row["key"], row["scheduled_market_at"]) for row in current["events"]]
    if current["worker"] != manifest or actual != expected:
        raise ValueError("SCHEDULE_WORKER_PREFIX_MISMATCH")
    return current["completed"]


def killed_worker(host):
    if host["status"] != "failed" or host["lease_active"]:
        return None
    last = host["last_invocation"]
    result = last["result"]
    if (result and result.get("error") == "WORKER_FAILED_EXIT_-9"
            and result["invocation"] == last["id"] and result["through"] == last["through"]):
        return last
    return None


def host_action(state, lease, verb, due):
    command = [sys.executable, "-B", str(close_host.HERE / "close_host.py"), verb, "--state", str(state)]
    if verb == "run-once":
        command += ["--through", due, "--worker-limit", "1"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                          pass_fds=(lease.fileno(),)) as child:
        output("native_host_started", native_pid=child.pid, argv=command, through=due)
        try:
            stdout, stderr = child.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            child.kill()
            stdout, stderr = child.communicate(timeout=3)
            output("native_host_exit", native_pid=child.pid, exit_code=child.returncode, timed_out=True,
                   stderr=stderr)
            raise close_host.HostFailure("SCHEDULE_NATIVE_HOST_TIMED_OUT", retryable=True) from None
    output("native_host_exit", native_pid=child.pid, exit_code=child.returncode, stderr=stderr)
    if child.returncode != 0:
        interrupted = killed_worker(close_host.inspect(state)) if child.returncode == 1 else None
        if interrupted and (interrupted["host_pid"], interrupted["through"]) == (child.pid, due):
            output("worker_restart_pending", through=due, native_pid=child.pid,
                   reason=interrupted["result"]["error"])
            return
        raise close_host.HostFailure("SCHEDULE_NATIVE_HOST_FAILED", retryable=True)
    result = json.loads(stdout)
    if result["through"] != due or result.get("inbox", {}).get("external_delivered", 0) != 0:
        raise ValueError("SCHEDULE_NATIVE_HOST_RESULT_MISMATCH")
    output("checkpoint_readback", through=due, result=result)


def run(args, manifest, schedule):
    start = datetime.fromisoformat(close_host.cutoff_in_scope(args.historical_start))
    end = datetime.fromisoformat(close_host.cutoff_in_scope(args.through))
    if end < start or not isfinite(args.rate) or not 1 <= args.rate <= 86400:
        raise ValueError("INVALID_SCHEDULE_CLOCK_RANGE_OR_RATE")
    state = close_host.scope(args.state)
    if not 0.1 <= args.max_seconds <= 45 or not 1 <= args.max_invocations <= 12:
        raise ValueError("INVALID_FOREGROUND_SCHEDULE_LIMIT")
    state.mkdir(exist_ok=True)
    lock = close_host.state_file(state, "schedule.lock")
    timeline = {row["due_utc"]: index for index, row in enumerate(schedule)}
    with lock.open("a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise close_host.HostFailure("SCHEDULE_INSTANCE_ALREADY_RUNNING", retryable=True) from None
        launched_at = monotonic()
        runs = 0
        output("scheduler_started", clock_basis="accelerated_host_monotonic",
               historical_start=clock(start.isoformat()), through=clock(end.isoformat()),
               historical_seconds_per_wall_second=args.rate, max_wait_seconds=args.max_seconds)
        while True:
            host = close_host.inspect(state)
            if host["lease_active"]:
                raise close_host.HostFailure("SCHEDULE_NATIVE_HOST_BUSY", retryable=True)
            last = host.get("last_invocation")
            completed = worker_cursor(state, manifest, schedule)
            pending = host["status"] == "interrupted" or (
                host["status"] == "failed" and (last["phase"] == "recoverable" or killed_worker(host))) or (
                host["status"] == "completed" and last["result"]["more_work_due"])
            if (pending and host["status"] == "completed"
                    and timeline.get(last["through"], -1) > completed
                    and last["result"]["worker"]["remaining_due"]):
                # A bounded host run can stop before its requested cutoff. Continue
                # from the durable worker prefix at the next approved checkpoint.
                pending = False
            if host["status"] == "failed" and not pending:
                raise ValueError("SCHEDULE_NATIVE_HOST_REQUIRES_REPAIR")
            if pending:
                due_key = last["through"]
                if timeline.get(due_key) not in (completed - 1, completed):
                    raise ValueError("SCHEDULE_CANNOT_RESUME_UNBOUND_CUTOFF")
                verb = "restart"
            elif completed < len(schedule):
                due_key, verb = schedule[completed]["due_utc"], "run-once"
            else:
                output("scheduler_finished", status="plan_completed", invocations=runs, completed=completed)
                return
            due = datetime.fromisoformat(due_key)
            remaining = args.max_seconds - (monotonic() - launched_at)
            if due > end or remaining <= 0 or runs >= args.max_invocations:
                reason = "cutoff_reached" if due > end else "bounded_exit"
                output("scheduler_finished", status=reason, invocations=runs, completed=completed, next_due=due_key)
                return
            elapsed = monotonic() - launched_at
            replay_now = min(end, start + timedelta(seconds=elapsed * args.rate))
            if replay_now < due:
                output("waiting", next_due=due_key, clock_utc=clock(replay_now.isoformat()))
                sleep(min(remaining, (due - replay_now).total_seconds() / args.rate))
                continue
            output("dispatch_due", **schedule[timeline[due_key]], clock_utc=clock(replay_now.isoformat()), verb=verb)
            host_action(state, lease, verb, due_key)
            runs += 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_subparsers(dest="operation", required=True)
    operations.add_parser("calendar")
    runner = operations.add_parser("run")
    runner.add_argument("--state", required=True, type=Path)
    runner.add_argument("--historical-start", required=True)
    runner.add_argument("--through", required=True)
    runner.add_argument("--rate", required=True, type=float, help="Historical seconds per real monotonic second")
    runner.add_argument("--max-seconds", type=float, default=12, help="Wall-clock budget to start native work")
    runner.add_argument("--max-invocations", type=int, default=5)
    args = parser.parse_args()
    try:
        manifest, schedule = approved_schedule()
        if args.operation == "calendar":
            output("calendar", manifest=manifest, checkpoints=schedule)
        else:
            run(args, manifest, schedule)
    except (OSError, TypeError, KeyError, ValueError, sqlite3.Error) as error:
        output("scheduler_rejected", reason=str(error))
        raise SystemExit(2 if getattr(error, "retryable", False) else 1) from error


if __name__ == "__main__":
    main()
