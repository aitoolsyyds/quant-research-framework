"""Verify the foreground host with native process ownership and durable historical checkpoints."""
from contextlib import closing
from hashlib import sha256
import json
import pathlib
import os
import selectors
import shlex
import signal
import sqlite3
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
HOST = HERE / "close_host.py"
WAVE12 = HERE.parent / "wave12"
WAVE14 = HERE.parent / "wave14"
HOLIDAY = "2021-11-25T21:15:00Z"
SECOND_WEEK = "2021-12-03T21:15:00Z"
READY = "2021-12-03T21:16:00Z"


def file_sha(path):
    return sha256(path.read_bytes()).hexdigest()


def rows(path, sql):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(sql).fetchall()


def reports(path):
    result = {}
    for body, in rows(path, "SELECT body FROM observations ORDER BY sequence"):
        state = json.loads(body)
        result[state["week"]] = state
    return result


def pause(state):
    from close_host import run_host

    def hold(pid):
        print(f"HOST_SYNC_COMMITTED_RECEIVER_LIVE_BEFORE_RELAY {pid}", flush=True)
        signal.pause()

    run_host(pathlib.Path(state), {"through": SECOND_WEEK, "worker_limit": 3,
                                  "delivery_limit": 48, "receiver_seconds": 8}, before_relay=hold)
    raise RuntimeError("expected actual host process termination")


def read_line(process):
    with selectors.DefaultSelector() as select:
        select.register(process.stdout, selectors.EVENT_READ)
        if not select.select(timeout=12):
            raise ValueError("Host did not reach local receiver startup")
        return process.stdout.readline().strip()


def main(name):
    output = (HERE / name).resolve()
    assert output.parent == HERE
    output.mkdir()
    state = output / "host_state"
    sender_db = state / "worker_state/close.sqlite3"
    worker_db = state / "worker_state/worker.sqlite3"
    inbox_db = state / "inbox.sqlite3"
    host_db = state / "host.sqlite3"
    originals = {
        str(path): file_sha(path)
        for path in (WAVE12 / "canonical_state/worker.sqlite3", WAVE12 / "canonical_state/close.sqlite3",
                     WAVE12 / "worker_status.py", WAVE12 / "worker.py", WAVE14 / "local_delivery.py",
                     WAVE14 / "worker_outbox.py", WAVE14 / "calendar_adapter.py")
    }
    checks, commands = [], []

    def check(label, condition):
        assert condition, label
        checks.append(label)

    def run(label, action, *arguments, status=0, reason=None, target=state):
        args = [sys.executable, "-B", str(HOST), action, "--state", str(target), *arguments]
        process = subprocess.run(args, cwd=PROJECT, text=True, capture_output=True, timeout=20)
        (output / (label + ".log")).write_text(process.stdout + process.stderr)
        commands.append({"label": label, "command": shlex.join(args), "cwd": str(PROJECT), "exit": process.returncode})
        check(label + " native exit", process.returncode == status)
        if reason is not None:
            check(label + " exact refusal/retry reason", reason in process.stderr)
        return json.loads(process.stdout) if status == 0 else None

    for filename in ("worker.py", "calendar_adapter.py", "local_delivery.py", "worker_outbox.py"):
        check(filename + " unchanged accepted implementation used in isolated host",
              file_sha(HERE / filename) == file_sha(WAVE14 / filename))
    empty = run("before_any_host_check", "check")
    check("health reads uninitialized without writing any state", empty["status"] == "uninitialized" and not state.exists())
    run("refuse_current_production_date", "run-once", "--through", "2026-12-08T21:30:00Z", status=1,
        reason="ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED", target=output / "outside_history")
    check("future calendar refusal invoked neither worker nor receiver",
          not (output / "outside_history/worker_state").exists() and not (output / "outside_history/inbox.sqlite3").exists())

    first = run("normal_host_thanksgiving", "run-once", "--through", HOLIDAY, "--worker-limit", "1")
    before = reports(sender_db)
    thanksgiving = before["2021-11-22"]
    check("actual Thanksgiving run excludes closed Thursday while Friday remains pending",
          first["worker"]["completed_now"] == ["thanksgiving-non-trading"] and
          thanksgiving["weekly"]["holidays"] == [{"date": "2021-11-25", "reason": "Thanksgiving Day"}]
          and all(row["key"] != "2021-11-25" for row in thanksgiving["sessions"]) and
          thanksgiving["weekly"]["status"] == "pending_close")
    check("first host invocation exits after 21 durable same-machine receipts",
          first["relay"]["new_persisted"] == first["inbox"]["received"] == 21 and first["inbox"]["pending"] == 0)
    prior_receipts = set(rows(inbox_db, "SELECT event_id,delivered_at,body,digest FROM inbox"))
    check("check is completed and pid inactive after successful bounded holiday host",
          run("holiday_host_completed_check", "check")["status"] == "completed" and
          run("holiday_host_idle_pid", "pid")["active_host_pid"] is None)

    args = [sys.executable, "-B", str(pathlib.Path(__file__).resolve()), "--pause-host", str(state)]
    with (output / "forced_parent.stderr").open("w") as err:
        child = subprocess.Popen(args, cwd=PROJECT, stdout=subprocess.PIPE, stderr=err, text=True)
        try:
            handshake = read_line(child)
            (output / "forced_parent.stdout").write_text(handshake + "\n")
            token = "HOST_SYNC_COMMITTED_RECEIVER_LIVE_BEFORE_RELAY "
            check("native host reached local receiver after worker and sync commits", handshake.startswith(token))
            receiver_pid = int(handshake.removeprefix(token))
            current = run("host_health_before_interruption", "check")
            pid_map = run("host_pid_before_interruption", "pid")
            check("health and PID both identify real host and its real receiver",
                  current["status"] == pid_map["status"] == "running" and
                  pid_map["active_host_pid"] == child.pid and pid_map["active_child_pid"] == receiver_pid)
            run("second_host_same_lease_refused", "run-once", "--through", SECOND_WEEK, status=2,
                reason="HOST_INSTANCE_OR_CHILD_ALREADY_RUNNING")
            after_missed = reports(sender_db)
            fri = after_missed["2021-11-22"]
            mon = after_missed["2021-11-29"]
            check("missed trigger was applied in order before next full week, with earlier close and missing anchor verified",
                  fri["weekly"]["status"] == "receipt_delayed" and
                  fri["weekly"]["last_session_close_at_utc"] == "2021-11-26T18:00:00Z" and
                  mon["weekly"]["status"] == "receipt_delayed" and
                  mon["weekly"]["opening_anchor"] == "2021-11-26" and
                  mon["weekly"]["missing_sessions"] == ["2021-11-29"] and
                  "closing_nav" not in fri["weekly"] and "closing_nav" not in mon["weekly"])
            check("missed Friday and Monday plus next Friday all have worker receipts before parent kill",
                  rows(worker_db, "SELECT event_key FROM worker_receipts ORDER BY ordinal") ==
                  [("thanksgiving-non-trading",), ("half-day-price-overdue",),
                   ("following-monday-missing-anchor",), ("following-full-week-overdue",)])
            check("sender source remained separate and recipient still only has first 21 while no relay",
                  rows(sender_db, "SELECT COUNT(*) FROM inbox") == [(0,)] and
                  set(rows(inbox_db, "SELECT event_id,delivered_at,body,digest FROM inbox")) == prior_receipts)
            before_retry = file_sha(sender_db), file_sha(worker_db)
        finally:
            child.kill()
            code = child.wait(timeout=8)
            child.stdout.close()
            commands.append({"label": "killed_foreground_host", "command": shlex.join(args), "pid": child.pid,
                             "exit": code, "owned_receiver_pid": receiver_pid, "termination": "native SIGKILL"})
    check("actual foreground host process killed by SIGKILL", code == -signal.SIGKILL)
    held = run("pid_with_orphan_loopback_receiver", "pid")
    check("remaining bounded receiver retains lease; dead host PID is not reported alive",
          held["status"] == "child_finishing" and held["active_host_pid"] is None
          and held["active_child_pid"] == receiver_pid and held["lease_active"])
    run("restart_refused_while_old_child_finishing", "restart", status=2, reason="HOST_INSTANCE_OR_CHILD_ALREADY_RUNNING")

    wait_until = time.monotonic() + 12
    while True:
        with (state / "host.lock").open("rb") as lease:
            try:
                import fcntl
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= wait_until:
                    raise RuntimeError("bounded receiver did not release host lease")
        time.sleep(0.2)
    interrupted = run("health_after_child_lifetime_elapsed", "check")
    check("bounded receiver exited on its own and health recognizes recovery is needed",
          interrupted["status"] == "interrupted" and not interrupted["lease_active"]
          and interrupted["active_host_pid"] is None and interrupted["active_child_pid"] is None)
    repaired = run("normal_restart_same_historical_cutoff", "restart")
    check("restart reconciles already committed worker events without writing worker DB or close DB again",
          repaired["worker"]["attempted"] == 0 and len(repaired["worker"]["already_completed"]) == 4
          and before_retry == (file_sha(sender_db), file_sha(worker_db))
          and repaired["through"] == "2021-12-03T21:15:00.000000Z")
    check("restart sends only missed notices for already staged events, preserving first receipts",
          repaired["inbox"]["received"] == 29 and repaired["relay"]["new_persisted"] == 8
          and prior_receipts.issubset(rows(inbox_db, "SELECT event_id,delivered_at,body,digest FROM inbox")))
    status_rows = rows(host_db, "SELECT mode,status FROM invocations ORDER BY id")
    check("invocation history records interrupted host and successful restart",
          status_rows == [("run-once", "completed"), ("run-once", "interrupted"), ("restart", "completed")])

    final = run("next_invocation_restores_archive_data", "run-once", "--through", READY, "--worker-limit", "8")
    overview = reports(sender_db)
    check("real next replay invocation completes all five weeks and 24 daily rows",
          final["worker"]["completed_now"] == ["historical-archive-restored"]
          and len(overview) == 5 and all(row["weekly"]["status"] == "ready" for row in overview.values())
          and sum(s["status"] == "ready" for week in overview.values() for s in week["sessions"]) == 24
          and overview["2021-11-22"]["weekly"]["closing_nav"] == "987.98"
          and overview["2021-11-29"]["weekly"]["closing_nav"] == "964.33")
    check("local receipts now total 33; original sender inbox remains empty",
          final["inbox"]["received"] == 33 and final["inbox"]["pending"] == 0
          and final["inbox"]["external_delivered"] == 0
          and rows(sender_db, "SELECT COUNT(*) FROM inbox") == [(0,)])
    stable = {str(path): file_sha(path) for path in (worker_db, sender_db, inbox_db)}
    duplicate = run("repeat_same_normal_entrypoint", "run-once", "--through", READY)
    check("repeated normal entrypoint converges without writes to worker/outbox or local inbox",
          duplicate["relay"]["new_persisted"] == duplicate["worker"]["attempted"] == 0
          and all(file_sha(pathlib.Path(path)) == sha for path, sha in stable.items()))
    health = run("final_check_foreground_complete", "check")
    counts = rows(inbox_db, "SELECT COUNT(*),COUNT(DISTINCT event_id) FROM inbox")[0]
    check("final health complete, lease free, local unique receipt count 33",
          health["status"] == "completed" and not health["lease_active"] and counts == (33, 33))
    check("all canonical worker/recipient inputs remain byte-identical",
          all(file_sha(pathlib.Path(path)) == sha for path, sha in originals.items()))
    for path in (host_db, worker_db, sender_db, inbox_db):
        check(path.name + " quick_check", rows(path, "PRAGMA quick_check") == [("ok",)])
    (output / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": checks, "commands": commands, "unchanged_base_inputs": originals,
        "stable_runtime_sha": stable, "host_ledger_sha256": file_sha(host_db), "local_inbox_progress": [21, 29, 33],
        "recovered_host_key": repaired["invocation"], "host_status": health,
    }, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS {len(checks)} checks, {len(commands)} foreground process calls, 21 -> 29 -> 33 local receipts")


if __name__ == "__main__":
    if sys.argv[1] == "--pause-host":
        pause(sys.argv[2])
    else:
        main(sys.argv[1])
