"""Foreground host for the bounded historical close worker and local inbox receiver."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import selectors
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
WAVE12 = HERE.parent / "wave12"
sys.path.insert(0, str(WAVE12))
from worker_status import clock

PLAN = HERE / "historical_plan.json"
CALENDAR = HERE.parent / "wave11/calendar_authority.json"
WORKER = HERE / "worker.py"
DELIVERY = HERE / "local_delivery.py"
NY = ZoneInfo("America/New_York")
DDL = """CREATE TABLE IF NOT EXISTS invocations (
    id INTEGER PRIMARY KEY, mode TEXT NOT NULL, host_pid INTEGER NOT NULL, host_identity TEXT NOT NULL,
    through TEXT NOT NULL, worker_limit INTEGER NOT NULL, delivery_limit INTEGER NOT NULL, receiver_seconds INTEGER NOT NULL,
    started_at TEXT NOT NULL, ended_at TEXT, status TEXT NOT NULL, phase TEXT NOT NULL,
    child_pid INTEGER, child_identity TEXT, result TEXT
)"""


class HostFailure(ValueError):
    def __init__(self, reason, retryable=False):
        super().__init__(reason)
        self.retryable = retryable


def now():
    return clock(datetime.now(timezone.utc).isoformat())


def scope(path):
    resolved = path.resolve()
    if resolved == HERE or not resolved.is_relative_to(HERE):
        raise HostFailure("HOST_STATE_MUST_BE_IN_WAVE15")
    return resolved


def state_file(state, name):
    path = state / name
    if path.is_symlink() or path.exists() and (not path.is_file() or path.stat().st_nlink != 1):
        raise HostFailure("HOST_STATE_FILE_MUST_HAVE_SINGLE_LOCAL_OWNER")
    return path


def identity(pid):
    if pid is None:
        return None
    process = subprocess.run(["ps", "-o", "lstart=", "-o", "stat=", "-p", str(pid)],
                             capture_output=True, text=True, timeout=3)
    answer = process.stdout.strip().rsplit(maxsplit=1)
    return answer[0] if process.returncode == 0 and len(answer) == 2 and not answer[1].startswith("Z") else None


def last_row(db):
    row = db.execute("SELECT * FROM invocations ORDER BY id DESC LIMIT 1").fetchone()
    if row is None:
        return None
    result = dict(row)
    if result["result"] is not None:
        result["result"] = json.loads(result["result"])
    return result


def inspect(state):
    state = scope(state)
    lock, ledger = state_file(state, "host.lock"), state_file(state, "host.sqlite3")
    if not lock.is_file():
        return {"status": "uninitialized", "lease_active": False, "active_host_pid": None, "active_child_pid": None}
    with lock.open("rb") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            held = False
        except BlockingIOError:
            held = True
        last = None
        if ledger.is_file():
            with closing(sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
                db.row_factory = sqlite3.Row
                try:
                    last = last_row(db)
                except sqlite3.OperationalError:
                    if not held:
                        raise
        host = last["host_pid"] if last and held and identity(last["host_pid"]) == last["host_identity"] else None
        child = (last["child_pid"] if last and held and last["child_pid"] and
                 identity(last["child_pid"]) == last["child_identity"] and last["child_identity"] is not None else None)
        if held:
            status = "running" if host else "child_finishing" if child else "lease_held"
        elif last:
            status = "interrupted" if last["status"] == "running" else last["status"]
        else:
            status = "uninitialized"
        return {"status": status, "lease_active": held, "active_host_pid": host, "active_child_pid": child,
                "last_invocation": last}


def environment():
    return {**os.environ, "PYTHONPATH": str(WAVE12)}


def terminate(process):
    if process.poll() is None:
        process.terminate()
    try:
        return process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        return process.wait(timeout=3)


def cutoff_in_scope(value):
    cut = clock(value)
    day = datetime.fromisoformat(cut).astimezone(NY).date().isoformat()
    active = json.loads(CALENDAR.read_bytes())
    if not active["start"] <= day <= active["end"] or cut > now():
        raise HostFailure("ONLY_VERIFIED_HISTORICAL_CUTOFF_ALLOWED")
    return cut


def run_host(state, parameters=None, *, restart=False, before_relay=None):
    state = scope(state)
    state.mkdir(exist_ok=True)
    lease_path, database = state_file(state, "host.lock"), state_file(state, "host.sqlite3")
    with lease_path.open("a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise HostFailure("HOST_INSTANCE_OR_CHILD_ALREADY_RUNNING", retryable=True) from None
        with closing(sqlite3.connect(database, timeout=3)) as host_db:
            host_db.row_factory = sqlite3.Row
            with host_db:
                host_db.execute(DDL)
            prior = last_row(host_db)
            if restart:
                if prior is None:
                    raise HostFailure("NO_PRIOR_HOST_INVOCATION")
                parameters = {key: prior[key] for key in ("through", "worker_limit", "delivery_limit", "receiver_seconds")}
            if not parameters:
                raise HostFailure("MISSING_HISTORICAL_HOST_PARAMETERS")
            through = cutoff_in_scope(parameters["through"])
            limit, batch, seconds = (parameters[key] for key in ("worker_limit", "delivery_limit", "receiver_seconds"))
            if not (1 <= limit <= 20 and 1 <= batch <= 64 and 2 <= seconds <= 45):
                raise HostFailure("HOST_RUN_LIMIT_INVALID")
            with host_db:
                host_db.execute("""UPDATE invocations SET status='interrupted', ended_at=?
                                   WHERE status='running'""", (now(),))
                invocation = host_db.execute(
                    """INSERT INTO invocations(mode,host_pid,host_identity,through,worker_limit,delivery_limit,
                       receiver_seconds,started_at,status,phase) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    ("restart" if restart else "run-once", os.getpid(), identity(os.getpid()), through,
                     limit, batch, seconds, now(), "running", "prepare"),
                ).lastrowid

            def phase(name, process=None):
                with host_db:
                    host_db.execute("UPDATE invocations SET phase=?,child_pid=?,child_identity=? WHERE id=?",
                                    (name, process.pid if process else None,
                                     identity(process.pid) if process else None, invocation))

            def start(name, args, *, stderr):
                argv = [sys.executable, "-B", *map(str, args)]
                process = subprocess.Popen(argv, cwd=HERE, env=environment(), stdout=subprocess.PIPE,
                                           stderr=stderr, text=True, pass_fds=(lease.fileno(),))
                try:
                    phase(name, process)
                except BaseException:
                    terminate(process)
                    process.stdout.close()
                    if process.stderr is not None:
                        process.stderr.close()
                    raise
                return process

            def command(name, *args, timeout=20, track=True):
                if track:
                    child = start(name, args, stderr=subprocess.PIPE)
                else:
                    child = subprocess.Popen([sys.executable, "-B", *map(str, args)], cwd=HERE, env=environment(),
                                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                             pass_fds=(lease.fileno(),))
                try:
                    out, err = child.communicate(timeout=timeout)
                except subprocess.TimeoutExpired as error:
                    terminate(child)
                    child.communicate()
                    raise HostFailure(f"{name.upper()}_TIMED_OUT", retryable=True) from error
                state_file(state, f"{invocation:03d}-{name}.log").write_text(out + err)
                if child.returncode:
                    raise HostFailure(f"{name.upper()}_FAILED_EXIT_{child.returncode}", retryable=child.returncode == 2)
                return json.loads(out)

            def finish(status, marker, result):
                with host_db:
                    host_db.execute("""UPDATE invocations SET status=?,phase=?,ended_at=?,child_pid=NULL,
                                       child_identity=NULL,result=? WHERE id=?""",
                                    (status, marker, now(), json.dumps(result, ensure_ascii=False), invocation))

            worker_state, inbox_db = state / "worker_state", state / "inbox.sqlite3"
            result = {"invocation": invocation, "through": through}
            try:
                work = command("worker", WORKER, "drain", "--state", worker_state, "--through", through, "--limit", limit)
                result["worker"] = work
                if work["already_completed"] or work["completed_now"]:
                    result["staging"] = command("sync", DELIVERY, "sync", "--db", inbox_db, "--worker-state", worker_state)
                    with state_file(state, f"{invocation:03d}-receiver.log").open("w") as err:
                        receiver = start("receiver", [DELIVERY, "serve", "--db", inbox_db, "--port", 0,
                                                      "--seconds", seconds, "--max-requests", batch + 2], stderr=err)
                        try:
                            with selectors.DefaultSelector() as reader:
                                reader.register(receiver.stdout, selectors.EVENT_READ)
                                if not reader.select(timeout=6):
                                    raise HostFailure("RECEIVER_START_TIMED_OUT", retryable=True)
                                greeting = receiver.stdout.readline().strip()
                            port = re.fullmatch(r"LOCAL_INBOX http://127\.0\.0\.1:(\d+)/api/research-close-local-inbox", greeting)
                            if port is None:
                                raise HostFailure("RECEIVER_START_NOT_LOOPBACK", retryable=True)
                            result["receiver_pid"] = receiver.pid
                            if before_relay:
                                before_relay(receiver.pid)
                            # Keep the tracked child identity on the receiver while relay runs.
                            result["relay"] = command("relay", DELIVERY, "relay", "--worker-state", worker_state,
                                                      "--port", port[1], "--limit", batch, timeout=seconds + 3, track=False)
                        finally:
                            result["receiver_exit"] = terminate(receiver)
                            receiver.stdout.close()
                    observed = command("read", DELIVERY, "read", "--db", inbox_db)
                    result["inbox"] = {"received": len(observed["messages"]), "pending": observed["pending"],
                                       "external_delivered": 0, "source_cutoff": observed["batch"]["market_cutoff_utc"]}
                result["more_work_due"] = bool(work["remaining_due"] or result.get("inbox", {}).get("pending"))
                finish("completed", "complete", result)
                return result
            except (OSError, ValueError, sqlite3.Error, RuntimeError, subprocess.SubprocessError) as error:
                result["error"] = str(error)
                finish("failed", "recoverable" if getattr(error, "retryable", False) else "failed", result)
                raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for action in ("run-once", "restart", "check", "pid"):
        child = commands.add_parser(action)
        child.add_argument("--state", type=Path, required=True)
        if action == "run-once":
            child.add_argument("--through", required=True)
            child.add_argument("--worker-limit", type=int, default=8)
            child.add_argument("--delivery-limit", type=int, default=48)
            child.add_argument("--receiver-seconds", type=int, default=15)
    args = parser.parse_args()
    try:
        if args.command in {"check", "pid"}:
            result = inspect(args.state)
            if args.command == "pid":
                result = {key: result[key] for key in ("status", "lease_active", "active_host_pid", "active_child_pid")}
        elif args.command == "restart":
            result = run_host(args.state, restart=True)
        else:
            result = run_host(args.state, vars(args))
        print(json.dumps(result, ensure_ascii=False))
    except HostFailure as error:
        print(json.dumps({"error": str(error), "retryable": error.retryable}), file=sys.stderr)
        raise SystemExit(2 if error.retryable else 1) from error


if __name__ == "__main__":
    main()
