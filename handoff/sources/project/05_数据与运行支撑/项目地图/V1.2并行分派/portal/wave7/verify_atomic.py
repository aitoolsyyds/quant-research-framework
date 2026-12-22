"""Real canonical Portal writes ordered against same-file 03 commit and crash recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import closing, contextmanager
from datetime import timedelta
from hashlib import file_digest
from http.client import HTTPConnection
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time

from atomic_replay import (HERE, PORTAL, Rejected, commit, engine, instant, load_packet, now, prepare, shared_store)
from verify_wave6 import Config, app, write


WAVE6 = HERE.parent / "wave6"
SEALED = WAVE6 / "validation"
PACKET = SEALED / "prepared_03_packet.json"
CASE_TABLES = ("portfolio_runs", "portfolio_events", "replay_admissions", "replay_review_evidence")


def digest(path):
    with Path(path).open("rb") as reader:
        return file_digest(reader, "sha256").hexdigest()


def count_rows(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        names = {row[0] for row in db.execute("SELECT name FROM sqlite_master")}
        return {table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] if table in names else 0
                for table in CASE_TABLES}


def canonical_withdraw(port, state, active_id, transmitted):
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    payload = {"action": "withdraw", "strategy": "value", "expected_revision": state["revision"],
               "active_id": active_id, "confirmed": True}
    try:
        connection.request("POST", "/api/user-config", json.dumps(payload).encode(),
                           {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{port}",
                            "X-Portal-CSRF": state["csrf_token"]})
        transmitted.set()
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def writer_busy(db_file):
    with closing(sqlite3.connect(db_file, timeout=0)) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            assert error.sqlite_errorcode == sqlite3.SQLITE_BUSY, error
            return error.sqlite_errorname
        connection.rollback()
    raise AssertionError("Another SQLite writer acquired the same database during the staged admission")


def gate(label):
    print(label, flush=True)
    assert sys.stdin.readline().strip() == "finish"


def worker(path, input_digest, phase):
    try:
        store = shared_store(path)
        prepared = prepare(store, load_packet(PACKET, input_digest), "value")
        if phase == "before-transaction":
            gate("PREPARED_BEFORE_TRANSACTION")
        callback = (lambda: gate("NATIVE_AND_ADMISSION_STAGED")) if phase == "before-commit" else None
        result = commit(store, prepared, before_final_check=callback)
    except Rejected as exc:
        result = {"status": "rejected", "reason": exc.code, "evidence": exc.evidence}
    print(json.dumps(result, ensure_ascii=False), flush=True)
    if result["status"] == "rejected":
        raise SystemExit(2)


class Check:
    def __init__(self, db, input_digest, commands):
        self.db = db
        self.input_digest = input_digest
        self.commands = commands
        self.base = [sys.executable, "-B", str(HERE / "atomic_replay.py"), "--policy-db", str(db)]

    def run(self, *arguments, expected=0):
        cmd = self.base + list(arguments)
        process = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        self.commands.append({"command": cmd, "exit_code": process.returncode, "stderr": process.stderr})
        assert process.returncode == expected, process
        return json.loads(process.stdout)

    def start(self, expected=0):
        return self.run("start", "--strategy", "value", "--packet", str(PACKET),
                        "--packet-sha256", self.input_digest, expected=expected)

    @contextmanager
    def staged(self, phase):
        cmd = [sys.executable, "-B", str(HERE / "verify_atomic.py"), "--worker", phase,
               "--worker-db", str(self.db), "--digest", self.input_digest]
        marker = "NATIVE_AND_ADMISSION_STAGED" if phase == "before-commit" else "PREPARED_BEFORE_TRANSACTION"
        with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) as process:
            observed = process.stdout.readline().strip()
            try:
                assert observed == marker, observed
                yield process
            finally:
                if process.poll() is None:
                    process.kill()
                    _, stderr = process.communicate(timeout=6)
                else:
                    stderr = '' if process.stderr.closed else process.stderr.read()
                self.commands.append({"command": cmd, "exit_code": process.returncode,
                                      "observed_synchronization": observed, "stderr": stderr})

    @staticmethod
    def finish(process, expected=0):
        stdout, stderr = process.communicate("finish\n", timeout=8)
        assert process.returncode == expected, (process.returncode, stdout, stderr)
        return json.loads(stdout)


def expiry_test(check, policies):
    expires = (now() + timedelta(seconds=3.2)).isoformat()
    source = policies.publish(expires_at=expires)
    before = count_rows(check.db)
    with check.staged("before-commit") as pending:
        assert policies.effective()[1]["configuration"]["config_id"] == source["config_id"]
        gate_held = writer_busy(check.db)
        time.sleep(max(0, (instant(expires) - now()).total_seconds()) + 0.025)
        assert policies.effective()[1]["status"] == "expired"
        receipt = check.finish(pending, expected=2)
    assert receipt == {"status": "rejected", "reason": "POLICY_NOT_AVAILABLE", "evidence": {"policy_status": "expired"}}
    assert count_rows(check.db) == before
    return {"expires_at": expires, "result": receipt, "writer_probe": gate_held, "rollback_counts": before}


def baseline_inputs():
    files = [
        PACKET, SEALED / "accepted_original.json", SEALED / "bound_03.sqlite3",
        PORTAL / "serve.py", PORTAL / "domains/user_config/store.py",
        PORTAL / "domains/user_config/routes.py", HERE.parent / "history.py", HERE.parent / "performance.py",
        WAVE6 / "policy_replay.py", WAVE6 / "verify_wave6.py",
        HERE.parents[4] / "03_风控与交易执行/V1.2自有模拟/historical_portfolio.py",
        HERE.parents[4] / "03_风控与交易执行/V1.2自有模拟/paper_ledger.py",
    ]
    return {str(path): digest(path) for path in files}


def run(out):
    out = out.resolve()
    assert out.is_relative_to(HERE)
    out.mkdir(parents=True, exist_ok=True)
    inputs = baseline_inputs()
    old_book = json.loads((SEALED / "accepted_original.json").read_bytes())["book"]
    assert engine.load_book(SEALED / "bound_03.sqlite3", old_book["run_id"]) == old_book
    commands, evidence = [], {}
    with TemporaryDirectory(dir=out) as temp:
        state = Path(temp) / "portal"
        db = state / "policies.sqlite3"
        check = Check(db, inputs[str(PACKET)], commands)
        with app(state, commands) as port:
            policies = Config(port)
            first = policies.publish()
            with check.staged("before-transaction") as pending:
                withdrew = policies.withdraw(first)
                denied = check.finish(pending, expected=2)
            assert denied["reason"] == "POLICY_NOT_AVAILABLE" and denied["evidence"]["policy_status"] == "withdrawn"
            assert all(count == 0 for count in count_rows(db).values())
            evidence["withdrawal_first"] = {"withdrawn_version": withdrew["config_id"], "result": denied,
                                             "row_counts": count_rows(db)}

            before_new = policies.publish()
            with check.staged("before-transaction") as pending:
                newer = policies.publish(max_order_qty="999")
                rejected = check.finish(pending, expected=2)
            assert rejected["reason"] == "POLICY_VERSION_CHANGED"
            assert rejected["evidence"] == {"prepared_version": before_new["config_id"], "observed_version": newer["config_id"]}
            assert all(count == 0 for count in count_rows(db).values())
            evidence["replacement_first"] = rejected

            active = policies.publish()
            captured_state = policies.get()
            with check.staged("before-commit") as pending, ThreadPoolExecutor() as pool:
                assert count_rows(db)["portfolio_runs"] == 0
                writer_status = writer_busy(db)
                transmitted = Event()
                post = pool.submit(canonical_withdraw, port, captured_state, active["config_id"], transmitted)
                assert transmitted.wait(2)
                try:
                    post.result(timeout=0.15)
                except TimeoutError:
                    blocked_until_commit = True
                else:
                    blocked_until_commit = False
                # Release the worker even if the blocking assertion would fail.
                admitted = check.finish(pending)
                http_status, withdrawn = post.result(timeout=6)
            assert blocked_until_commit and http_status == 201
            receipt = admitted["admission"]
            assert receipt["policy_id"] == active["config_id"]
            assert instant(receipt["admitted_at"]) < instant(withdrawn["saved_at"])
            assert policies.effective()[1]["status"] == "withdrawn"
            readback = check.run("read", "--run-id", receipt["run_id"])
            assert readback["book"]["events"] == old_book["events"] and receipt == readback["admission"]
            evidence["commit_first"] = {"db_writer_probe": writer_status, "http_withdrawal_blocked": blocked_until_commit,
                                        "http_withdrawal_status": http_status, "admission": receipt, "withdrawal": withdrawn}
            write(out / "canonical_commit_first.json", readback)

            evidence["expiry_inside_transaction"] = expiry_test(check, policies)
            policies.publish(max_positions="12")
            before_reader = count_rows(db)
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reading:
                assert reading.execute("PRAGMA journal_mode").fetchone() == ("delete",)
                reading.execute("BEGIN")
                assert reading.execute("SELECT COUNT(*) FROM replay_admissions").fetchone() == (1,)
                held_reader = check.start(expected=2)
                assert held_reader["reason"] == "TRANSACTION_BUSY_RETRY"
                assert count_rows(db) == before_reader
            evidence["commit_reader_contention"] = {"result": held_reader, "rollback_counts": before_reader}
            before_crash = count_rows(db)
            with check.staged("before-commit") as pending:
                assert writer_busy(db) == "SQLITE_BUSY" and count_rows(db) == before_crash
                pending.kill()
                pending.communicate(timeout=6)
                assert pending.returncode == -9
            assert count_rows(db) == before_crash
        with app(state, commands) as port:
            policies = Config(port)
            assert check.run("read", "--run-id", receipt["run_id"]) == readback
            first_recovery = check.start()
            repeated = check.start()
            assert not first_recovery["replayed"] and repeated["replayed"]
            assert first_recovery["admission"] == repeated["admission"]
            assert count_rows(db)["replay_admissions"] == before_crash["replay_admissions"] + 1
            evidence["restart_recovery"] = {"actual_exit": -9, "rolled_back_before_restart": before_crash,
                                              "recovered_admission": first_recovery["admission"], "retry_added_zero": True}
            write(out / "recovered_book.json", check.run("read", "--run-id", first_recovery["admission"]["run_id"]))

            policies.publish(max_order_qty="0.01")
            no_trade = check.start(expected=2)
            assert no_trade["reason"] == "ORDER_QUANTITY_LIMIT_EXCEEDED"
            policies.publish(max_drawdown_pct="1", drawdown_action="pause_and_review")
            pending = check.start(expected=2)
            again = check.start(expected=2)
            assert pending == again and pending["reason"] == "MANUAL_REVIEW_REQUIRED"
            assert pending["review"]["evidence"]["reason"] == "DRAWDOWN_LIMIT_EXCEEDED"
            assert pending["review"]["execution_permitted"] is False and pending["review"]["human_decision"] is None
            policies.publish(limit_action="pause_and_review")
            no_workflow = check.start(expected=2)
            assert no_workflow["review"]["evidence"]["reason"] == "REVIEW_FLOW_UNAVAILABLE"
            queue = check.run("reviews")
            assert len(queue["items"]) == 2
            assert count_rows(db)["portfolio_runs"] == 2
            evidence["review_queue"] = {"native_block_new": no_trade, "triggered_review": pending,
                                         "unsupported_review_flow": no_workflow, "repeat_added_zero": True,
                                         "readback": queue}
            write(out / "review_evidence.json", queue)
            assert check.run("read", "--run-id", receipt["run_id"]) == readback
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as owner:
            assert owner.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert owner.execute("PRAGMA foreign_key_check").fetchall() == []
        rows = count_rows(db)
        assert rows == {"portfolio_runs": 2, "portfolio_events": 16, "replay_admissions": 2,
                        "replay_review_evidence": 2}
        db.replace(out / "policies.sqlite3")
    assert baseline_inputs() == inputs
    assert engine.load_book(SEALED / "bound_03.sqlite3", old_book["run_id"]) == old_book
    result = {"status": "PASS", "scope": "single-file canonical Portal/03 SQLite historical research transaction",
              "sources_sha256": inputs, "evidence": evidence, "commands": commands,
              "initial_wave6_original_readback_preserved": True, "row_counts": rows, "sqlite_integrity": "ok"}
    write(out / "verification.json", result)
    print("PASS: canonical withdrawal before and after native commit; policy replacement; expiry during staging;")
    print("actual SIGKILL, native and Portal restart, idempotent replay, and two non-executable review receipts.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--worker", choices=("before-transaction", "before-commit"))
    parser.add_argument("--worker-db", type=Path)
    parser.add_argument("--digest")
    args = parser.parse_args()
    if args.worker:
        worker(args.worker_db, args.digest, args.worker)
    else:
        assert args.out
        run(args.out)


if __name__ == "__main__":
    main()
