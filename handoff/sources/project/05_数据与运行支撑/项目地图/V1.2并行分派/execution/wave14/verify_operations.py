"""Replay consecutive trading-day worker batches against a bounded real loopback recipient."""
from collections import Counter
from contextlib import closing, contextmanager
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
import socket
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
CLI = HERE / "local_delivery.py"
WORKER = HERE / "worker.py"
WAVE12 = HERE.parent / "wave12"
WAVE13 = HERE.parent / "wave13"
CANONICAL = WAVE12 / "canonical_state"
PATH = "/api/research-close-local-inbox"
HOST = "127.0.0.1"
FRIDAY = "2021-11-05T20:15:00Z"
MONDAY = "2021-11-08T21:15:00Z"
LAST = "2021-12-03T21:17:00Z"
ENV = {**os.environ, "PYTHONPATH": str(WAVE12)}


def seal(path):
    return sha256(path.read_bytes()).hexdigest()


def rows(path, sql):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        return connection.execute(sql).fetchall()


def existing(path):
    return rows(path, "SELECT event_id,delivered_at,body,digest FROM inbox ORDER BY delivered_at,event_id")


def queue(path):
    return rows(path, "SELECT sequence,event_id,run_id,body,digest FROM outbox ORDER BY sequence")


def pause_worker(state):
    from worker import drain

    def pause(key):
        assert key == "november-8-next-trading-day"
        print("MONDAY_CHECKPOINT_COMMITTED_BEFORE_WORKER_RECEIPT", flush=True)
        signal.pause()

    drain(Path(state), MONDAY, 1, after_apply=pause)
    raise RuntimeError("expected that the verifier would terminate this test worker")


def line(process):
    with selectors.DefaultSelector() as select:
        select.register(process.stdout, selectors.EVENT_READ)
        if not select.select(timeout=8):
            raise RuntimeError("timed out waiting for process handshake")
        return process.stdout.readline().strip()


def main(name):
    output = (HERE / name).resolve()
    assert output.parent == HERE
    output.mkdir()
    checks, commands, requests = [], [], []
    state = output / "worker_state"
    destination = output / "inbox.sqlite3"
    monitored_source = [CANONICAL / "worker.sqlite3", CANONICAL / "close.sqlite3", CANONICAL / "worker.lock"]
    pinned_source = {str(path): seal(path) for path in monitored_source}
    pinned_src = {str(path): seal(path) for path in (WAVE12 / "worker.py", WAVE12 / "calendar_adapter.py",
                                                     WAVE12 / "worker_status.py", WAVE13 / "local_delivery.py")}

    def check(label, result):
        assert result, label
        checks.append(label)

    def cmd(label, argv, *, status=0, reason=None, cwd=PROJECT, parse=True):
        argv = [str(arg) for arg in argv]
        actual = subprocess.run(argv, text=True, capture_output=True, env=ENV, cwd=cwd, timeout=20)
        (output / (label + ".log")).write_text(actual.stdout + actual.stderr)
        commands.append({"label": label, "cmd": shlex.join(argv), "exit": actual.returncode, "cwd": str(cwd)})
        check(label + " native exit", actual.returncode == status)
        if reason:
            check(label + " expected operational error", reason in actual.stderr)
        return json.loads(actual.stdout) if status == 0 and parse else None

    def operate(label, *arguments, **options):
        return cmd(label, [sys.executable, "-B", CLI, *arguments], **options)

    def run_worker(label, until, limit=1):
        return cmd(label, [sys.executable, "-B", WORKER, "drain", "--state", state, "--through", until, "--limit", limit])

    def sync(label, *, src=state, target=destination, **options):
        return operate(label, "sync", "--db", target, "--worker-state", src, **options)

    def relay(label, port, *, limit=33, event=None, **options):
        args = ["relay", "--worker-state", state, "--port", port, "--limit", limit]
        if event:
            args += ["--event-id", event]
        return operate(label, *args, **options)

    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as available:
        available.bind((HOST, 0))
        port = available.getsockname()[1]

    @contextmanager
    def receiver(label, count=64, natural=False):
        args = [sys.executable, "-B", str(CLI), "serve", "--db", str(destination), "--port", str(port),
                "--seconds", "25", "--max-requests", str(count)]
        with (output / (label + ".access.log")).open("w") as access:
            child = subprocess.Popen(args, cwd=PROJECT, stdout=subprocess.PIPE, stderr=access, text=True)
            try:
                started = line(child)
                check(label + " bound only to loopback", started == f"LOCAL_INBOX http://{HOST}:{port}{PATH}")
                yield child.pid
            finally:
                if natural and child.poll() is None:
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.terminate()
                if child.poll() is None:
                    child.terminate()
                code = child.wait(timeout=5)
                child.stdout.close()
                commands.append({"label": label, "cmd": shlex.join(args), "pid": child.pid, "exit": code})
            check(label + " native exit", code == (0 if natural else -signal.SIGTERM))

    def inbox(label):
        with closing(HTTPConnection(HOST, port, timeout=6)) as client:
            client.request("GET", PATH)
            result = client.getresponse()
            check(label + " actual read-only HTTP response", result.status == 200 and result.getheader("Cache-Control") == "no-store")
            payload = json.loads(result.read())
        requests.append({"label": label, "method": "GET", "path": PATH, "status": 200})
        (output / (label + ".json")).write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
        return payload

    patch_dir = output / "patch_applied"
    patch_dir.mkdir()
    shutil.copyfile(WAVE13 / "local_delivery.py", patch_dir / "local_delivery.py")
    patch_args = ["patch", "-p1", "-f", "-i", HERE / "local_delivery_growth.patch"]
    cmd("patch_dry_run", [*patch_args, "--dry-run"], cwd=patch_dir, parse=False)
    cmd("patch_apply", patch_args, cwd=patch_dir, parse=False)
    check("patch exactly reproduces actual delivery program", seal(patch_dir / "local_delivery.py") == seal(CLI))
    check("Wave12 worker implementation directly reused in isolated directory",
          seal(WORKER) == seal(WAVE12 / "worker.py") and seal(HERE / "calendar_adapter.py") == seal(WAVE12 / "calendar_adapter.py"))
    actual = sync("real_existing_canonical_worker_source", src=CANONICAL, target=output / "canonical_receiver_probe.sqlite3")
    check("actual canonical Worker snapshot is accepted read-only as a 33-event source",
          actual["new_staged"] == 33 and actual["batch"]["ordinal"] == 5 and
          all(seal(Path(path)) == expected for path, expected in pinned_source.items()))

    friday = run_worker("actual_friday_worker", FRIDAY)
    friday_source = seal(state / "close.sqlite3")
    check("real Friday worker completed one event", friday["completed_now"] == ["ordinary-week"])
    initial = sync("stage_friday_worker_queue")
    check("Friday week contains five daily notices and one weekly",
          initial["new_staged"] == 6 and len(queue(state / "close.sqlite3")) == 6)
    old = output / "friday_checkpoint_copy"
    old.mkdir()
    for file in ("worker.sqlite3", "worker.lock", "close.sqlite3"):
        shutil.copyfile(state / file, old / file)
    empty_receiver_sha = seal(destination)
    relay("temporarily_unavailable_receiver", port, status=2, reason="LOCAL_RECEIVER_UNAVAILABLE_RETRY_SAME_EVENT")
    check("absent receiver did not create receipts or change sender or spool bytes",
          existing(destination) == [] and seal(destination) == empty_receiver_sha
          and seal(state / "close.sqlite3") == friday_source)

    with receiver("receiver_exits_after_first_two", count=3, natural=True) as first_pid:
        relay("partial_batch_network_break", port, limit=6, status=2, reason="LOCAL_RECEIVER_UNAVAILABLE_RETRY_SAME_EVENT")
    first_two = existing(destination)
    check("bounded receiver shutdown during batch preserved exactly two committed receipts",
          len(first_two) == 2 and len(queue(state / "close.sqlite3")) == 6 and seal(state / "close.sqlite3") == friday_source)
    with receiver("actual_receiver_restart") as second_pid:
        repaired = relay("resume_remaining_four_friday", port)
        snapshot = inbox("friday_complete_readback")
        check("new receiver process recovered remaining four with same receipt IDs and times",
              first_pid != second_pid and repaired["new_persisted"] == 4 and snapshot["pending"] == 0
              and set(first_two).issubset(existing(destination)))
    friday_receipts = existing(destination)

    args = [sys.executable, "-B", str(Path(__file__).resolve()), "--pause-worker", str(state)]
    with (output / "worker_interrupted.stderr").open("w") as err:
        child = subprocess.Popen(args, cwd=PROJECT, env=ENV, text=True, stdout=subprocess.PIPE, stderr=err)
        try:
            witness = line(child)
            (output / "worker_interrupted.stdout").write_text(witness + "\n")
            check("actual next-day worker reached checkpoint-commit boundary", witness == "MONDAY_CHECKPOINT_COMMITTED_BEFORE_WORKER_RECEIPT")
            local_monday = seal(state / "close.sqlite3")
            sync("refuse_staging_while_worker_lease_active", status=2, reason="WORKER_CHECKPOINT_IN_PROGRESS")
        finally:
            child.kill()
            stopped = child.wait(timeout=8)
            child.stdout.close()
            commands.append({"label": "worker_interrupted_after_commit", "cmd": shlex.join(args), "pid": child.pid,
                             "exit": stopped, "signal": "SIGKILL"})
    check("actual next-day producer killed with -9 before publishing receipt", stopped == -signal.SIGKILL)
    not_staged = seal(destination)
    sync("refuse_unpublished_monday_checkpoint", status=2, reason="WORKER_CHECKPOINT_AWAITS_PUBLISHED_RECEIPT")
    check("both of the incomplete source states kept Friday receipts and spool fixed",
          existing(destination) == friday_receipts and seal(destination) == not_staged)
    monday = run_worker("restart_actual_monday_worker", MONDAY)
    check("resumed worker added publication of same Monday checkpoint and no new journal writes",
          monday["completed_now"] == ["november-8-next-trading-day"] and seal(state / "close.sqlite3") == local_monday)

    with receiver("receiver_next_trading_day") as next_pid:
        relay("published_source_ahead_of_receiver_requires_sync", port, status=1, reason="RECEIVER_NEEDS_SYNC")
        nextday = sync("sync_next_trading_day_to_same_inbox")
        check("same receipt DB was extended by exactly one new next trading-day event",
              nextday["new_staged"] == 1 and nextday["batch"]["ordinal"] == 2
              and nextday["batch"]["market_cutoff_utc"] == "2021-11-08T21:15:00.000000Z"
              and existing(destination) == friday_receipts and next_pid != second_pid)
        sync("stale_old_worker_snapshot_refused", src=old, status=1, reason="WORKER_SNAPSHOT_OLDER_THAN_RECEIVER")
        duplicate = relay("resend_exact_friday_event_after_monday_sync", port, event=friday_receipts[0][0])
        check("resending old ID at next-day epoch returns identical original receipt",
              duplicate["new_persisted"] == 0 and duplicate["results"][0]["receipt"] == json.loads(friday_receipts[0][2]))
        result = relay("only_next_trading_day_event_delivered", port)
        view = inbox("monday_seven_receipts_readback")
        check("next batch consumes only one real Monday close and old six remain exact",
              result["new_persisted"] == 1 and view["pending"] == 0 and len(view["messages"]) == 7
              and view["messages"][-1]["period_key"] == "2021-11-08" and view["messages"][-1]["kind"] == "session_ready"
              and set(friday_receipts).issubset(existing(destination)))

    run_worker("finish_frozen_five_week_worker_window", LAST, limit=10)
    last = sync("stage_remaining_same_worker_stream")
    final_close = seal(state / "close.sqlite3")
    with receiver("receiver_tail_continuation") as _:
        tail = relay("real_sender_remaining_26", port)
        final = inbox("same_inbox_33_total")
        check("same growing recipient contains all 33 historic events",
              last["new_staged"] == tail["new_persisted"] == 26 and final["pending"] == 0
              and len(final["messages"]) == 33 and final["batch"]["checkpoint_sha256"] == final_close
              and final["batch"]["ordinal"] == 6)
        before_dupe = seal(destination)
        dupe_sync = sync("same_final_snapshot_sync_again")
        dupe_relay = relay("same_final_batch_relay_again", port)
        check("no write on final duplicate sync + relay",
              dupe_sync["already_staged"] and dupe_sync["new_staged"] == dupe_relay["new_persisted"] == 0
              and seal(destination) == before_dupe)
        sync("other_worker_stream_cannot_replace_same_inbox", src=CANONICAL, status=1,
             reason="RECEIVER_ALREADY_BOUND_TO_OTHER_WORKER_STREAM")

    with receiver("final_receiver_process_restart", count=1, natural=True):
        restored = inbox("fully_reopened_inbox_33")
        check("new process loaded same 33 receipt values from disk", restored == final and seal(destination) == before_dupe)
    source_rows = queue(state / "close.sqlite3")
    source_rows_by_id = {event: digest for _, event, _, _, digest in source_rows}
    delivered = existing(destination)
    check("queue exact 33 events with stable original payload digests and origin has 0 inbox records",
          queue(destination) == source_rows and len(delivered) == len(source_rows_by_id) == 33
          and all(json.loads(body)["notice_sha256"] == source_rows_by_id[key]
                  and json.loads(body)["delivered_at"] == received_at for key, received_at, body, _ in delivered)
          and existing(state / "close.sqlite3") == [] and seal(state / "close.sqlite3") == final_close)
    check("both SQLite databases pass quick_check",
          all(rows(path, "PRAGMA quick_check") == [("ok",)] for path in (destination, state / "close.sqlite3")))
    check("formal Wave12 worker, outbox and Wave13 implementation hashes did not change",
          all(seal(Path(path)) == expected for path, expected in {**pinned_src, **pinned_source}.items()))
    for name, saved in (("destination", destination), ("source", state / "close.sqlite3")):
        assert saved.is_file(), name
    (output / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": checks, "commands": commands, "http_probe_evidence": requests,
        "canonical_source_sha": pinned_source, "reused_implementation_sha": pinned_src,
        "receiver_sha256": seal(destination), "isolated_source_sha256": final_close,
        "first_trading_day_inbox": len(friday_receipts), "next_trading_day_inbox": len(view["messages"]),
        "full_window_inbox": len(delivered), "by_kind": Counter(item["kind"] for item in final["messages"]),
        "source_inbox_rows": len(existing(state / "close.sqlite3")), "same_host_only": True,
        "external_sent": 0, "http_port": port,
    }, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS {len(checks)} checks, {len(commands)} subprocesses, 6 -> 7 -> 33 same-inbox receipts")


if __name__ == "__main__":
    if sys.argv[1] == "--pause-worker":
        pause_worker(sys.argv[2])
    else:
        main(sys.argv[1])
