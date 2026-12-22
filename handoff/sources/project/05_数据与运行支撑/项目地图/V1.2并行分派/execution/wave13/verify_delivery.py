"""Exercise real loopback clients and receiver processes over the accepted 33 notices."""
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import signal
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
CLI = HERE / "local_delivery.py"
from local_delivery import CHANNEL, HOST, PATH, RUN_ID, SOURCE, SOURCE_SHA, serve


def seal(file):
    return sha256(file.read_bytes()).hexdigest()


def source_rows(path):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        original = db.execute("SELECT sequence,event_id,run_id,body,digest FROM outbox ORDER BY sequence").fetchall()
        delivered = db.execute("SELECT event_id,delivered_at,body,digest FROM inbox ORDER BY delivered_at,event_id").fetchall()
        return original, delivered


def break_at(db, stage, key):
    def stop(event):
        if event == key:
            print(f"RECEIVER_{stage.upper()} {event}", flush=True)
            os.kill(os.getpid(), signal.SIGKILL)

    keyword = {"staged": stop} if stage == "staged" else {"committed": stop}
    serve(db, seconds=20, **keyword)
    raise RuntimeError("crash point did not fire")


def line(process):
    with selectors.DefaultSelector() as monitor:
        monitor.register(process.stdout, selectors.EVENT_READ)
        if not monitor.select(timeout=7):
            raise RuntimeError("receiver startup timed out")
        return process.stdout.readline().strip()


def http(port, verb, path=PATH, payload=None, headers=None):
    with closing(HTTPConnection(HOST, port, timeout=8)) as client:
        client.request(verb, path, payload, headers or {})
        response = client.getresponse()
        raw = response.read()
        assert response.getheader("Cache-Control") == "no-store"
        return response.status, json.loads(raw) if raw else None


def main(name):
    output = (HERE / name).resolve()
    assert output.parent == HERE
    output.mkdir()
    receiver = output / "receiver.sqlite3"
    assert seal(SOURCE) == SOURCE_SHA
    canonical, original_inbox = source_rows(SOURCE)
    assert len(canonical) == 33 and not original_inbox
    checks, processes, requests = [], [], []

    def check(name, result):
        assert result, name
        checks.append(name)

    def run(label, args, *, status=0, why=None):
        cmd = [sys.executable, "-B", *[str(arg) for arg in args]]
        process = subprocess.run(cmd, cwd=PROJECT, capture_output=True, text=True, timeout=15)
        (output / (label + ".log")).write_text(process.stdout + process.stderr)
        processes.append({"label": label, "argv": cmd, "cwd": str(PROJECT), "exit": process.returncode})
        check(label + " native exit", process.returncode == status)
        if why:
            check(label + " failure evidence", why in process.stderr)
        return json.loads(process.stdout) if not status else None

    @contextmanager
    def process(label, args, natural):
        cmd = [sys.executable, "-B", *[str(arg) for arg in args]]
        with (output / (label + ".stderr")).open("w") as stderr:
            child = subprocess.Popen(cmd, cwd=PROJECT, stdout=subprocess.PIPE, stderr=stderr, text=True)
            observed = None
            try:
                first = line(child)
                found = re.search(r"LOCAL_INBOX http://127\.0\.0\.1:(\d+)", first)
                assert found, first
                observed = first
                yield int(found[1])
            finally:
                if natural is not None and child.poll() is None:
                    try:
                        child.wait(timeout=4)
                    except subprocess.TimeoutExpired:
                        child.terminate()
                if child.poll() is None:
                    child.terminate()
                exit_code = child.wait(timeout=7)
                rest = child.stdout.read()
                child.stdout.close()
                (output / (label + ".stdout")).write_text((observed or "") + "\n" + rest)
                processes.append({"label": label, "argv": cmd, "cwd": str(PROJECT),
                                  "exit": exit_code, "pid": child.pid})
            check(label + " native exit", exit_code == natural if natural is not None else exit_code == -signal.SIGTERM)

    def start(label, *, count=128, seconds=30, status=None, db=receiver):
        return process(label, [CLI, "serve", "--db", db, "--seconds", seconds, "--max-requests", count], status)

    def relay(label, port, limit=1, event=None, **options):
        args = [CLI, "relay", "--port", port, "--limit", limit]
        if event:
            args += ["--event-id", event]
        return run(label, args, **options)

    def request(label, port, verb="GET", *, status=200, body=None, headers=None):
        observed, data = http(port, verb, payload=body, headers=headers)
        check(label + " actual HTTP status", observed == status)
        requests.append({"label": label, "method": verb, "status": observed})
        if data is not None:
            (output / (label + ".json")).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
        return data

    seeded = run("init_isolated_receiver", [CLI, "init", "--db", receiver])
    check("approved sequence/body/hash copied into isolated immutable event spool",
          source_rows(receiver) == (canonical, []) and seeded["pending"] == 33 and seeded["scope"] == CHANNEL)
    with start("bounded_receiver_first_two", count=4, status=0) as port:
        first = request("empty_receiver_before_send", port)
        check("actual receiver starts with 33 pending and no local receipt", first["pending"] == 33 and not first["messages"])
        two = relay("actual_sender_first_two", port, limit=2)
        check("sender uses real loopback to persist 2 receipts and scope", two["acknowledged"] == two["new_persisted"] == 2
              and two["channel"] == CHANNEL)
    check("bounded receiver process exited with exactly 2 durable rows", len(source_rows(receiver)[1]) == 2)

    third, fourth = canonical[2][1], canonical[3][1]
    with process("before_commit_receiver_killed", [__file__, "--crash", receiver, "staged", third], -signal.SIGKILL) as port:
        relay("network_error_before_commit", port, event=third, status=1, why="Remote end closed connection")
    check("native pre-commit kill after INSERT rolls back event and leaves 2 durable rows",
          "RECEIVER_STAGED " + third in (output / "before_commit_receiver_killed.stdout").read_text()
          and len(source_rows(receiver)[1]) == 2 and third not in {row[0] for row in source_rows(receiver)[1]})
    with start("receiver_restart_and_retry", count=2, status=0) as port:
        retry = relay("retry_same_id_after_rollback", port, event=third)
        read = request("received_after_retry", port)
        check("actual retry creates exactly one receipt for rolled-back ID",
              read["pending"] == 30 and len(read["messages"]) == 3
              and retry["new_persisted"] == 1 and retry["results"][0]["receipt"]["event_id"] == third)

    with process("after_commit_receiver_killed", [__file__, "--crash", receiver, "committed", fourth], -signal.SIGKILL) as port:
        relay("network_error_after_commit", port, event=fourth, status=1, why="Remote end closed connection")
    saved = {row[0]: row for row in source_rows(receiver)[1]}
    check("native kill after commit but before HTTP ACK left durable fourth receipt",
          "RECEIVER_COMMITTED " + fourth in (output / "after_commit_receiver_killed.stdout").read_text()
          and len(saved) == 4 and fourth in saved)

    with start("receiver_restart_complete_batch") as port:
        pre = seal(receiver)
        duplicate = relay("retry_same_id_after_lost_ack", port, event=fourth)
        check("lost ACK retry returns the existing receipt without writing again",
              duplicate["acknowledged"] == 1 and duplicate["new_persisted"] == 0 and seal(receiver) == pre
              and duplicate["results"][0]["receipt"] == json.loads(saved[fourth][2]))
        json_headers = {"Content-Type": "application/json"}
        proper = json.dumps({"event_id": fourth, "notice_sha256": canonical[3][4]})
        invalid = json.dumps({"event_id": fourth, "notice_sha256": "0" * 64})
        wrong_key = json.dumps({"event_id": "0" * 64, "notice_sha256": canonical[3][4]})
        check("replayed event with a changed digest returns conflict",
              request("conflicting_duplicate", port, "POST", status=409, body=invalid, headers=json_headers)
              == {"error": "NOTICE_HASH_OR_CHANNEL_MISMATCH"})
        check("event not in approved spool cannot be injected",
              request("unknown_event", port, "POST", status=404, body=wrong_key, headers=json_headers)
              == {"error": "NOTICE_EVENT_NOT_FOUND"})
        request("non_loopback_authority_refused", port, status=400, headers={"Host": "outside.invalid"})
        request("browser_origin_refused", port, "POST", status=403, body=proper,
                headers={**json_headers, "Origin": "http://outside.invalid"})
        request("duplicate_envelope_fields_rejected", port, "POST", status=400,
                body=proper.replace("{", '{"event_id":"duplicate",', 1), headers=json_headers)
        check("invalid requests and idempotent replay left receipt DB bytes unchanged", seal(receiver) == pre)

        tail = relay("relay_remaining_29", port, limit=33)
        check("remaining batch drains exactly 29 additional approved events",
              tail["acknowledged"] == tail["new_persisted"] == 29)
        done = request("complete_inbox_http", port)
        check("loopback GET shows exact ready/late type counts and no pending",
              done["pending"] == 0 and len(done["messages"]) == 33
              and Counter(row["kind"] for row in done["messages"]) ==
              {"session_ready": 24, "weekly_ready": 5, "session_late": 2, "weekly_late": 2})
        end_sha = seal(receiver)
        exhausted = relay("replay_entire_source_when_complete", port, limit=33)
        check("entire-source rerun acknowledges zero new events and preserves DB SHA",
              exhausted["acknowledged"] == exhausted["new_persisted"] == 0 and seal(receiver) == end_sha)
        request("head_readback", port, "HEAD")

    with start("fresh_receiver_after_full_delivery", count=1, status=0) as port:
        reopened = request("inbox_after_full_process_restart", port)
        check("restarted local receiver reads back the identical set of 33 receipts", done == reopened)
    repeated_init = run("restart_seed_is_idempotent", [CLI, "init", "--db", receiver])
    check("restart initialization preserves 33 completed receipts and the DB byte seal",
          repeated_init == reopened and seal(receiver) == end_sha)
    corrupt = output / "tampered_event.sqlite3"
    shutil.copyfile(receiver, corrupt)
    with closing(sqlite3.connect(corrupt)) as db, db:
        db.execute("UPDATE outbox SET body='{}' WHERE sequence=1")
    run("disallowed_receiver_spool_drift", [CLI, "read", "--db", corrupt], status=1,
        why="RECEIVER_OUTBOX_DIFFERS_FROM_APPROVED_SOURCE")

    current, actual = source_rows(receiver)
    expected = {key: (sha, json.loads(body)) for _, key, run_id, body, sha in canonical if run_id == RUN_ID}
    check("local 33 exact upstream IDs and immutable source payloads, originating inbox stays empty",
          current == canonical and len(actual) == len({row[0] for row in actual}) == 33
          and set(expected) == {row[0] for row in actual}
          and source_rows(SOURCE) == (canonical, []) and seal(SOURCE) == SOURCE_SHA)
    for key, persisted_at, data, sha256_body in actual:
        ack = json.loads(data)
        target_digest, upstream = expected[key]
        check("receipt linkage and actual clock " + key[:12],
              ack["event_id"] == key and ack["notice_sha256"] == target_digest
              and ack["delivered_at"] == persisted_at and ack["channel"] == CHANNEL
              and sha256(data.encode()).hexdigest() == sha256_body
              and datetime.fromisoformat(persisted_at) > datetime.fromisoformat(upstream["evaluated_as_of"]))
    check("readback and restart preserved receiver checksum", seal(receiver) == end_sha)
    with closing(sqlite3.connect(receiver.as_uri() + "?mode=ro", uri=True)) as db:
        check("real receiver SQLite integrity check", db.execute("PRAGMA quick_check").fetchone() == ("ok",))
    (output / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": checks, "processes": processes, "http_samples": requests,
        "source_sha256": SOURCE_SHA, "receiver_sha256": end_sha,
        "source_pending_untouched": 33, "delivered_into_local_receiver": 33, "external_delivery_count": 0,
        "by_kind": Counter(row["kind"] for row in done["messages"]),
    }, indent=2, ensure_ascii=False) + "\n")
    print(f"PASS {len(checks)} checks, {len(processes)} subprocesses, {len(requests)} direct HTTP probes, 33 local receipts")


if __name__ == "__main__":
    if sys.argv[1] == "--crash":
        break_at(Path(sys.argv[2]), *sys.argv[3:])
    else:
        main(sys.argv[1])
