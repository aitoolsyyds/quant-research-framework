"""Verify native close, historical Portal, and local inbox at one crash boundary."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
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
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
DATA = Path("05_数据与运行支撑")
MAP = DATA / "项目地图"
LANES = MAP / "V1.2并行分派"
EXEC = LANES / "execution"
FOREGROUND = PROJECT / EXEC / "wave15"
PORTAL = PROJECT / DATA / "Investment_OS_2.0"
WORKER_PATH = "/api/research-close-worker"
CLOSE_PATH = "/api/research-close"
STOCK_PATH = "/api/admitted-research-history/"
OLD_MANIFEST = PROJECT / EXEC / "wave9/source_manifest.json"
STOCK = PROJECT / MAP / "V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2"
OLD_HTTP = PROJECT / EXEC / "wave10/moderator_canonical/verification.json"
WMT_SOURCE = PROJECT / EXEC / "wave11/moderator_recheck/input"
PRE_ARCHIVE = "2021-12-03T21:15:00Z"
ARCHIVE_READY = "2021-12-03T21:16:00Z"
ENV = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
HTTP = build_opener(ProxyHandler({}))


def read(path):
    return json.loads(path.read_text())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def canonical_hash(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def sql(path, query):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(query).fetchall()


def earlier(at):
    return (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat()


def mirror_worker(out):
    mirror = out / "worker_mirror"
    owned = mirror / EXEC / "wave15"
    owned.mkdir(parents=True)
    pinned = {}
    for name in ("close_host.py", "worker.py", "calendar_adapter.py", "worker_outbox.py",
                 "local_delivery.py", "historical_plan.json"):
        source = FOREGROUND / name
        shutil.copyfile(source, owned / name)
        pinned[str(source)] = digest(source)
        assert digest(owned / name) == pinned[str(source)]
    for rel in [Path("03_风控与交易执行"), Path("因子研究与量化选股"),
                MAP / "V1.2中控联调", LANES / "portal", *(EXEC / f"wave{n}" for n in (8, 11, 12))]:
        (mirror / rel).symlink_to(PROJECT / rel, target_is_directory=True)
    return owned, pinned


def pause_after_local_commit(host_dir, state):
    sys.path.insert(0, str(host_dir))
    import close_host

    def pause(receiver):
        print(f"RELAY_COMMITTED_BEFORE_HOST_FINALIZATION {receiver.pid}", flush=True)
        signal.pause()

    close_host.terminate = pause
    close_host.run_host(Path(state), {"through": PRE_ARCHIVE, "worker_limit": 3,
                                    "delivery_limit": 48, "receiver_seconds": 8})
    raise AssertionError("Expected termination of the owned process")


def wait_line(process, timeout=12):
    assert select.select([process.stdout], [], [], timeout)[0], "Native process did not publish its ready line"
    return process.stdout.readline().strip()


def verify(out, portal_dir):
    out.mkdir()
    host_dir, original_inputs = mirror_worker(out)
    state = host_dir / "case"
    sender = state / "worker_state/close.sqlite3"
    worker = state / "worker_state/worker.sqlite3"
    recipient = state / "inbox.sqlite3"
    stock_state = out / "stock_state"
    stock_state.mkdir()
    for name in ("policies.sqlite3", "opportunities.sqlite3", "admitted_history.sqlite3"):
        source = STOCK / "state" / name
        original_inputs[str(source)] = digest(source)
        if name != "admitted_history.sqlite3":
            shutil.copy2(source, stock_state / name)
    paths = [PORTAL / "serve.py", PORTAL / "domains/historical_performance/admitted.py",
             PORTAL / "domains/historical_performance/worker_status.py",
             PORTAL / "domains/historical_performance/close_reports.py",
             WMT_SOURCE / "04_report.json", WMT_SOURCE / "03.sqlite3", OLD_MANIFEST, OLD_HTTP]
    paths += [PROJECT / read(OLD_MANIFEST)["checkpoint_db"]["path"]]
    stock_labels = ("Mom12m", "AssetGrowth")
    paths += [STOCK / f"{label}_report.json" for label in stock_labels]
    original_inputs.update({str(path): digest(path) for path in paths})
    commands, requests, released_stocks = [], [], {}

    def command(label, argv, cwd=PROJECT, expected=0):
        result = subprocess.run(argv, cwd=cwd, env=ENV, capture_output=True, text=True, timeout=24)
        (out / f"{label}.log").write_text(result.stdout + result.stderr)
        commands.append({"label": label, "argv": argv, "cwd": str(cwd), "exit_code": result.returncode})
        assert result.returncode == expected, (label, result.stdout, result.stderr)
        return json.loads(result.stdout) if expected == 0 else json.loads(result.stderr)

    def host(label, action, *args, expected=0):
        return command(label, [sys.executable, "-B", str(host_dir / "close_host.py"), action,
                               "--state", str(state), *args], expected=expected)

    def inbox(label):
        return command(label, [sys.executable, "-B", str(host_dir / "local_delivery.py"),
                               "read", "--db", str(recipient)])

    @contextmanager
    def portal(label):
        argv = [sys.executable, "-B", str(portal_dir / "serve.py"), "--port", "0", "--state-dir", str(stock_state),
                "--research-close-source", str(OLD_MANIFEST), "--research-close-worker-db", str(worker)]
        with (out / f"{label}.log").open("w") as log:
            process = subprocess.Popen(argv, cwd=portal_dir, env=ENV, stdout=subprocess.PIPE, stderr=log, text=True)
            try:
                line = wait_line(process)
                yield int(line.split("127.0.0.1:")[1].split("/")[0])
            finally:
                if process.poll() is None:
                    process.terminate()
                code = process.wait(timeout=8)
                process.stdout.close()
                commands.append({"label": label, "argv": argv, "cwd": str(portal_dir), "exit_code": code,
                                 "pid": process.pid, "intentional_shutdown": code == -signal.SIGTERM})

    def get(port, path, **query):
        target = path + "?" + urlencode(query)
        with HTTP.open(f"http://127.0.0.1:{port}{target}", timeout=8) as response:
            raw = response.read()
            assert response.status == 200 and response.headers["Cache-Control"] == "no-store"
        requests.append({"target": target, "status": 200, "response_sha256": sha256(raw).hexdigest()})
        return json.loads(raw)

    policy_copy = stock_state / "policies.sqlite3"
    policy_hash = digest(policy_copy)
    for label in stock_labels:
        original = read(STOCK / f"{label}_report.json")["history"]
        run = original["run"]
        run_id, event_upper = run["source_run_id"], str(run["event_upper_seq"])
        produced = command(f"stock_{label}_formal_04_publish", [
            sys.executable, "-B", "-m", "domains.historical_performance.admitted", "--state-dir",
            str(stock_state), "publish", "--source-run-id", run_id, "--event-upper-seq", event_upper,
            "--experiment-id", run["strategy_id"], "--policy-scope", run["policy_scope"],
        ], cwd=PORTAL)
        history = produced["history"]
        assert history["performance"] == original["performance"]
        assert history["original_ledger"] == original["original_ledger"]
        assert history["run"]["source_run_id"] == run_id
        released_stocks[label] = produced
        write(out / f"stock_{label}.json", produced)
    assert digest(policy_copy) == policy_hash

    first = host("holiday_first", "run-once", "--through", "2021-11-25T21:15:00Z", "--worker-limit", "1")
    assert first["inbox"]["received"] == 21 and first["relay"]["new_persisted"] == 21
    starting_inbox = inbox("holiday_recipient_read")
    argv = [sys.executable, "-B", str(Path(__file__).resolve()), "--pause", str(host_dir), str(state)]
    with (out / "crash_host.stderr").open("w") as err:
        process = subprocess.Popen(argv, cwd=PROJECT, env=ENV, stdout=subprocess.PIPE, stderr=err, text=True)
        try:
            line = wait_line(process)
            receiver_pid = int(line.removeprefix("RELAY_COMMITTED_BEFORE_HOST_FINALIZATION "))
            (out / "crash_host.stdout").write_text(line + "\n")
            due_inbox = inbox("after_relay_before_host_ack")
            assert len(due_inbox["messages"]) == 29 and due_inbox["pending"] == 0
            assert due_inbox["messages"][:21] == starting_inbox["messages"]
            active = host("active_host_at_crash_boundary", "check")
            assert active["active_host_pid"] == process.pid and active["active_child_pid"] == receiver_pid
            assert active["last_invocation"]["phase"] == "receiver" and active["last_invocation"]["result"] is None
            stable = {str(path): digest(path) for path in (worker, sender, recipient)}
        finally:
            process.kill()
            code = process.wait(timeout=6)
            process.stdout.close()
            commands.append({"label": "actual_host_sigkill_after_local_commit", "argv": argv,
                             "pid": process.pid, "exit_code": code})
    assert code == -signal.SIGKILL
    if host("immediate_pid_after_kill", "pid")["lease_active"]:
        refusals = host("blocked_restart_while_local_receiver_alive", "restart", expected=2)
        assert refusals == {"error": "HOST_INSTANCE_OR_CHILD_ALREADY_RUNNING", "retryable": True}
    limit = time.monotonic() + 10
    while time.monotonic() < limit:
        prior = host("host_wait_for_lease_release", "check")
        if not prior["lease_active"]:
            break
        time.sleep(0.4)
    assert prior["status"] == "interrupted" and prior["active_host_pid"] is None
    restarted = host("restart_exact_same_cutoff", "restart")
    assert restarted["worker"]["attempted"] == restarted["relay"]["new_persisted"] == 0
    assert restarted["inbox"]["received"] == 29
    assert all(digest(Path(path)) == sha for path, sha in stable.items())
    assert inbox("recipient_after_restart") == due_inbox

    before_events = [json.loads(row) for row, in sql(worker, "SELECT body FROM worker_receipts ORDER BY ordinal")]
    assert len(before_events) == 4
    old_clock = before_events[-1]["published_at_utc"]
    expiry = before_events[-1]["checkpoint"]
    assert {row["week"]:row["status"] for row in expiry["weeks"]}["2021-11-22"] == "receipt_delayed"
    with portal("portal_before_archive_restore") as port:
        before_portal = get(port, WORKER_PATH, reported_at=old_clock)
        assert before_portal["events"] == before_events
        assert get(port, WORKER_PATH, reported_at=earlier(old_clock))["completed"] == 3

    restored = host("new_cutoff_archive_restored", "run-once", "--through", ARCHIVE_READY)
    assert restored["worker"]["completed_now"] == ["historical-archive-restored"]
    assert restored["inbox"] == {"received":33, "pending":0, "external_delivered":0,
                                 "source_cutoff":"2021-12-03T21:16:00.000000Z"}
    final_inbox = inbox("restored_recipient_read")
    assert final_inbox["messages"][:29] == due_inbox["messages"]
    assert len({row["receipt"]["event_id"] for row in final_inbox["messages"]}) == 33
    latest = json.loads(sql(worker, "SELECT body FROM worker_receipts ORDER BY ordinal DESC LIMIT 1")[0][0])
    final_clock = latest["published_at_utc"]
    assert final_inbox["batch"]["published_at_utc"] == final_clock
    assert final_inbox["batch"]["checkpoint_sha256"] == digest(sender)
    assert latest["checkpoint"]["checkpoint_sha256"] == digest(sender)
    assert all(final_clock <= row["receipt"]["delivered_at"] for row in final_inbox["messages"][29:])
    assert sql(sender, "SELECT COUNT(*) FROM inbox") == [(0,)]

    wmt = read(WMT_SOURCE / "04_report.json")
    checkpoints = {}
    for body, fingerprint in sql(sender, "SELECT body,digest FROM observations ORDER BY sequence"):
        row = json.loads(body)
        assert canonical_hash(row) == fingerprint
        checkpoints[row["week"]] = row
    assert len(checkpoints) == 5 and sum(len(row["sessions"]) for row in checkpoints.values()) == 24
    assert all(row["weekly"]["report_id"] == wmt["report_id"] and row["weekly"]["status"] == "ready"
               and all(day["report_id"] == wmt["report_id"] and day["status"] == "ready" for day in row["sessions"])
               for row in checkpoints.values())
    middle, next_week = (checkpoints[key]["weekly"] for key in ("2021-11-22","2021-11-29"))
    assert middle["last_session_close_at_utc"] == "2021-11-26T18:00:00Z"
    assert middle["closing_nav"] == "987.98" and next_week["closing_nav"] == "964.33"
    assert middle["holidays"] == [{"date":"2021-11-25","reason":"Thanksgiving Day"}]
    assert final_inbox["batch"]["stream"]["04_report_id"] == wmt["report_id"]
    assert all(row["history"]["performance"]["report_id"] != wmt["report_id"] for row in released_stocks.values())
    for body, seal, receipt_raw in sql(recipient, """SELECT o.body,o.digest,i.body FROM outbox o
                                                               JOIN inbox i ON o.event_id=i.event_id"""):
        notice, receipt = json.loads(body), json.loads(receipt_raw)
        assert receipt["notice_sha256"] == canonical_hash(notice) == seal
        assert notice["evidence"]["report_id"] == wmt["report_id"] and notice["event_id"] == receipt["event_id"]

    older_newer = []
    prior_clocks = ("2026-12-07T16:07:28.595069Z", "2026-12-07T16:07:28.595070Z")
    for i in (1, 2):
        with portal(f"portal_after_archive_restore_{i}") as port:
            assert get(port, WORKER_PATH, reported_at=old_clock) == before_portal
            assert get(port, WORKER_PATH, reported_at=earlier(final_clock))["events"] == before_events
            after = get(port, WORKER_PATH, reported_at=final_clock)
            assert after["events"] == [*before_events, latest] and after["worker"]["04_report_id"] == wmt["report_id"]
            references = {}
            for period, date in (("day","2021-06-08"), ("week","2021-06-07")):
                before, at = [get(port, CLOSE_PATH, strategy="combined", period=period, date=date, reported_at=clock)
                              for clock in prior_clocks]
                assert before["phase"] == "overdue" and before["metrics"] is None
                assert before["ledger_snapshot_id"] is None
                assert at["phase"] == "backfilled" and at["metrics"]["closing_nav"] and at["ledger_snapshot_id"]
                assert before["original_report"] == at["original_report"]
                assert at["timeline"][-1]["summary"]["ledger_snapshot_id"] == at["ledger_snapshot_id"]
                references[period] = {"earlier": before, "latest": at}
            friday = get(port, CLOSE_PATH, strategy="combined", period="day", date="2021-06-11", reported_at=prior_clocks[1])
            week = references["week"]["latest"]
            assert all(week[key] == friday[key] for key in ("ledger_event_upper_seq", "ledger_snapshot_id",
                                                          "valuation_as_of"))
            assert week["metrics"]["closing_nav"] == friday["metrics"]["closing_nav"]
            references["same_week_end_session"] = friday
            for label, stock in released_stocks.items():
                history, publication = stock["history"], stock["publication"]
                run_path = STOCK_PATH + history["run"]["source_run_id"]
                at = publication["feedback_available_at"]
                before = get(port, run_path, decision_at=earlier(at))
                published = get(port, run_path, decision_at=at)
                assert before["status"] == "not_yet_available" and "report" not in before
                assert published["status"] == "available" and published["report"] == history["performance"]
                references[label] = {"earlier": before, "latest": published}
            older_newer.append(references)
    assert older_newer[0] == older_newer[1]
    before_retry = {str(path): digest(path) for path in (worker, sender, recipient)}
    repeat = host("repeat_latest", "run-once", "--through", ARCHIVE_READY)
    assert repeat["worker"]["attempted"] == repeat["relay"]["new_persisted"] == 0
    assert all(digest(Path(path)) == sha for path, sha in before_retry.items())
    assert host("owner_no_remaining_pid", "pid")["active_host_pid"] is None
    assert all(digest(Path(path)) == sha for path, sha in original_inputs.items())

    write(out / "recipient_after_archive.json", final_inbox)
    write(out / "wmt_committed_checkpoints.json", checkpoints)
    write(out / "portal_as_of.json", {"worker_older": before_portal, "worker_newer": after, **older_newer[0]})
    write(out / "verification.json", {
        "status": "PASS", "commands": commands, "requests": requests, "inputs_sha256": original_inputs,
        "foreground_recovery": {"native_kill_exit_code": code, "receipt_counts": [21, 29, 29, 33],
                                 "duplicate_new": repeat["relay"]["new_persisted"], "old_receipts_stable": True},
        "worker": {"report_id": wmt["report_id"], "older_at": old_clock, "newer_at": final_clock,
                   "market_cutoff_older": PRE_ARCHIVE, "market_cutoff_newer": ARCHIVE_READY,
                   "weekly_nav": ["987.98","964.33"], "ready_days": 24, "ready_weeks": 5},
        "stock_formal_republished": {label:{"id": item["history"]["performance"]["report_id"],
                                      "source_run_id":item["history"]["run"]["source_run_id"],
                                      "feedback_available_at":item["publication"]["feedback_available_at"]}
                                     for label, item in released_stocks.items()},
        "stock_close_late_ready":{period:{k: older_newer[0][period]["latest"][k] for k in
                                   ("valuation_as_of","metrics","ledger_event_upper_seq","ledger_snapshot_id")}
                                 for period in ("day","week")},
        "external_delivery": 0,
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--portal-tree", type=Path, default=PROJECT)
    parser.add_argument("--pause", nargs=2)
    args = parser.parse_args()
    if args.pause:
        pause_after_local_commit(*args.pause)
    else:
        out = args.out.resolve()
        assert out.parent == HERE
        verify(out, args.portal_tree.resolve() / DATA / "Investment_OS_2.0")
        print(out / "verification.json")


if __name__ == "__main__":
    main()
