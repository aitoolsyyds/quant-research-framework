"""Exercise real CLI processes, SQLite commit and receiver HTTP for a synthetic Portal replay."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from close_cycle import PortalHistory, calendar_week, document, instant


HERE = Path(__file__).resolve().parent
BASE = HERE / "local_portal.py"
SOURCE = HERE.parent / "validation/portal_demo.sqlite3"
POLICY = HERE / "local_policy_fixture.json"
CALENDAR = HERE / "calendar_fixture.json"
RUN = "SIM-CONTINUOUS-04"
WEEK = "2026-12-07"
LATE_CORRECTION = "2026-12-12T03:00:00Z"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class Replay:
    def __init__(self, db):
        self.db = db
        self.commands = []

    def command(self, *args):
        return [sys.executable, "-B", str(BASE), "--db", str(self.db), *args]

    def execute(self, *args, expected=0):
        command = self.command(*args)
        result = subprocess.run(command, check=False, capture_output=True, text=True)
        self.commands.append({"command": command, "exit_code": result.returncode, "stderr": result.stderr})
        assert result.returncode == expected, (command, result.returncode, result.stdout, result.stderr)
        return json.loads(result.stdout) if expected == 0 else result.stderr.strip()

    def evaluate(self, at, *, policy=POLICY, source=SOURCE, expected=0, source_digest=None, run=RUN):
        args = ["evaluate", "--portal-db", str(source), "--portal-sha256", source_digest or digest(source),
                "--calendar", str(CALENDAR), "--calendar-sha256", digest(CALENDAR),
                "--week", WEEK, "--run-id", run, "--as-of", at]
        if policy:
            args += ["--policy", str(policy), "--policy-sha256", digest(policy)]
        return self.execute(*args, expected=expected)

    def http_readbacks(self, extra_at=None):
        command = self.command("serve", "--port", "0")
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
            try:
                base = process.stdout.readline().strip()
                assert base.startswith("http://127.0.0.1:"), base
                def get(path, **values):
                    with urlopen(f"{base}{path}?{urlencode(values)}", timeout=5) as response:
                        assert response.status == 200
                        return json.load(response)
                output = {
                    "latest": get("/api/wave2/state", run_id=RUN, week=WEEK),
                    "inbox": get("/api/wave2/inbox", run_id=RUN),
                }
                if extra_at:
                    output["historical"] = get("/api/wave2/state", run_id=RUN, week=WEEK, at=extra_at)
            finally:
                process.terminate()
                exit_code = process.wait(timeout=5)
                self.commands.append({"command": command, "exit_code": exit_code, "intentional_shutdown": "SIGTERM"})
        assert exit_code == -15
        return output


def source_copy(path):
    sealed = PortalHistory(SOURCE)
    with sealed.transaction() as upstream, closing(sqlite3.connect(path)) as downstream:
        upstream.backup(downstream)
    return PortalHistory(path, clock=lambda: instant(LATE_CORRECTION))


def correction_source(path):
    store = source_copy(path)
    history = store.history(RUN)
    ledger = deepcopy(history["normalized_ledger"])
    raw = {"case": "synthetic late correction", "supersedes": ledger["source_ledger_id"],
           "correction": "one dollar less closing cash at the same valuation"}
    ledger["source_ledger_id"] = "SIM-WAVE2-CORRECTED"
    ledger["source_ledger_sha256"] = document(raw)[1]
    last = ledger["valuations"][-1]
    last.update(cash="1010.00", event_upper_seq=last["event_upper_seq"] + 1, available_at=LATE_CORRECTION)
    return store.publish(RUN, ledger, raw, history["benchmark_inputs"], supersedes=history["performance"]["report_id"])


def calendar_checks():
    calendar = json.loads(CALENDAR.read_text())
    ny = ZoneInfo("America/New_York")
    as_of = instant("2026-12-12T03:00:00Z")
    summary = {}
    for week in ("2026-10-26", "2026-11-02", "2026-11-23"):
        sessions = calendar_week(calendar, week, ny, "synthetic_only", as_of)
        summary[week] = {"session_count": len(sessions), "opening_utc": sessions[0][1].hour,
                         "opening_market_hour": sessions[0][1].astimezone(ny).hour,
                         "last_close_market_hour": sessions[-1][2].astimezone(ny).hour}
    assert summary["2026-10-26"]["opening_utc"] == 13
    assert summary["2026-11-02"]["opening_utc"] == 14
    assert summary["2026-10-26"]["opening_market_hour"] == summary["2026-11-02"]["opening_market_hour"] == 9
    assert summary["2026-11-23"]["session_count"] == 4 and summary["2026-11-23"]["last_close_market_hour"] == 13
    return summary


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    source_hash = digest(SOURCE)
    with TemporaryDirectory(dir=out) as temp:
        temporary = Path(temp)
        test = Replay(temporary / "wave2.sqlite3")
        missing = test.evaluate("2026-12-08T21:20:00Z", policy=None)
        assert missing["status"] == "no_effective_policy" and not test.db.exists()
        draft = temporary / "draft.json"
        policy = json.loads(POLICY.read_text())
        save(draft, {**policy, "status": "draft"})
        assert test.evaluate("2026-12-08T21:20:00Z", policy=draft)["status"] == "no_effective_policy"
        assert not test.db.exists()
        future = temporary / "future.json"
        save(future, {**policy, "effective_at": "2026-12-09T00:00:00Z"})
        assert test.evaluate("2026-12-08T21:20:00Z", policy=future)["state"]["reason"] == "POLICY_NOT_YET_EFFECTIVE"
        assert not test.db.exists()
        wrong = temporary / "wrong_account.json"
        save(wrong, {**policy, "account_id": "ANOTHER"})
        assert test.evaluate("2026-12-08T21:20:00Z", policy=wrong, expected=2) == "RUN_POLICY_SCOPE_MISMATCH"
        assert test.evaluate("2026-12-08T21:20:00Z", source_digest="0" * 64, expected=2) == "FILE_SHA256_MISMATCH"
        assert not test.db.exists()

        before_close = test.evaluate("2026-12-08T20:59:59Z")["state"]
        assert before_close["sessions"][0]["status"] == "pending_close"
        assert before_close["observed_display_date"] == "2026-12-09"
        assert before_close["observed_market_date"] == "2026-12-08"
        assert len(before_close["sessions"]) == 4
        on_close = test.evaluate("2026-12-08T21:00:00Z")["state"]
        assert on_close["sessions"][0]["status"] == "awaiting_receipt" and on_close["last_verified_at"] is None
        at_due = test.evaluate("2026-12-08T21:15:00Z")
        assert at_due["state"]["sessions"][0]["status"] == "receipt_delayed" and len(at_due["queued"]) == 1
        duplicate_late = test.evaluate("2026-12-08T21:16:00Z")
        assert duplicate_late["queued"] == []
        pending = test.http_readbacks()
        assert pending["inbox"]["pending"] == 1 and pending["inbox"]["messages"] == []

        just_before = test.evaluate("2026-12-11T14:39:59Z")["state"]
        assert just_before["feedback"] is None and just_before["last_verified_at"] is None
        released = test.evaluate("2026-12-11T14:40:00Z")
        assert released["state"]["feedback"]["available_at"] == "2026-12-11T14:40:00Z"
        assert [day["status"] for day in released["state"]["sessions"]] == ["ready", "ready", "ready", "pending_close"]
        assert len(released["queued"]) == 3
        assert all(day["receipt_timing"] == "late" for day in released["state"]["sessions"][:3])
        with ThreadPoolExecutor() as pool:
            closures = list(pool.map(lambda _: test.evaluate("2026-12-11T21:00:00Z"), range(2)))
        assert {row["status"] for row in closures} == {"evaluated", "already_evaluated"}
        assert sorted(len(row["queued"]) for row in closures) == [0, 2]
        friday_closed = next(row for row in closures if row["status"] == "evaluated")
        weekly = friday_closed["state"]["weekly"]
        assert weekly["status"] == "ready" and weekly["expected_sessions"] == 4
        assert (weekly["opening_nav"], weekly["closing_nav"], weekly["fees"], weekly["net_return_pct"]) == (
            "1000.00", "1011.00", "4.00", "1.10000000")
        assert len(friday_closed["queued"]) == 2
        assert test.evaluate("2026-12-11T21:00:00Z")["status"] == "already_evaluated"
        stale = test.evaluate("2026-12-11T20:00:00Z")
        assert stale == {"status": "stale_evaluation", "queued": []}
        with ThreadPoolExecutor() as pool:
            batches = list(pool.map(lambda _: test.execute("deliver"), range(2)))
        assert sorted(len(batch["delivered"]) for batch in batches) == [0, 8]
        first = test.http_readbacks("2026-12-11T14:39:59Z")
        restarted = test.http_readbacks("2026-12-11T14:39:59Z")
        assert first == restarted and first["historical"]["feedback"] is None
        assert first["inbox"]["pending"] == 0 and len(first["inbox"]["messages"]) == 8

        delayed = Replay(temporary / "delayed_week.sqlite3")
        pending_run = "SIM-NEW-CONFIG"
        after_week = delayed.evaluate("2026-12-11T21:14:59Z", run=pending_run)["state"]
        assert after_week["weekly"]["status"] == "awaiting_receipt" and "net_return_pct" not in after_week["weekly"]
        delayed_week = delayed.evaluate("2026-12-11T21:15:00Z", run=pending_run)
        assert delayed_week["state"]["weekly"]["status"] == "receipt_delayed"
        assert delayed.evaluate("2026-12-11T21:16:00Z", run=pending_run)["queued"] == []

        corrected_db = temporary / "portal_revised.sqlite3"
        correction = correction_source(corrected_db)
        not_yet = test.evaluate("2026-12-12T02:59:59Z", source=corrected_db)
        assert not_yet["state"]["weekly"]["closing_nav"] == "1011.00" and not_yet["queued"] == []
        revised = test.evaluate(LATE_CORRECTION, source=corrected_db)
        assert revised["state"]["weekly"]["closing_nav"] == "1010.00"
        assert revised["state"]["weekly"]["net_return_pct"] == "1.00000000"
        revised_friday = revised["state"]["sessions"][-1]
        assert revised_friday["first_source_receipt_at"] == "2026-12-11T14:40:00Z"
        assert revised_friday["publication_at"] == LATE_CORRECTION
        assert revised_friday["receipt_timing"] == "within_deadline"
        assert revised["state"]["feedback"]["report_id"] == correction["report_id"]
        assert len(revised["queued"]) == 2
        assert test.evaluate(LATE_CORRECTION, source=corrected_db)["queued"] == []
        assert len(test.execute("deliver", "--limit", "1")["delivered"]) == 1
        assert test.http_readbacks()["inbox"]["pending"] == 1
        assert len(test.execute("deliver")["delivered"]) == 1
        assert test.execute("deliver")["delivered"] == []
        final = test.http_readbacks("2026-12-11T21:00:00Z")
        assert final == test.http_readbacks("2026-12-11T21:00:00Z")
        assert final["historical"]["weekly"]["closing_nav"] == "1011.00"
        messages = final["inbox"]["messages"]
        kinds = [item["notice"]["kind"] for item in messages]
        assert len({message["notice"]["event_id"] for message in messages}) == len(messages) == 10
        assert kinds.count("weekly_ready") == 1 and kinds.count("correction") == 2
        assert kinds.count("session_late") == 3 and kinds.count("session_ready") == 4
        assert all(item["receipt"]["status"] == "delivered_to_local_inbox" for item in messages)
        assert final["inbox"]["pending"] == 0
        test.db.replace(out / "wave2_demo.sqlite3")
        corrected_db.replace(out / "portal_revised_fixture.sqlite3")
        save(out / "http_readback.json", final)
        save(out / "commands.json", [*test.commands, *delayed.commands])
        receipt = {
            "scope": "synthetic source with actual local CLI, SQLite and HTTP receipt",
            "source_db_sha256": source_hash, "calendar_checks": calendar_checks(),
            "stages": {
                "no_effective_policy_leaves_no_journal": True, "closure_requires_new_york_close": True,
                "market_vs_display_cross_date": {"market": before_close["observed_market_date"],
                                                  "display": before_close["observed_display_date"]},
                "late_receipt": {"at_close": on_close["sessions"][0]["status"],
                                 "at_due": at_due["state"]["sessions"][0]["status"],
                                 "first_visible_feedback": released["state"]["feedback"]["available_at"]},
                "weekly_close": weekly, "weekly_late_without_report": delayed_week["state"]["weekly"]["status"],
                "concurrent_evaluations_queued": sorted(len(item["queued"]) for item in closures),
                "concurrent_delivery_batch_sizes": sorted(len(batch["delivered"]) for batch in batches),
                "same_readback_after_restart": True, "delivered_count": len(messages),
                "weekly_ready_count": kinds.count("weekly_ready"), "correction_count": kinds.count("correction"),
                "weekly_original_nav": final["historical"]["weekly"]["closing_nav"],
                "weekly_corrected_nav": final["latest"]["weekly"]["closing_nav"],
                "pending_after_retry": final["inbox"]["pending"]},
            "delivery_timestamps_use_local_wall_clock": True,
            "feedback_timestamps_use_upstream_replay_clock": True,
        }
    assert digest(SOURCE) == source_hash
    save(out / "verification.json", receipt)
    print(json.dumps(receipt, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
