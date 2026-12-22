"""Run published HTTP history, historical close reconciliation and durable recovery."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import urlopen

from historical_close import (ACTIONS, CALENDAR, DISPLAY_TIMEZONE, HERE, MANIFEST, MASTER, NYSE_PDF, STOCKS,
                              calendar_weeks, corporate_actions, independent_replay, ledger_inputs, prices_for,
                              strict_week, sourced_week, file_sha256, instant, timestamp)


WAVE3 = HERE.parent / "wave3"
VALUE_SCOPE = "historical_research_only"


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def utc_now():
    return timestamp(datetime.now(timezone.utc).isoformat())


@contextmanager
def published_service(commands):
    cli = [sys.executable, "-B", str(WAVE3 / "serve.py"), "--port", "0"]
    with subprocess.Popen(cli, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as service:
        try:
            url = service.stdout.readline().strip()
            assert url.startswith("http://127.0.0.1:") and url.endswith("/apps/web/research-history"), url
            yield url.removesuffix("/apps/web/research-history")
        finally:
            service.terminate()
            _, diagnostics = service.communicate(timeout=5)
            commands.append({"command": cli, "exit_code": service.returncode,
                             "intentional": "SIGTERM after HTTP readback", "stderr": diagnostics})
    assert service.returncode == -15


def read_reports(base, histories):
    result = {}
    for key, history in histories.items():
        release = history["original_publication"]["feedback_available_at"]
        earlier = (instant(release) - timedelta(microseconds=1)).isoformat()
        historical_at = history["performance"]["valuation_as_of"]
        portal = {}
        for role, decision in (("valuation", historical_at), ("before_release", earlier), ("at_release", release)):
            url = f"{base}/api/research-history/{key}?" + urlencode({"decision_at": decision})
            with urlopen(url, timeout=5) as response:
                assert response.status == 200
                data = json.load(response)
            if role != "at_release":
                assert data["feedback"] == {"status": "not_yet_available"} and data["report"] is None
            else:
                assert data["report"]["report_id"] == history["performance"]["report_id"]
                assert data["report"]["source_ledger_id"] == history["performance"]["source_ledger_id"]
                assert data["feedback"]["feedback"]["available_at"] == release
                assert data["feedback"]["feedback"]["availability_clock"] == "wall_clock_utc"
                assert data["config"] == history["config"]
            portal[role] = data
        result[key] = portal
    return result


def independent_checks(states, histories, calendar, rows):
    sessions = [calendar["anchor"], *calendar["sessions"]]
    expected = {key: independent_replay(histories[key]["original_ledger"], sessions, rows)
                for key in ("mom12m", "assetgrowth")}
    expected["combined"] = {row["date"]: tuple(a + b for a, b in zip(expected["mom12m"][row["date"]],
                                                                    expected["assetgrowth"][row["date"]]))
                            for row in sessions}
    result = []
    for key, state in states.items():
        for snapshot in [state["opening_snapshot"], *state["session_snapshots"]]:
            nav, fees = expected[key][snapshot["date"]]
            assert (Decimal(snapshot["nav_exact"]), Decimal(snapshot["fees_to_date"])) == (nav, fees)
            result.append({"strategy": key, "date": snapshot["date"], "independent_nav": str(nav),
                           "independent_fees_to_date": str(fees), "difference": "0"})
        for left, right in zip(sessions, state["session_snapshots"]):
            lhs, lhs_fees = expected[key][left["date"]]
            rhs, rhs_fees = expected[key][right["date"]]
            assert right["daily_return_status"] == "ready"
            assert (right["opening_nav"], right["closing_nav"], right["fees_in_session"], right["daily_net_return_pct"]) == (
                f"{lhs:.2f}", f"{rhs:.2f}", f"{rhs_fees - lhs_fees:.2f}", f"{(rhs / lhs - 1) * 100:.8f}")
        start, end = sessions[0]["date"], sessions[-1]["date"]
        first, fees_start = expected[key][start]
        last, fees_end = expected[key][end]
        assert (state["opening_nav"], state["closing_nav"], state["fees"], state["net_return_pct"]) == (
            f"{first:.2f}", f"{last:.2f}", f"{fees_end - fees_start:.2f}", f"{(last / first - 1) * 100:.8f}")
    return result


def journal_document(key, history, week, published_api, observed_at):
    report, run = history["performance"], history["run"]
    week_row = {**week, "valuation_as_of": week["closing_snapshot"]["valuation_as_of"],
                "event_upper_seq": week["closing_snapshot"]["last_ledger_event_seq"],
                "report_id": report["report_id"]}
    session_rows = [
        {**row, "key": row["date"], "fees": row["fees_in_session"], "net_return_pct": row["daily_net_return_pct"],
         "event_upper_seq": row["last_ledger_event_seq"], "report_id": report["report_id"]}
        for row in week["session_snapshots"]
    ]
    return {"status": "evaluated", "scope": VALUE_SCOPE, "strategy": key, "run_id": run["run_id"],
            "account_id": run["account_id"], "strategy_id": run["strategy_id"], "config_id": run["config_id"],
            "policy_id": "research_close_weekly_local_validation", "week": week["key"], "as_of": observed_at,
            "last_verified_at": observed_at, "sessions": session_rows,
            "weekly": week_row, "baseline_feedback": published_api["feedback"]}


class Runner:
    def __init__(self, db, commands):
        self.db = db
        self.commands = commands

    def cli(self, *args):
        return [sys.executable, "-B", str(HERE / "replay_journal.py"), "--db", str(self.db), *args]

    def run(self, *args):
        command = self.cli(*args)
        result = subprocess.run(command, text=True, capture_output=True)
        self.commands.append({"command": command, "exit_code": result.returncode, "stderr": result.stderr})
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def interrupt(self, request):
        command = self.cli("interrupt-before-commit", "--request", str(request))
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as process:
            try:
                observed = process.stdout.readline().strip()
                assert observed == "STAGED_BEFORE_COMMIT", observed
            finally:
                process.kill()
                _, stderr = process.communicate(timeout=5)
            self.commands.append({"command": command, "exit_code": process.returncode,
                                  "intentional": "SIGKILL after observation and notice staged before commit",
                                  "observed": observed, "stderr": stderr})
        assert process.returncode == -9


def reject_unavailable(history, calendar, rows, ready_at):
    earlier = (instant(ready_at) - timedelta(microseconds=1)).isoformat()
    try:
        sourced_week(history, calendar, rows, source_ready_at=ready_at, at=earlier)
    except ValueError as err:
        assert str(err) == "RESEARCH_CLOSE_SNAPSHOT_NOT_AVAILABLE"
        return str(err)
    raise AssertionError("Research-close snapshot was visible before its preparation time")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    commands = []
    histories = ledger_inputs()
    with published_service(commands) as base:
        initial = read_reports(base, histories)
    calendars = list(calendar_weeks())
    rows, mapping, source_audit = prices_for(histories, calendars, json.loads(MANIFEST.read_bytes()))
    actions = corporate_actions(histories, calendars, mapping)
    available_at = utc_now()
    assert all(instant(available_at) >= instant(value["at_release"]["feedback"]["feedback"]["available_at"])
               for value in initial.values())
    strict, weeks, reconciled, requests = {}, {}, [], []
    for calendar in calendars:
        week = calendar["key"]
        strict[week], weeks[week] = {}, {}
        for key, history in histories.items():
            api = initial[key]["at_release"]
            strict[week][key] = strict_week(api, calendar, available_at)
            assert strict[week][key]["missing_close_dates"] == strict[week][key]["expected_close_dates"]
            calculation = sourced_week(history, calendar, rows, source_ready_at=available_at, at=available_at)
            assert calculation["status"] == "ready"
            weeks[week][key] = calculation
            request = journal_document(key, history, calculation, api, available_at)
            path = out / f"{week}_{key}.json"
            write(path, request)
            requests.append(path)
        reconciled.extend(independent_checks(weeks[week], histories, calendar, rows))
    denied_at_earlier = reject_unavailable(histories["combined"], calendars[0], rows, available_at)
    no_price = sourced_week(histories["mom12m"], calendars[0], {}, source_ready_at=available_at, at=available_at)
    assert no_price["status"] == "insufficient_close_data" and "net_return_pct" not in no_price
    write(out / "no_price_receipt.json", no_price)
    write(out / "published_only_missing.json", strict)
    write(out / "comparison.json", reconciled)

    with TemporaryDirectory(dir=out) as scratch:
        journal = Runner(Path(scratch) / "historical_weeks.sqlite3", commands)
        result = journal.run("apply", "--request", str(requests[0]))
        assert result["status"] == "evaluated" and len(result["queued"]) == 1
        before = journal.run("read")
        journal.interrupt(requests[1])
        after_kill = journal.run("read")
        assert before == after_kill and len(after_kill["pending"]) == 1 and len(after_kill["observations"]) == 1
        for request in requests[1:]:
            result = journal.run("apply", "--request", str(request))
            assert result["status"] == "evaluated" and len(result["queued"]) == 1
        after_restore = journal.run("read")
        for request in requests:
            retry = journal.run("apply", "--request", str(request))
            assert retry["status"] == "already_evaluated" and retry["queued"] == []
        assert after_restore == journal.run("read") and after_restore["integrity_check"] == "ok"
        later = json.loads(requests[0].read_bytes())
        later["as_of"] = utc_now()
        assert instant(later["as_of"]) > instant(available_at)
        later_path = out / "later_duplicate_week.json"
        write(later_path, later)
        reapplied = journal.run("apply", "--request", str(later_path))
        assert reapplied["status"] == "evaluated" and reapplied["queued"] == []
        after_later = journal.run("read")
        assert len(after_later["observations"]) == len(after_restore["observations"]) + 1
        assert after_later["pending"] == after_restore["pending"] and after_later["inbox_rows"] == 0
        assert len(after_restore["observations"]) == len(after_restore["pending"]) == 6
        assert after_restore["inbox_rows"] == 0
        assert len({item["event_id"] for item in after_restore["pending"]}) == 6
        journal.db.replace(out / "historical_weeks.sqlite3")
        write(out / "pending_readback.json", after_later)

    with published_service(commands) as base:
        assert initial == read_reports(base, histories)
    source_binding = {str(path): file_sha256(path) for path in (MANIFEST, MASTER, ACTIONS, CALENDAR, NYSE_PDF)}
    source_binding[str(STOCKS)] = source_audit["parquet_sha256"]
    wave3_sources = json.loads((WAVE3 / "sources.json").read_bytes())
    original_directory = HERE.parents[2] / "V1.2中控联调"
    for row in wave3_sources:
        for name, digest_key in (("history.sqlite3", "db_sha256"), ("portal_receipt.json", "receipt_sha256")):
            path = original_directory / row["directory"] / name
            assert file_sha256(path) == row[digest_key]
            source_binding[str(path)] = row[digest_key]
    write(out / "verification.json", {
        "status": "PASS", "scope": "historical research only; independently marked closes and live existing Portal reads",
        "calendar": calendars, "source_sha256": source_binding, "quotes": source_audit, "held_actions": actions,
        "supplemental_inputs_prepared_at": available_at,
        "supplemental_state_verified_after_commit_at": utc_now(),
        "research_close_cutoff_rejection": denied_at_earlier,
        "wave3_http_same_after_restart": True,
        "abrupt_termination_rolled_back": True, "duplicate_week_runs_no_new_entries": True,
        "pending_notifications": 6, "delivered_notifications": 0,
        "independent_snapshot_checks": len(reconciled), "independent_daily_return_and_fee_checks": 24,
        "weeks": {key: {strategy: {field: result[field] for field in (
            "opening_nav", "closing_nav", "fees", "net_return_pct", "status")}
            for strategy, result in body.items()} for key, body in weeks.items()},
        "upstream_feedback": {key: {stage: response["feedback"] for stage, response in phases.items()}
                              for key, phases in initial.items()},
        "commands": commands,
        "client_time": datetime.now(DISPLAY_TIMEZONE).isoformat(),
    })
    print("PASS: two historical holiday weeks, 30 exact independent snapshot comparisons, 6 pending, zero sent.")
    for week, result in weeks.items():
        for strategy, value in result.items():
            print(week, strategy, value["opening_nav"], value["closing_nav"], value["fees"], value["net_return_pct"])


if __name__ == "__main__":
    main()
