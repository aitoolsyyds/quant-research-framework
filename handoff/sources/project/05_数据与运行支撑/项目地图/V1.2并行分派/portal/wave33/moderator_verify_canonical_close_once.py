"""Verify a single managed close using native subprocesses, SQLite receipts and Portal HTTP."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parent
V12 = ROOT.parents[1]
PROJECT = ROOT.parents[4]
ENTRY = [sys.executable, "-B", str(ROOT / "moderator_canonical_close_entry.py")]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
HISTORY = V12 / "execution/wave9/source_manifest.json"
LATE = ROOT.parent / "wave29/moderator_canonical_run/actual02/data_support/quote_batches.sqlite3"
THREE = "domains.user_config.managed_close"
FOUR = "domains.historical_performance.managed_close"
ONCE = "domains.historical_performance.managed_close_once"
FIVE = "domains.data_support.close_batches"
SOURCE = "sharadar-local-subscribed-stocks"
PRIOR = "2026-12-04"
MONDAY = "2026-12-07"
OLD = "b0dad79ee339a98560889c0b75e78ed5d2a7680e519cd79146a3fc9f78e998b0"
BATCH_CLOCK = "2026-12-08T05:57:34.992972Z"
HTTP = build_opener(ProxyHandler({}))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def previous(at):
    return (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def sqlite_rows(path, query, args=()):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        return db.execute(query, args).fetchall()


def counts(state):
    native = sqlite_rows(state / "policies.sqlite3", "SELECT count(*) FROM portal_records WHERE kind=?",
                         ("03_managed_daily_close",))[0][0]
    path = state / "admitted_history.sqlite3"
    reports = dict(sqlite_rows(path, "SELECT kind,count(*) FROM portal_records GROUP BY kind")) if path.exists() else {}
    return native, reports.get("managed_day_close_report", 0), reports.get("managed_day_close_source", 0)


class Verify:
    def __init__(self, output):
        self.output = output
        self.actions = []
        self.processes = []

    def record(self, item):
        self.actions.append(item)
        write(self.output / "requests.json", self.actions)

    def cli(self, name, args, *, code=0, direct=False):
        command = [sys.executable, "-B", "-m", *map(str, args)] if direct else [*ENTRY, *map(str, args)]
        job = subprocess.run(command, capture_output=True, timeout=25, text=True, cwd=ENGINE if direct else PROJECT)
        path = self.output / (name + ".stdout")
        path.write_text(job.stdout)
        if job.stderr:
            (self.output / (name + ".stderr")).write_text(job.stderr)
        self.record({"name": name, "command": command, "exit": job.returncode, "expected_exit": code,
                     "body": path.name, "sha256": digest(path)})
        assert job.returncode == code, (name, job.returncode, job.stdout, job.stderr)
        return json.loads(job.stdout) if job.stdout.strip() else None

    @contextmanager
    def serve(self, name, state, args=()):
        command = [*ENTRY, *map(str, args), "serve", "--port", "0", "--state-dir", str(state),
                   "--research-close-source", str(HISTORY)]
        logfile = self.output / f"{name}_serve.log"
        with logfile.open("w") as log:
            p = subprocess.Popen(command, cwd=PROJECT, stderr=log, stdout=subprocess.PIPE, text=True)
            try:
                line = p.stdout.readline()
                assert line.startswith("Investment OS: http://127.0.0.1:"), (line, logfile.read_text())
                base = line.strip().split("Investment OS: ", 1)[1].removesuffix("/apps/web/")
                yield base
            finally:
                if p.poll() is None:
                    p.terminate()
                tail, _ = p.communicate(timeout=10)
                log.write(tail)
                self.processes.append({"name": name, "command": command, "pid": p.pid,
                                       "exit": p.returncode, "log": logfile.name})
                write(self.output / "processes.json", self.processes)
            assert p.returncode == -15

    def http(self, name, base, *, strategy, date, reported, period="day", run=None, code=200):
        args = {"strategy": strategy, "date": date, "reported_at": reported, "period": period}
        if run:
            args["managed_run"] = run
        url = base + "/api/research-close?" + urlencode(args)
        try:
            with HTTP.open(url, timeout=15) as r:
                raw, status = r.read(), r.status
        except HTTPError as e:
            raw, status = e.read(), e.code
        path = self.output / (name + ".json")
        path.write_bytes(raw)
        self.record({"name": name, "url": url, "http": status, "expected_http": code, "body": path.name,
                     "sha256": digest(path)})
        assert status == code, (name, status, raw)
        return json.loads(raw)

    def actual_fixture(self, scenario, *, missing=False):
        state = self.output / scenario
        args = ["--seed-actual", state]
        if missing:
            args.append("--missing")
        info = self.cli(scenario + "_fixture", args)
        spec = read(Path(info["registry"]))
        assert spec["runs"][info["run"]]["source_scope"] == "isolated_managed_close_control"
        shutil.copyfile(LATE, state / "data_support/quote_batches.sqlite3")
        return state, info, ["--registry", info["registry"]]

    def once(self, name, state, info, route, day, cutoff, *, code=0, stop=None):
        args = list(route)
        if stop:
            args.extend(["--stop-at", stop, "--marker", self.output / f"{name}_SIGKILL.json"])
        return self.cli(name, [*args, ONCE, "--state-dir", state, "--source", SOURCE, "--run-id", info["run"],
                              "--session", day, "--quote-as-of", cutoff, "--isolated-batch-control"], code=code)

    def originals(self):
        # Unmodified worker status reads the existing sealed historical plan's receipts.
        worker = V12 / "execution/wave12"
        state = worker / "moderator_recheck/worker_state"
        result = read(worker / "moderator_recheck/all_closed_from_real_worker.json")
        command = [sys.executable, "-B", str(worker / "worker.py"), "read", "--state", str(state),
                   "--reported-at", result["reported_at"]]
        path = state / "worker.sqlite3"
        old = digest(path)
        job = subprocess.run(command, cwd=PROJECT, capture_output=True, timeout=15, text=True)
        (self.output / "original_05_worker_stdout.json").write_text(job.stdout)
        self.record({"name": "original_05_worker_status", "command": command, "exit": job.returncode,
                     "expected_exit": 0, "stderr": job.stderr})
        assert job.returncode == 0 and json.loads(job.stdout) == result and digest(path) == old
        rejected = self.cli("canonical_empty_registry", [ONCE, "--state-dir", self.output / "no_state_created",
                             "--source", SOURCE, "--run-id", OLD, "--session", MONDAY, "--quote-as-of", BATCH_CLOCK],
                            code=2, direct=True)
        assert rejected["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
        assert not (self.output / "no_state_created").exists()
        return result["worker"]["mode"]

    def statuses(self):
        state, info, cli = self.actual_fixture("actual_delayed")
        wait = self.once("previous_session_needed_before_03", state, info, cli, MONDAY, BATCH_CLOCK, code=3)
        assert wait["status"] == "awaiting_prior_native_close" and wait["expected_session"] == PRIOR
        assert counts(state) == (0, 0, 0)
        early = self.once("fixed_cutoff_before_core_close", state, info, cli, MONDAY,
                          "2026-12-07T20:59:59.999999Z", code=3)
        assert early["status"] == "not_due" and counts(state) == (0, 0, 0)
        weekend = self.once("known_weekend", state, info, cli, "2026-12-12", BATCH_CLOCK, code=2)
        assert weekend["status"] == "not_trading_session"
        uncovered = self.once("calendar_coverage_boundary", state, info, cli, "2027-01-04", BATCH_CLOCK, code=2)
        assert uncovered["status"] == "calendar_not_covered"
        ignored_run = self.cli("isolated_run_not_admitted_to_default_mode", [*cli, ONCE, "--state-dir", state,
                    "--source", SOURCE, "--run-id", info["run"], "--session", MONDAY, "--quote-as-of", BATCH_CLOCK], code=2)
        assert ignored_run["reason"] == "MANAGED_CLOSE_BATCH_RUN_SCOPE_MISMATCH"
        authority_mismatch = self.cli("incorrect_source_before_writes", [*cli, ONCE, "--state-dir", state,
                      "--source", "other", "--run-id", info["run"], "--session", MONDAY, "--quote-as-of",
                      BATCH_CLOCK, "--isolated-batch-control"], code=2)
        assert authority_mismatch["reason"] == "MANAGED_CLOSE_BATCH_SOURCE_MISMATCH" and counts(state) == (0, 0, 0)
        baseline = self.once("prior_native_close_allowed_without_publish", state, info, cli, PRIOR, BATCH_CLOCK, code=3)
        assert baseline["status"] == "awaiting_prior_native_close" and baseline["native_close"]["status"] == "closed"

        cutoff_before = previous(BATCH_CLOCK)
        args = ["--session", MONDAY, "--state", state / "data_support"]
        not_seen = self.cli("05_native_late_before", [*cli, FIVE, "read-session", "--as-of", cutoff_before, *args], code=2)
        seen = self.cli("05_native_receipt_at_its_original_cutoff", [*cli, FIVE, "read-session", "--as-of", BATCH_CLOCK, *args])
        assert not_seen["reason"] == "CLOSE_BATCH_NOT_VISIBLE" and len(seen["revisions"]) == 2
        first = self.once("real_05_late_03_kept_no_04", state, info, cli, MONDAY, cutoff_before, code=3)
        again = self.once("same_early_cutoff_still_pending", state, info, cli, MONDAY, cutoff_before, code=3)
        assert first["status"] == again["status"] == "awaiting_05_quote_receipt"
        assert again["native_close"] == {**first["native_close"], "status": "replayed"} and counts(state) == (2, 0, 0)
        recovered = self.once("advance_quote_cutoff_publish_same_03", state, info, cli, MONDAY, BATCH_CLOCK)
        assert recovered["native_close"] == again["native_close"] and counts(state) == (2, 1, 1)
        state2, no_mark, cli2 = self.actual_fixture("actual_missing_mark", missing=True)
        self.once("setup_uncovered_previous_close", state2, no_mark, cli2, PRIOR, BATCH_CLOCK, code=3)
        missing = self.once("real_05_incomplete_held_mark_coverage", state2, no_mark, cli2, MONDAY, BATCH_CLOCK, code=3)
        assert missing["status"] == "awaiting_05_held_mark_coverage" and counts(state2) == (2, 0, 0)
        return recovered

    def crash_recovery(self):
        state, info, cli = self.actual_fixture("actual_interrupted")
        anchor = self.once("prior_close_for_crash_scenario", state, info, cli, PRIOR, BATCH_CLOCK, code=3)
        prior = anchor["native_close"]["ledger_snapshot_id"]
        self.once("kill_after_native_03_commit", state, info, cli, MONDAY, BATCH_CLOCK, code=-9, stop="after_03")
        assert counts(state) == (2, 0, 0)
        original_03 = self.cli("read_native_03_after_kill", [*cli, THREE, "--policy-db", state / "policies.sqlite3",
                               "read", "--run-id", info["run"], "--session", MONDAY, "--closed-at", info["closes"][MONDAY],
                               "--expected-policy-id", info["policy"], "--expected-ledger-id", prior])
        same_close = original_03["receipt"]
        self.once("kill_after_original_04_commit", state, info, cli, MONDAY, BATCH_CLOCK, code=-9, stop="after_04")
        assert counts(state) == (2, 1, 1)
        original_04, = sqlite_rows(state / "admitted_history.sqlite3", "SELECT body FROM portal_records WHERE kind=?",
                                   ("managed_day_close_report",))
        original_04 = json.loads(original_04[0])
        hashes = {str(f.relative_to(state)): digest(f) for f in state.rglob("*.sqlite3")}
        recovered = self.once("restart_recovers_both_receipts", state, info, cli, MONDAY, BATCH_CLOCK)
        later_cutoff = self.once("new_cutoff_same_05_version_no_rewrite", state, info, cli, MONDAY, now())
        assert recovered["native_close"]["ledger_snapshot_id"] == same_close["ledger_snapshot_id"]
        assert recovered["native_close"]["recorded_at"] == same_close["recorded_at"]
        assert recovered["native_close"]["status"] == "replayed"
        daily = recovered["daily_report"]
        assert daily["registered_at"] == original_04["registered_at"] and daily["report_id"] == original_04["report"]["report_id"]
        assert daily["quote_cutoff"] == BATCH_CLOCK < same_close["recorded_at"] < daily["registered_at"]
        assert later_cutoff["daily_report"] == daily and later_cutoff["quote_cutoff_requested"] > BATCH_CLOCK
        assert recovered["week"]["missing_sessions"] == ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
        assert recovered["week"] == later_cutoff["week"]
        # The old CLI still enforces one cutoff for both upstream receipts.
        earlier = self.cli("existing_04_cli_keeps_original_single_cutoff", [*cli, FOUR, "--state-dir", state, "--source", SOURCE,
                         "--run-id", info["run"], "--session", MONDAY, "--batch-as-of", BATCH_CLOCK,
                         "--isolated-batch-control"], code=2)
        assert earlier["reason"] == "MANAGED_CLOSE_BATCH_NATIVE_RECEIPT_NOT_YET_VISIBLE"
        with self.serve("actual_reopened", state, cli) as base:
            portal = dict(strategy=info["strategy"], date=MONDAY, run=info["run"])
            hidden = self.http("actual_day_before_publication", base, **portal, reported=previous(daily["registered_at"]))
            assert hidden["phase"] == "pending" and hidden["metrics"] is None
            published = self.http("actual_day_original_portal_at_publication", base, **portal, reported=daily["registered_at"])
            assert published["managed_close"] == original_04
            week = self.http("actual_week_original_portal_at_publication", base, **portal, reported=daily["registered_at"], period="week")
            assert week["status"] == recovered["week"]["status"] and week["missing_sessions"] == recovered["week"]["missing_sessions"]
        assert hashes == {key: digest(state / key) for key in hashes}
        write(self.output / "financial_db_hashes_after_replay.json", hashes)
        return recovered

    def week(self):
        state = self.output / "synthetic_week"
        info = self.cli("synthetic_fixture", ["--seed-synthetic", state])
        marks = state / "synthetic_quotes.json"
        days = ["2021-11-18", "2021-11-19", "2021-11-22", "2021-11-23", "2021-11-24", "2021-11-26"]
        received = now()
        write(marks, {day: [{"registered_at": received, "price": str(10+i)}] for i, day in enumerate(days)})
        cutoff = now()
        cli = ["--registry", info["registry"], "--synthetic-quotes", marks]
        self.once("synthetic_first_native", state, info, cli, days[0], cutoff, code=3)
        result = None
        for day in days[1:]:
            result = self.once("synthetic_once_" + day, state, info, cli, day, cutoff)
        assert result["scope"] == "isolated_05_managed_close_control" and result["scheduled_close_at"] == "2021-11-26T18:00:00Z"
        assert result["week"]["status"] == "ready" and result["week"]["missing_sessions"] == []
        assert counts(state) == (6, 5, 5)
        holiday = self.once("explicit_nyse_holiday", state, info, cli, "2021-11-25", cutoff, code=2)
        assert holiday["status"] == "not_trading_session"
        repeated = self.once("synthetic_complete_retry", state, info, cli, days[-1], cutoff)
        assert result["daily_report"] == repeated["daily_report"] and result["week"] == repeated["week"]
        payload = read(marks)
        payload[days[-1]].append({"registered_at": now(), "price": "16"})
        write(marks, payload)
        old = self.once("same_quote_cutoff_keeps_old_revision", state, info, cli, days[-1], cutoff)
        assert old["daily_report"] == result["daily_report"] and old["week"] == result["week"]
        new_cutoff = now()
        renewed = self.once("advance_cutoff_for_synthetic_05_correction", state, info, cli, days[-1], new_cutoff)
        assert renewed["native_close"] == repeated["native_close"]
        assert renewed["daily_report"]["revision"] == 2
        assert renewed["daily_report"]["supersedes"] == result["daily_report"]["receipt_id"]
        assert renewed["week"]["period_version"] != result["week"]["period_version"]
        assert counts(state) == (6, 6, 6)
        with self.serve("synthetic_reopened", state, cli) as base:
            q = dict(period="week", date="2021-11-22", strategy=info["strategy"], run=info["run"])
            exact = self.http("full_week_original_portal_at_first_complete_time", base, **q,
                              reported=result["daily_report"]["registered_at"])
            before = self.http("weekly_withheld_before_last_original_04_release", base, **q,
                               reported=previous(result["daily_report"]["registered_at"]))
            assert before["phase"] == "pending" and before["missing_sessions"] == [days[-1]]
            assert exact["metrics"] == {"opening_nav": "102.00", "closing_nav": "110.00",
                                        "net_return_pct": "7.84313725", "fees": "0.00"}
            corrected = self.http("later_revision_week_visible_at_new_04_release", base, **q,
                                  reported=renewed["daily_report"]["registered_at"])
            assert corrected["metrics"]["closing_nav"] == "112.00"
            assert corrected["period_version"] == renewed["week"]["period_version"]
            assert corrected["ledger_snapshot_id"] == exact["ledger_snapshot_id"]
            assert exact["period_version"] == result["week"]["period_version"]
            assert exact["managed_week"]["holidays"][0]["date"] == "2021-11-25"
            assert exact["ledger_snapshot_id"] == result["native_close"]["ledger_snapshot_id"]
        return {"once": result, "portal_metrics": exact["metrics"], "correction": renewed,
                "corrected_metrics": corrected["metrics"]}

    def historical(self):
        state = self.output / "history"
        shutil.copytree(ROOT.parent / "wave32/baseline_original_state", state)
        with self.serve("historical_regression", state) as base:
            old = self.http("unchanged_legacy_week", base, strategy="combined", date="2021-06-07",
                            reported="2026-12-07T16:07:28.595070Z", period="week")
            legacy = self.http("unchanged_existing_managed_day", base, strategy="mom12m", date="2021-06-11",
                               reported="2026-12-08T04:17:09.301279Z", run=OLD)
            assert old["metrics"]["closing_nav"] == "2045.57"
            assert legacy == read(ROOT.parent / "wave32/original_day.json")
        return {"week": old["metrics"], "day_receipt": legacy["managed_close"]["receipt_id"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    arg = parser.parse_args()
    directory = arg.output.resolve()
    assert directory.is_relative_to(ROOT)
    directory.mkdir()
    check = Verify(directory)
    result = {"original_worker": check.originals(), "late_05": check.statuses(),
              "real_05_crash_recovery": check.crash_recovery(), "synthetic_full_week": check.week(),
              "historical_regression": check.historical()}
    write(directory / "summary.json", {**result, "checks": len(check.actions), "services": check.processes})
    print(f"PASS {len(check.actions)} commands and requests, {len(check.processes)} Portal processes")


if __name__ == "__main__":
    main()
