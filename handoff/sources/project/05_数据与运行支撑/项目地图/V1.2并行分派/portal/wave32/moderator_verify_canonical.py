"""Exercise the candidate by native subprocesses and the Portal's loopback HTTP route."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import argparse
import hashlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

from moderator_canonical_week_entry import PROJECT, V12, WAVE, read, save, sha, ref


CLI03 = "domains.user_config.managed_close"
CLI04 = "domains.historical_performance.managed_close"
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
HISTORY = V12 / "execution/wave9/source_manifest.json"
ENTRY = [sys.executable, "-B", str(WAVE / "moderator_canonical_week_entry.py")]
WEEK = "2021-11-22"
DAYS = (WEEK, "2021-11-23", "2021-11-24", "2021-11-26")
ANCHOR = "2021-11-19"
MARKS = dict(zip(("2021-11-18", ANCHOR, *DAYS),
                 ("9.75", "10.001337", "11.001002", "12.333333", "14.000004", "15.222222"), strict=True))


def clock():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def preceding(iso):
    return (datetime.fromisoformat(iso) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


class Acceptance:
    def __init__(self, output):
        self.output = output
        self.results = []
        self.servers = []

    def record(self, item):
        self.results.append(item)
        self.flush()

    def flush(self):
        save(self.output / "requests.json", self.results)
        save(self.output / "processes.json", self.servers)

    def cli(self, name, argv, expect=0):
        argv = [str(arg) for arg in argv]
        process = subprocess.run(argv, cwd=PROJECT, capture_output=True, text=True, timeout=25)
        (self.output / f"{name}.stdout").write_text(process.stdout)
        if process.stderr:
            (self.output / f"{name}.stderr").write_text(process.stderr)
        self.record({"name": name, "command": argv, "exit": process.returncode, "expected_exit": expect,
                     "body": f"{name}.stdout"})
        assert process.returncode == expect, (name, process.stdout, process.stderr)
        return json.loads(process.stdout)

    @contextmanager
    def serve(self, label, state, *, registry=None, quote=None, candidate=True):
        prefix = ENTRY if candidate else [sys.executable, "-B"]
        if registry:
            prefix = [*prefix, "--registry", str(registry)]
        if quote:
            prefix = [*prefix, "--synthetic-quotes", str(quote)]
        args = [*prefix, "serve" if candidate else "serve.py", "--port", "0", "--state-dir", str(state),
                "--research-close-source", str(HISTORY)]
        path = self.output / f"{label}.serve.log"
        with path.open("w") as log:
            child = subprocess.Popen(args, cwd=PROJECT if candidate else ENGINE, stdout=subprocess.PIPE,
                                     stderr=log, text=True)
            meta = {"stage": label, "pid": child.pid, "command": args, "log": path.name}
            try:
                line = child.stdout.readline()
                log.write(line)
                log.flush()
                host = re.search(r"http://127\.0\.0\.1:\d+", line)
                assert host, (args, path.read_text())
                meta["url"] = host[0]
                yield host[0]
            finally:
                child.terminate()
                meta["exit"] = child.wait(timeout=8)
                self.servers.append(meta)
                self.flush()
                child.stdout.close()

    def http(self, name, host, path, query=None, expect=200):
        url = host + path + (("?" + urlencode(query)) if query else "")
        try:
            with urlopen(url, timeout=30) as response:
                status, raw, kind = response.status, response.read(), response.headers.get_content_type()
        except HTTPError as error:
            status, raw, kind = error.code, error.read(), error.headers.get_content_type()
        ext = {"application/json": "json", "text/html": "html"}.get(kind, "txt")
        p = self.output / f"{name}.{ext}"
        p.write_bytes(raw)
        self.record({"name": name, "request": url, "http": status, "expected_http": expect,
                     "body": p.name, "sha256": sha(p)})
        assert status == expect, (name, status, raw)
        return json.loads(raw) if ext == "json" else raw.decode()

    def week(self, name, host, run, asof, *, strategy="mom12m", monday=WEEK, expect=200):
        return self.http(name, host, "/api/research-close",
                         {"strategy": strategy, "period": "week", "date": monday, "managed_run": run,
                          "reported_at": asof}, expect=expect)

    def fixture(self, kind):
        state = self.output / ("state_" + kind)
        initialized = self.cli(f"{kind}_03_seed", [*ENTRY, "--seed", state])
        registry = Path(initialized["registry"])
        q = state / "synthetic_quotes.json"
        save(q, {day: [{"registered_at": clock(), "price": price}] for day, price in MARKS.items()})
        prefix = [*ENTRY, "--registry", registry]
        last = initialized["last_ledger_id"]
        receipts = {}
        for i, date in enumerate(("2021-11-18", ANCHOR, *DAYS)):
            args = ["--policy-db", state / "policies.sqlite3", "close", "--run-id", initialized["run"],
                    "--session", date, "--closed-at", initialized["calendar"][date],
                    "--expected-policy-id", initialized["policy"], "--expected-ledger-id", last]
            result = self.cli(f"{kind}_03_close_{date}", [*prefix, CLI03, *args])
            receipts[date] = result["receipt"]
            last = result["receipt"]["ledger_snapshot_id"]
            if date == DAYS[0]:
                row = self.cli(f"{kind}_03_append", [*prefix, "--seed", state, "--append-event", kind])
                last = row["ledger_id"]
            if date == DAYS[-1]:
                args[2] = "read"
                reopened = self.cli(f"{kind}_03_read_last", [*prefix, CLI03, *args])
                assert reopened["receipt"] == receipts[date]
        reports = {}
        for date in DAYS[:-1]:
            reports[date] = self.publish(kind + "_04_day_" + date, state, registry, q, initialized["run"], date)
        return state, initialized["run"], registry, q, reports, receipts

    def publish(self, label, state, registry, q, run, day, cutoff=None):
        cmd = [*ENTRY, "--registry", registry]
        if q:
            cmd.extend(["--synthetic-quotes", q])
        return self.cli(label, [*cmd, CLI04, "--state-dir", state, "--source", "sharadar-local-subscribed-stocks",
                               "--run-id", run, "--session", day, "--batch-as-of", cutoff or clock(),
                               "--isolated-batch-control"])


def db_hashes(state):
    return {path.name: sha(path) for path in sorted(state.glob("*.sqlite3"))}


def assert_metrics(week, receipts, close_mark):
    opening = Decimal(80) + 2 * Decimal(MARKS[ANCHOR])
    ending = Decimal("66.88") + 3 * Decimal(close_mark)
    expected = {"opening_nav": format(opening, ".2f"), "closing_nav": format(ending, ".2f"),
                "net_return_pct": format(((ending / opening) - 1) * 100, ".8f"), "fees": "1.12"}
    assert week["metrics"] == expected, (week["metrics"], expected)
    actual = receipts[DAYS[-1]]
    assert (week["ledger_snapshot_id"], week["ledger_event_upper_seq"]) == (
        actual["ledger_snapshot_id"], actual["event_upper_seq"])
    assert week["valuation_as_of"] == "2021-11-26T18:00:00Z"
    assert week["original_report"]["source_ledger_id"] == actual["ledger_snapshot_id"]
    assert len(week["original_report"]["valuations"]) == 5
    assert "mark" not in week["original_report"]["valuations"][-1]


def amend_quote(q, day, price):
    quotes = read(q)
    at = clock()
    quotes[day].append({"registered_at": at, "price": price})
    save(q, quotes)
    return at


def alter_binding(state, receipt, field, bad_value):
    path = state / "admitted_history.sqlite3"
    with sqlite3.connect(path) as db:
        ddl = db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        for table, in ddl:
            columns = {c[1] for c in db.execute(f"PRAGMA table_info({table})")}
            if {"kind", "id", "body", "digest"} <= columns:
                row = db.execute(f"SELECT body FROM {table} WHERE kind=? AND id=?",
                                 ("managed_day_close_report", receipt)).fetchone()
                if row is None:
                    continue
                body = json.loads(row[0])
                body[field] = bad_value
                data = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
                db.execute(f"UPDATE {table} SET body=?,digest=? WHERE kind=? AND id=?",
                           (data, hashlib.sha256(data.encode()).hexdigest(), "managed_day_close_report", receipt))
                return
    raise AssertionError(ddl)


def synthetic_suite(t):
    state, run, registry, q, daily, receipts = t.fixture("rebalance")
    with t.serve("isolated_first", state, registry=registry, quote=q) as h:
        initial = t.week("all_before_original_market_close", h, run, "2021-11-22T20:59:59.999999Z")
        assert initial["metrics"] is None and initial["missing_sessions"] == list(DAYS)
        assert initial["managed_week"]["sessions"][0]["status"] == "awaiting_market_close"
        assert initial["managed_week"]["holidays"] == [{"date": "2021-11-25", "reason": "Thanksgiving Day"}]
        assert initial["managed_week"]["sessions"][-1] == {
            "date": DAYS[-1], "close_at": "2021-11-26T18:00:00Z", "close_type": "early",
            "status": "awaiting_market_close"}
        missing = t.week("missing_friday_daily_report", h, run, clock())
        assert missing["metrics"] is None and missing["missing_sessions"] == [DAYS[-1]]
        assert missing["managed_week"]["sessions"][-1]["status"] == "daily_report_not_visible"
        assert "opening_snapshot_id" not in missing["managed_week"]
        final = t.publish("first_04_friday_publish", state, registry, q, run, DAYS[-1])
        first = final["registered_at"]
        early = t.week("friday_publication_minus_one_microsecond", h, run, preceding(first))
        assert early["metrics"] is None and early["missing_sessions"] == [DAYS[-1]]
        weekly = t.week("complete_first_publication_instant", h, run, first)
        assert weekly["source_ready_at_utc"] == first and weekly["period_version"]["reported_at"] == first
        assert [r["date"] for r in weekly["managed_week"]["daily_dependencies"]] == list(DAYS)
        assert weekly["managed_week"]["opening_snapshot_id"] == receipts[ANCHOR]["ledger_snapshot_id"]
        assert_metrics(weekly, receipts, MARKS[DAYS[-1]])
        assert t.week("wrong_strategy", h, run, first, strategy="combined", expect=404)["error"] == "MANAGED_WEEK_STRATEGY_MISMATCH"
        assert t.week("outside_full_calendar_coverage", h, run, first, monday="2021-12-06",
                      expect=404)["error"] == "MANAGED_WEEK_CALENDAR_NOT_COVERED"
        wrong_day = t.week("week_needs_monday", h, run, first, monday="2021-11-23", expect=400)
        assert wrong_day["error"] == "INVALID_CLOSE_QUERY"
        future = t.week("future_wallclock", h, run, "2099-11-22T20:59:59Z", expect=400)
        assert future["error"] == "MANAGED_WEEK_QUERY_FUTURE"
        end = t.http("same_native_day_remains_readable", h, "/api/research-close",
                     {"strategy": "mom12m", "period": "day", "date": DAYS[-1], "managed_run": run,
                      "reported_at": first})
        assert end["managed_close"] == final
        anchor = t.publish("publish_independent_anchor_late", state, registry, q, run, ANCHOR)
        assert t.week("late_anchor_no_backfill", h, run, preceding(anchor["registered_at"])) == {
            **weekly, "reported_at": preceding(anchor["registered_at"])}
        with_anchor = t.week("late_anchor_visible_at_own_publication", h, run, anchor["registered_at"])
        assert with_anchor["metrics"] == weekly["metrics"]
        assert with_anchor["source_ready_at_utc"] == anchor["registered_at"]
        assert [r["date"] for r in with_anchor["managed_week"]["daily_dependencies"]] == [ANCHOR, *DAYS]
        assert with_anchor["period_version"] != weekly["period_version"]
        q_at = amend_quote(q, DAYS[-1], "16.223333")
        before_04 = t.week("received_quote_alone_does_not_publish", h, run, q_at)
        assert before_04["period_version"] == with_anchor["period_version"]
        corrected = t.publish("publish_friday_correction", state, registry, q, run, DAYS[-1])
        after = corrected["registered_at"]
        assert t.week("one_microsecond_before_04_correction", h, run, preceding(after))["period_version"] == with_anchor["period_version"]
        newer = t.week("first_instant_of_corrected_week", h, run, after)
        assert newer["period_version"] != with_anchor["period_version"]
        assert newer["source_ready_at_utc"] == after
        assert_metrics(newer, receipts, "16.223333")
        assert t.publish("repeat_friday_native_publication", state, registry, q, run, DAYS[-1]) == corrected
        amend_quote(q, DAYS[0], "11.233445")
        split = t.publish("correct_monday_only", state, registry, q, run, DAYS[0])
        mismatch = t.week("adjacent_exact_nav_mismatch", h, run, split["registered_at"], expect=409)
        assert mismatch["error"] == "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH"
        synced = t.publish("republish_tuesday_matching_monday", state, registry, q, run, DAYS[1])
        final_clock = synced["registered_at"]
        fixed = t.week("after_adjacent_reconciliation", h, run, final_clock)
        assert_metrics(fixed, receipts, "16.223333")
        assert t.week("old_cutoff_never_backfilled", h, run, first) == weekly
        frozen_after_reads = db_hashes(state)

    with t.serve("isolated_reopen", state, registry=registry, quote=q) as h:
        assert t.week("same_week_after_restart", h, run, final_clock) == fixed
        assert t.week("repeat_read_same_exact_cutoff", h, run, final_clock) == fixed
        assert t.week("historical_week_after_restart", h, run, first) == weekly
        assert db_hashes(state) == frozen_after_reads
        page = t.http("native_portal_close_form", h, "/apps/web/research-history",
                      {"strategy": "mom12m"})
        for token in ('action="/api/research-close"', 'name="managed_run"', 'value="week"', 'role="status"'):
            assert token in page, token
        js = t.http("native_portal_close_script", h, "/apps/web/research-close.js")
        for token in ("期初截面交易日", "交易所休市", "相邻日终的期末与期初估值不一致"):
            assert token in js, token

    bad = t.output / "state_wrong_binding"
    shutil.copytree(state, bad)
    bad_reg, bad_q = bad / registry.name, bad / q.name
    alter_binding(bad, corrected["receipt_id"], "account_id", "unrelated-account")
    with t.serve("mixed_identity", bad, registry=bad_reg, quote=bad_q) as h:
        assert t.week("mixed_account_rejected", h, run, final_clock, expect=409)["error"] == "MANAGED_WEEK_DAILY_BINDING_MISMATCH"
    state, run, registry, q, _, _ = t.fixture("initial_cash")
    final = t.publish("capital_flow_04_friday_publish", state, registry, q, run, DAYS[-1])
    with t.serve("capital_flow", state, registry=registry, quote=q) as h:
        assert t.week("external_cash_flow_rejected", h, run, final["registered_at"],
                      expect=409)["error"] == "MANAGED_WEEK_EXTERNAL_CASH_FLOW_UNSUPPORTED"
    return {"first_week": weekly, "corrected_week": newer, "reconciled_week": fixed, "state_db_hashes": frozen_after_reads}


def regressions(t):
    state = t.output / "history_copy"
    shutil.copytree(WAVE / "baseline_original_state", state)
    day_run = read(WAVE / "original_day.json")["managed_close"]["source_run_id"]
    query = {"strategy": "mom12m", "period": "day", "date": "2021-06-11", "managed_run": day_run,
             "reported_at": "2026-12-08T04:17:09.301279Z"}
    history = {"strategy": "combined", "period": "week", "date": "2021-06-07",
               "reported_at": "2026-12-07T16:07:28.595070Z"}
    with t.serve("original_history", state, candidate=False) as h:
        old = t.http("original_normal_historical_week", h, "/api/research-close", history)
        old_day = t.http("original_saved_managed_day", h, "/api/research-close", query)
        assert old_day == read(WAVE / "original_day.json")
    with t.serve("candidate_history", state) as h:
        actual = t.http("candidate_normal_historical_week", h, "/api/research-close", history)
        assert old == actual and actual["metrics"]
        assert t.http("candidate_saved_managed_day", h, "/api/research-close", query) == old_day
        denied = t.week("actual_empty_registry_refuses_current_week", h, day_run, clock(),
                        monday="2026-12-07", expect=404)
        assert denied["error"] == "MANAGED_WEEK_RUN_NOT_APPROVED"
    return {"historical_metrics": actual["metrics"], "existing_managed_day_id": old_day["original_report"]["report_id"],
            "official_current_week": denied}


def real_quote_partial_week(t):
    # Keep the verified test ledger and its pre-window anchor, then extend only the
    # isolated calendar with the original official December rows. No report is added.
    original = V12 / "portal/wave29/moderator_canonical_run/actual02"
    live = V12 / "portal/moderator_live_core_calendar_202612"
    state = t.output / "real_quote_partial"
    shutil.copytree(original, state)
    prior = read(original / "calendar.json")["trading_with_anchors"]
    audited = read(live / "CANONICAL_CALENDAR_READBACK.json")
    authority = live / "XNYS_CORE_AUTHORITY_2026_12.json"
    assert prior["2026-12-04"]["close_at"] == audited["boundary_anchors"]["2026-12-04"]["close_at"]
    assert prior["2026-12-07"]["close_at"] == audited["cash_core_sessions"][0]["close_at"]
    extended = state / "isolated_extended_calendar.json"
    save(extended, {"source_sha256": sha(authority), "authority": read(authority),
                    "trading_with_anchors": {**prior, **{row["date"]: row for row in audited["cash_core_sessions"]}}})
    registry = state / "isolated_03_registry.json"
    spec = read(registry)
    spec["calendar"] = {"calendar_rows": "trading_with_anchors", "authority": ref(authority),
                        "schedule": ref(extended)}
    save(registry, spec)
    run, = spec["runs"]
    strategy = "wave29-isolated-05-valuation"
    known = "2026-12-08T06:12:25.618736Z"
    original_hashes = db_hashes(state)
    with t.serve("real_quote_read", state, registry=registry) as h:
        daily = t.http("real_05_snapshot_reused_in_04_day", h, "/api/research-close",
                       {"strategy": strategy, "period": "day", "date": "2026-12-07",
                        "managed_run": run, "reported_at": known})
        assert daily["phase"] == "ready" and daily["managed_close"]["batch_valuation"]
        partial = t.week("real_05_with_isolated_03_partial_week", h, run, known, strategy=strategy,
                         monday="2026-12-07")
        assert partial["metrics"] is None
        assert partial["missing_sessions"] == [f"2026-12-{day:02}" for day in range(8, 12)]
        assert partial["managed_week"]["sessions"][0]["status"] == "daily_report_visible"
        before = t.week("real_05_daily_publication_minus_one_us", h, run, preceding(known), strategy=strategy,
                        monday="2026-12-07")
        assert before["managed_week"]["sessions"][0]["status"] == "daily_report_not_visible"
        assert before["metrics"] is None and "2026-12-07" in before["missing_sessions"]
        assert db_hashes(state) == original_hashes
    return {"actual_05_database": ref(original / "data_support/quote_batches.sqlite3"),
            "isolated_03_database": ref(original / "policies.sqlite3"),
            "original_04_database": ref(original / "admitted_history.sqlite3"),
            "native_04_daily_report_id": daily["original_report"]["report_id"],
            "native_04_daily_registered_at": known, "missing_sessions": partial["missing_sessions"],
            "weekly_published": False}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    assert out.is_relative_to(WAVE)
    out.mkdir()
    acceptance = Acceptance(out)
    synthetic = synthetic_suite(acceptance)
    legacy = regressions(acceptance)
    real = real_quote_partial_week(acceptance)
    save(out / "summary.json", {"synthetic_week": synthetic, "native_regressions": legacy,
                               "real_quote_partial_week": real,
                               "checks": len(acceptance.results), "server_processes": acceptance.servers})


if __name__ == "__main__":
    main()
