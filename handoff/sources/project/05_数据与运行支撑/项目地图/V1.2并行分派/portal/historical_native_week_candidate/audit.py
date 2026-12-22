"""Reopen an existing historical week in original 03, original 04 and Portal."""
from argparse import ArgumentParser
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from html import escape
import json
from pathlib import Path
import re
import selectors
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
EXECUTION = LANES / "execution"
WORKER = EXECUTION / "wave15/moderator_wave19_20261208"
BOOK = EXECUTION / "wave11/moderator_recheck/input"
JULY = EXECUTION / "wave9/source_manifest.json"
NOVEMBER_DATE = "2021-11-29"
JULY_DATE = "2021-07-05"

sys.path[:0] = [str(OS), str(PROJECT / "03_风控与交易执行/V1.2自有模拟")]
from domains.historical_performance import close_inbox, close_inbox_period, close_reports, managed_close
from domains.user_config import managed_close as close03
from historical_portfolio import load_book
from performance import document, instant, timestamp


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def write(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, allow_nan=False, indent=2) + "\n")


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha256(path.read_bytes()).hexdigest()}


def failure(expected, call, *args):
    try:
        call(*args)
    except ValueError as error:
        require(getattr(error, "code", str(error)) == expected, "ORIGINAL_REJECTION_CHANGED")
        return {"status": "rejected", "reason": expected}
    raise ValueError("EXPECTED_ORIGINAL_REJECTION_MISSING")


def previous_microsecond(value):
    return timestamp((instant(value) - timedelta(microseconds=1)).isoformat())


def historical_wmt():
    worker_db = WORKER / "worker_state/worker.sqlite3"
    batch, rows, delivered, events = close_inbox.snapshot(WORKER / "inbox.sqlite3", worker_db)
    notices = {notice["kind"]: (notice, arrival) for notice, arrival in rows
               if notice["period"] == "weekly" and notice["period_key"] == NOVEMBER_DATE}
    ready, delivered_at = notices["weekly_ready"]
    late, late_delivered = notices["weekly_late"]
    _, strategy, rolling, current = close_inbox_period.select(worker_db, batch, ready, events, delivered_at)
    published_at = current["period_version"]["reported_at"]
    before, after = previous_microsecond(published_at), published_at
    _, _, _, stale = close_inbox_period.select(worker_db, batch, late, events, before)
    _, _, _, first_ready = close_inbox_period.select(worker_db, batch, ready, events, after)
    require(stale["phase"] == "overdue" and stale["metrics"] is None
            and first_ready["phase"] == "backfilled" and first_ready == current, "ORIGINAL_WEEK_VISIBILITY_CHANGED")
    require(instant(after) <= instant(delivered_at) and instant(late_delivered) < instant(after),
            "ACTUAL_LOCAL_RECEIPT_CLOCK_CHANGED")

    bundle = read(BOOK / "close_bundle.json")
    run = ready["run_id"]
    book = load_book(BOOK / "03.sqlite3", run)
    require(run == batch["stream"]["run_id"] == bundle["run"]["run_id"]
            and document(book)[1] == bundle["book_sha256"]
            and batch["stream"]["04_report_id"] == bundle["report_id"], "ORIGINAL_03_OR_04_HASH_MISMATCH")
    source_week = bundle["weeks"][NOVEMBER_DATE]
    opening = source_week["opening_snapshot"]
    require(opening["date"] == "2021-11-26"
            and opening["last_ledger_snapshot_id"] == book["events"][opening["last_ledger_event_seq"]]["ledger_id"],
            "ORIGINAL_WEEK_OPENING_BOOK_MISMATCH")
    previous = opening["snapshot_sha256"]
    days = []
    for point, source_day in zip(rolling["sessions"], source_week["session_snapshots"], strict=True):
        settled = book["events"][point["event_upper_seq"]]
        require(point["last_ledger_snapshot_id"] == settled["ledger_id"] and point["status"] == "ready"
                and instant(settled["as_of"]) <= instant(point["valuation_as_of"])
                and source_day["date"] == point["key"] and source_day["last_ledger_snapshot_id"] == settled["ledger_id"]
                and source_day["valuation_as_of"] == point["valuation_as_of"]
                and source_day["opening_snapshot_sha256"] == previous
                and source_day["closing_nav"] == point["closing_nav"], "ORIGINAL_DAILY_BOOK_MISMATCH")
        days.append({**{key: point[key] for key in ("key", "valuation_as_of", "event_upper_seq", "last_ledger_snapshot_id")},
                     "valuation_snapshot_sha256": source_day["snapshot_sha256"], "opening_snapshot_sha256": previous})
        previous = source_day["snapshot_sha256"]
    expected = ["2021-11-29", "2021-11-30", "2021-12-01", "2021-12-02", "2021-12-03"]
    require([point["key"] for point in days] == expected
            and days[-1]["last_ledger_snapshot_id"] == first_ready["ledger_snapshot_id"],
            "ORIGINAL_WEEK_END_BOOK_MISMATCH")
    ordered_events = [{key: event[key] for key in ("as_of", "event_upper_seq", "kind", "ledger_id")}
                      for event in book["events"]]
    managed_events = [event for event in ordered_events if event["kind"] == "daily_close"
                      and event["as_of"][:10] in expected]
    require(not managed_events, "ORIGINAL_LEDGER_NOW_HAS_MANAGED_CLOSES")

    wrong_version = failure("CLOSE_INBOX_NOTICE_CHECKPOINT_MISMATCH", close_inbox_period.select,
                            worker_db, batch, {**ready, "evidence": late["evidence"]}, events, delivered_at)
    wrong_week = failure("CLOSE_INBOX_NOTICE_CHECKPOINT_MISMATCH", close_inbox_period.select,
                         worker_db, batch, {**ready, "period_key": "2021-11-22"}, events, delivered_at)
    return {
        "run": run, "strategy": strategy[0], "scope": rolling["scope"], "week": NOVEMBER_DATE,
        "book_sha256": bundle["book_sha256"], "original_04_report_id": bundle["report_id"],
        "previous_trading_day_opening": {key: opening[key] for key in ("date", "valuation_as_of", "snapshot_sha256",
                                                                      "last_ledger_snapshot_id")},
        "original_03_events": ordered_events, "original_03_native_daily_closes_this_week": len(managed_events),
        "session_03_bindings": days, "earlier_real_version": stale,
        "first_published_real_version": first_ready, "week_end_snapshot": first_ready["ledger_snapshot_id"],
        "actual_quote_bundle_ready_at": bundle["local_prepared_at_utc"],
        "actual_vendor_2021_arrival": bundle["vendor_historical_arrived_at_utc"],
        "period_first_visible_at": after, "previous_microsecond": before, "ready_notice_actual_delivered_at": delivered_at,
        "ready_notice_id": ready["event_id"], "history_receipts_delivered_total": delivered,
        "original_04_wrong_version": wrong_version, "original_04_wrong_week": wrong_week,
    }


def historical_july():
    stamp = datetime.now(timezone.utc).isoformat()
    latest = close_reports.view(JULY, "combined", "week", date.fromisoformat(JULY_DATE), stamp)
    published = latest["period_version"]["reported_at"]
    stale = close_reports.view(JULY, "combined", "week", date.fromisoformat(JULY_DATE), previous_microsecond(published))
    require(latest["phase"] == "ready" and stale["metrics"] is None, "ORIGINAL_JULY_CLOCK_CHANGED")
    sessions = [
        close_reports.view(JULY, "combined", "day", date(2021, 7, d), published) for d in range(6, 10)
    ]
    require(all(day["status"] == "ready" and day["ledger_snapshot_id"] == latest["ledger_snapshot_id"]
                and day["original_report"]["report_id"] == latest["original_report"]["report_id"] for day in sessions),
            "ORIGINAL_JULY_BOOK_OR_REPORT_CHANGED")
    return {
        "week": JULY_DATE, "phase": latest["phase"], "metrics": latest["metrics"],
        "original_03_run_id": latest["original_report"]["run_id"],
        "original_04_report_id": latest["original_report"]["report_id"],
        "original_03_ledger_snapshot_id": latest["ledger_snapshot_id"], "event_upper_seq": latest["ledger_event_upper_seq"],
        "first_visible_at": published, "before_first_publication": stale["status"],
        "same_book_trading_dates": [day["date"] for day in sessions], "period_version": latest["period_version"],
    }


def get_local(origin, endpoint, fields):
    address = origin + endpoint + "?" + urlencode(fields)
    try:
        with build_opener(ProxyHandler({})).open(address, timeout=12) as response:
            return response.status, response.read().decode()
    except HTTPError as error:
        return error.code, error.read().decode()


def http_reopen(path, wmt, july):
    command = [
        sys.executable, "-B", "-u", str(OS / "serve.py"), "--port", "0", "--state-dir", str(path),
        "--research-close-source", str(JULY),
        "--research-close-worker-db", str(WORKER / "worker_state/worker.sqlite3"),
        "--research-close-inbox-db", str(WORKER / "inbox.sqlite3"),
    ]
    with subprocess.Popen(command, cwd=OS, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(child.stdout, selectors.EVENT_READ)
                require(bool(ready.select(timeout=10)), "ORIGINAL_PORTAL_START_TIMEOUT")
                startup = child.stdout.readline()
            match = re.search(r"http://127\.0\.0\.1:\d+", startup)
            require(match is not None, "ORIGINAL_PORTAL_START_REJECTED")
            origin = match[0]
            inbox_route = "/apps/web/research-close-local-inbox"
            now_fields = {"event_id": wmt["ready_notice_id"], "reported_at": wmt["period_first_visible_at"]}
            historic_http, historic_html = get_local(origin, inbox_route, now_fields)
            pending_http, pending_html = get_local(origin, inbox_route,
                                                    {**now_fields, "reported_at": wmt["previous_microsecond"]})
            expected_values = [wmt["week_end_snapshot"], wmt["original_04_report_id"], wmt["run"],
                               wmt["first_published_real_version"]["metrics"]["closing_nav"]]
            expect_week_nav = "<dt>期末净值</dt><dd>" + wmt["first_published_real_version"]["metrics"]["closing_nav"] + " USD</dd>"
            actual_checks = {
                "status": historic_http == pending_http == 200,
                "ready_ledger_and_nav": all(escape(v) in historic_html for v in expected_values) and expect_week_nav in historic_html,
                "pending_week_nav_absent": expect_week_nav not in pending_html,
                "pending_week_overdue": "逾期" in pending_html,
            }
            require(all(actual_checks.values()), f"ORIGINAL_PORTAL_REVISION_GATE_CHANGED {actual_checks}")

            api_route = "/api/research-close"
            managed_fields = {"strategy": wmt["strategy"], "period": "week", "date": wmt["week"],
                              "reported_at": wmt["period_first_visible_at"], "managed_run": wmt["run"]}
            checks = {}
            for label, fields, status, reason in (
                ("true_historical_run_as_current_week", managed_fields, 404, "MANAGED_WEEK_RUN_NOT_APPROVED"),
                ("true_historical_run_as_current_day", {**managed_fields,"period":"day"}, 404, "MANAGED_CLOSE_NOT_REGISTERED"),
                ("tuesday_as_week", {**managed_fields, "date": "2021-11-30"}, 400, "INVALID_CLOSE_QUERY"),
                ("caller_selected_revision", {**managed_fields, "revision": 9}, 400, "INVALID_CLOSE_QUERY"),
            ):
                actual_status, raw = get_local(origin, api_route, fields)
                require(actual_status == status and json.loads(raw) == {"error": reason}, "ORIGINAL_PORTAL_EXPECTED_REJECTION_CHANGED")
                checks[label] = {"http": actual_status, "reason": reason}
            july_http, raw = get_local(origin, api_route,
                                      {"strategy": "combined", "period": "week", "date": july["week"],
                                       "reported_at": july["first_visible_at"]})
            july_view = json.loads(raw)
            require(july_http == 200 and july_view["metrics"] == july["metrics"]
                    and july_view["ledger_snapshot_id"] == july["original_03_ledger_snapshot_id"],
                    "ORIGINAL_PORTAL_JULY_READ_MISMATCH")
            result = {
                "process_id": child.pid, "wmt_week_ready_http": historic_http, "wmt_week_pre_ready_http": pending_http,
                "wmt_ready_html_sha256": sha256(historic_html.encode()).hexdigest(),
                "wmt_pre_ready_html_sha256": sha256(pending_html.encode()).hexdigest(),
                "july_week_http": july_http, "july_http_payload_sha256": document(july_view)[1], "checks": checks,
            }
        finally:
            child.terminate()
            child.communicate(timeout=10)
    return result


def audit(output):
    _, checkpoint = close_reports.manifest(JULY)
    july_entry = close_reports.research.sources()["combined"]
    canonical_state = OS / "local"
    protected = [
        close03.REGISTRY, managed_close.CATALOG, canonical_state / "policies.sqlite3",
        canonical_state / "data_support/quote_batches.sqlite3", JULY, checkpoint, july_entry.db,
        WORKER / "inbox.sqlite3", WORKER / "worker_state/worker.sqlite3", WORKER / "worker_state/close.sqlite3",
        BOOK / "03.sqlite3", BOOK / "04_report.json", BOOK / "close_bundle.json",
    ]
    before = [ref(path) for path in protected]
    runs, sources = close03.registry()["runs"], managed_close.catalog()["current_sources"]
    require(not runs and not sources, "FORMAL_CURRENT_AUTHORITY_CHANGED_REEVALUATE_SCOPE")
    wmt, july = historical_wmt(), historical_july()
    first = http_reopen(output / "isolated_portal", wmt, july)
    second = http_reopen(output / "isolated_portal", wmt, july)
    require(first["process_id"] != second["process_id"]
            and {k:v for k,v in first.items() if k != "process_id"} ==
                {k:v for k,v in second.items() if k != "process_id"}, "ORIGINAL_HTTP_RESTART_NOT_IDENTICAL")
    require(before == [ref(path) for path in protected], "PROTECTED_SOURCE_CHANGED")
    write(output / "RESULT.json", {
        "status": "REAL_HISTORICAL_WEEKS_READ_CURRENT_MANAGED_WEEK_NOT_AUTHORIZED",
        "observed_at_utc": datetime.now(timezone.utc).isoformat(), "live_03_approved_run_count": len(runs),
        "current_04_scoped_source_count": len(sources), "real_wmt_replay": wmt, "independent_july_combined_replay": july,
        "original_portal_two_processes": [first, second], "first_open_equals_reopened": True,
        "watched_pid_touched": False, "formal_writes": 0, "notifications_sent": 0, "protected_sources": before,
    })
    print(json.dumps(ref(output / "RESULT.json"), ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    require(output.is_relative_to(HERE) and output != HERE, "ISOLATED_OUTPUT_REQUIRED")
    output.mkdir(exist_ok=False)
    audit(output)


if __name__ == "__main__":
    main()
