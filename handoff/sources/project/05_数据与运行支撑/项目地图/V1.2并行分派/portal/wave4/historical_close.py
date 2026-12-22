"""Bounded research-close snapshots from frozen books and local Sharadar close marks."""
import csv
from datetime import date, timedelta
from decimal import Decimal
from gzip import open as gzip_open
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
DATA = PROJECT / "因子研究与量化选股/研究数据"
BUNDLE = DATA / "Sharadar全历史_2026-12-01"
DERIVED = DATA / "Sharadar研究适用性审查_2026-12-01/derived"
STOCKS = BUNDLE / "clean/stocks.parquet"
MANIFEST = BUNDLE / "dedup_manifest.json"
MASTER = DERIVED / "security_master_native.csv"
ACTIONS = DERIVED / "actions_native_inputs.parquet"
CALENDAR = DATA / "纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz"
NYSE_PDF = HERE.parents[1] / "research/wave2/sources/nyse_calendar.pdf"
HOLIDAYS = {"2021-05-31": "Memorial Day", "2021-07-05": "Independence Day observed"}
WEEKS = ("2021-05-31", "2021-07-05")
TIMEZONE = ZoneInfo("America/New_York")
DISPLAY_TIMEZONE = ZoneInfo("Australia/Melbourne")
POLICY = "no_daily_economic_accrual_research_close"
sys.path.insert(0, str(HERE.parent / "wave3"))
from research_history import PortalHistory, file_sha256, sources
from performance import document, instant, money, percent, require, timestamp


def clock(value):
    return timestamp(value.replace(" ", "T"))


def calendar_weeks():
    with gzip_open(CALENDAR, "rt") as file:
        sessions = {row["session_date"]: {"date": row["session_date"], "open_at": clock(row["open"]),
                                          "close_at": clock(row["close"])} for row in csv.DictReader(file)
                    if "2021-05-28" <= row["session_date"] <= "2021-07-09"}
    for monday in WEEKS:
        start = date.fromisoformat(monday)
        assert start.weekday() == 0
        days = [(start + timedelta(days=delta)).isoformat() for delta in range(5)]
        trading = [sessions[day] for day in days if day in sessions]
        closed = [{"date": day, "reason": HOLIDAYS[day]} for day in days if day not in sessions]
        assert [item["date"] for item in closed] == [monday], closed
        anchor = sessions[(start - timedelta(days=3)).isoformat()]
        for row in [anchor, *trading]:
            assert instant(row["open_at"]).astimezone(TIMEZONE).strftime("%Y-%m-%d %H:%M") == row["date"] + " 09:30"
            assert instant(row["close_at"]).astimezone(TIMEZONE).strftime("%Y-%m-%d %H:%M") == row["date"] + " 16:00"
        yield {"key": monday, "anchor": anchor, "sessions": trading, "holidays": closed,
               "weekend": [(start + timedelta(days=delta)).isoformat() for delta in (5, 6)]}


def account(event):
    return event.get("account") or {"cash": event["cash"], "fees": event["fees_to_date"], "positions": event["positions"]}


def last_event(book, cutoff):
    return next((event for event in reversed(book["events"]) if instant(event["as_of"]) <= instant(cutoff)), None)


def ledger_inputs():
    entries = sources()
    return {key: PortalHistory(entry.db).history(entry.run_id) for key, entry in entries.items()}


def relevant_grid(book, calendars):
    dates, securities = set(), set()
    for week in calendars:
        sessions = [week["anchor"], *week["sessions"]]
        for session in sessions:
            event = last_event(book, session["close_at"])
            require(event is not None, "SOURCE_OPENING_ACCOUNT_MISSING")
            require(book["events"][0]["as_of"][:10] <= session["date"] <= book["events"][-1]["as_of"][:10],
                    "SESSION_OUTSIDE_MODELED_ACCOUNT_LIFETIME")
            positions = account(event)["positions"]
            dates.add(session["date"])
            securities.update(positions)
    for event in book["events"]:
        dates.add(event["as_of"][:10])
        securities.update(event.get("price_grid", event["marks"]))
    return dates, securities


def prices_for(histories, calendars, manifest):
    expected = next(row["parquet_sha256"] for row in manifest["tables"] if row["table"].lower() == "stocks")
    actual = file_sha256(STOCKS)
    require(actual == expected, "LOCAL_STOCKS_BINDING_CHANGED")
    sessions, security_ids = set(), set()
    for data in histories.values():
        dates, known = relevant_grid(data["original_ledger"], calendars)
        sessions.update(dates)
        security_ids.update(known)
    with MASTER.open() as file:
        identities = [row for row in csv.DictReader(file) if row["security_id"] in security_ids]
    mapping = {row["security_id"]: row["ticker"] for row in identities}
    require(set(mapping) == security_ids and len(identities) == len(mapping) == len(set(mapping.values())),
            "LOCAL_SYMBOL_MAPPING_AMBIGUOUS")
    by_ticker = {ticker: security for security, ticker in mapping.items()}
    data = pq.read_table(STOCKS, columns=["ticker", "date", "open", "close", "volume"],
                         filters=[("ticker", "in", sorted(by_ticker)), ("date", "in", sorted(sessions))],
                         use_threads=False, pre_buffer=False).to_pylist()
    rows = {(by_ticker[row["ticker"]], row["date"]): row for row in data}
    require(len(rows) == len(data), "LOCAL_PRICE_KEYS_AMBIGUOUS")
    checked = 0
    for payload in histories.values():
        for event in payload["original_ledger"]["events"]:
            for security, price in event.get("price_grid", event["marks"]).items():
                row = rows.get((security, event["as_of"][:10]))
                require(row and Decimal(row["open"]) == Decimal(price) and Decimal(row["volume"]) > 0,
                        "SOURCE_OPEN_PRICE_MISMATCH")
                checked += 1
    return rows, mapping, {"parquet_sha256": actual, "filtered_price_rows": len(rows), "open_price_checks": checked,
                           "security_count": len(mapping), "scoped_dates": sorted(sessions)}


def corporate_actions(histories, calendars, mapping):
    ids = [int(key.split(":")[1]) for key in mapping]
    low, high = calendars[0]["anchor"]["date"], calendars[-1]["sessions"][-1]["date"]
    actions = pq.read_table(ACTIONS, columns=["permaticker", "date", "action", "economic_role"],
                            filters=[("permaticker", "in", ids), ("date", ">=", low), ("date", "<=", high)],
                            use_threads=False).to_pylist()
    indexed = {week["key"]: [] for week in calendars}
    for week in calendars:
        lower, upper = week["anchor"]["date"], week["sessions"][-1]["date"]
        for action in actions:
            actual_date = action["date"]
            if not lower <= actual_date <= upper:
                continue
            security = f'SHARADAR:{action["permaticker"]}'
            previous_holdings = set()
            for source in histories.values():
                book = source["original_ledger"]
                previous = next((event for event in reversed(book["events"]) if event["as_of"][:10] < actual_date), None)
                if previous:
                    previous_holdings.update(account(previous)["positions"])
                same_session = [event for event in book["events"] if event["as_of"][:10] == actual_date]
                for event in same_session:
                    previous_holdings.update(account(event)["positions"])
            if security in previous_holdings:
                require(action["economic_role"] == "IDENTITY_OR_MEMBERSHIP_NOT_CASHFLOW",
                        "HELD_ECONOMIC_ACTION_REQUIRES_DAILY_POLICY")
                indexed[week["key"]].append({**action, "security_id": security})
    return indexed


def closing_snapshot(session, book, rows):
    event = last_event(book, session["close_at"])
    state = account(event)
    missing = sorted(security for security in state["positions"]
                     if (security, session["date"]) not in rows
                     or Decimal(rows[security, session["date"]]["volume"]) <= 0
                     or Decimal(rows[security, session["date"]]["close"]) <= 0)
    result = {"date": session["date"], "valuation_as_of": session["close_at"],
              "last_ledger_event_seq": event["event_upper_seq"], "last_ledger_snapshot_id": event["ledger_id"],
              "last_ledger_event_at": clock(event["as_of"]), "held_security_count": len(state["positions"])}
    if missing:
        return {**result, "status": "missing_close_quotes", "missing_quote_keys": missing}
    cash, fees = Decimal(state["cash"]), Decimal(state["fees"])
    marks = {security: rows[security, session["date"]]["close"] for security in state["positions"]}
    nav = cash + sum(Decimal(quantity) * Decimal(marks[security]) for security, quantity in state["positions"].items())
    snapshot = {**result, "status": "ready", "cash": str(cash), "nav_exact": str(nav), "nav_display": money(nav),
                "fees_to_date": str(fees), "quote_binding_sha256": document(marks)[1]}
    return {**snapshot, "snapshot_sha256": document(snapshot)[1]}


def sourced_week(history, calendar, rows, *, source_ready_at, at):
    require(instant(at) >= instant(source_ready_at), "RESEARCH_CLOSE_SNAPSHOT_NOT_AVAILABLE")
    book = history["original_ledger"]
    days = [closing_snapshot(item, book, rows) for item in [calendar["anchor"], *calendar["sessions"]]]
    opening, closing = days[0], days[-1]
    absent = [day["date"] for day in days if day["status"] != "ready"]
    daily = []
    for left, right in zip(days, days[1:]):
        changes = {"daily_return_status": "missing_close_valuation"}
        if left["status"] == right["status"] == "ready":
            first, last = Decimal(left["nav_exact"]), Decimal(right["nav_exact"])
            require(first > 0, "DAILY_RETURN_DENOMINATOR_INVALID")
            changes = {"daily_return_status": "ready", "opening_nav": left["nav_display"],
                       "closing_nav": right["nav_display"], "opening_snapshot_sha256": left["snapshot_sha256"],
                       "daily_net_return_pct": percent(last / first - 1),
                       "fees_in_session": money(Decimal(right["fees_to_date"]) - Decimal(left["fees_to_date"]))}
        daily.append({**right, **changes})
    body = {"key": calendar["key"], "status": "insufficient_close_data" if absent else "ready",
            "currency": history["config"]["currency"], "valuation_basis": "split_normalized_daily_close",
            "cash_policy": POLICY, "holidays": calendar["holidays"], "weekend": calendar["weekend"],
            "opening_snapshot": opening, "session_snapshots": daily, "closing_snapshot": closing,
            "missing_close_dates": absent, "research_input_available_at": source_ready_at}
    if not absent:
        returns = Decimal(closing["nav_exact"]) / Decimal(opening["nav_exact"]) - 1
        body.update(opening_nav=opening["nav_display"], closing_nav=closing["nav_display"],
                    net_return_pct=percent(returns),
                    fees=money(Decimal(closing["fees_to_date"]) - Decimal(opening["fees_to_date"])))
    return body


def strict_week(baseline, calendar, at):
    needed = [calendar["anchor"], *calendar["sessions"]]
    available_points = baseline["report"]["valuations"] if baseline["report"] else []
    timestamps = {point["at"] for point in available_points}
    missing = [row["date"] for row in needed if row["close_at"] not in timestamps]
    return {"key": calendar["key"], "status": "missing_published_close_marks" if missing else "close_dates_present",
            "as_of": at,
            "source_valuation_basis": baseline["report"]["valuation_basis"] if baseline["report"] else None,
            "source_report_id": baseline["report"]["report_id"] if baseline["report"] else None,
            "source_open_dates": [value["at"][:10] for value in available_points],
            "expected_close_dates": [day["date"] for day in needed], "missing_close_dates": missing,
            "feedback": baseline["feedback"], "holidays": calendar["holidays"], "weekend": calendar["weekend"]}


def independent_replay(book, sessions, prices):
    """Replay fills in signed units and integer US cents, independent of stored position snapshots."""
    units, gross_cash, total_fees = {}, 0, 0
    result = {}
    advance = iter(book["events"])
    event = next(advance, None)

    def cents(raw):
        value = Decimal(raw) * 100
        assert value == int(value), raw
        return int(value)

    for session in sessions:
        while event and instant(event["as_of"]) <= instant(session["close_at"]):
            if event["kind"] == "initial_cash":
                gross_cash = cents(book["config"]["starting_cash"])
            gross_cash += sum(cents(value) for value in event.get("cash_distributions", {}).values())
            for fill in event.get("fills", []):
                is_buy = fill["side"] == "buy"
                sign = 1 if is_buy else -1
                security = fill["security_id"]
                units[security] = units.get(security, Decimal(0)) + sign * Decimal(fill["quantity"])
                gross_cash -= sign * cents(fill["notional"])
                total_fees += cents(fill["fee"])
                if units[security] == 0:
                    del units[security]
            event = next(advance, None)
        net_cash = Decimal(gross_cash - total_fees) / 100
        asset_value = sum((Decimal(prices[name, session["date"]]["close"]) * size for name, size in units.items()),
                          Decimal(0))
        result[session["date"]] = (net_cash + asset_value, Decimal(total_fees) / 100)
    return result
