"""Local, single-run NYSE close replay with explicit holiday and early-close coverage."""
import argparse
import csv
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from gzip import open as gzip_open
from hashlib import sha256
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
LANES = HERE.parents[1]
PORTAL = LANES / "portal"
REPLAY = MAP / "V1.2中控联调"
DATA = PROJECT / "因子研究与量化选股/研究数据"
KIBOT = DATA / "纳斯达克免费数据获取_2026-11-30"
STOCKS = DATA / "Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
CALENDAR = HERE.parent / "wave11/calendar_authority.json"
SEALED_REPLAY_SOURCE = HERE.parent / "wave11/moderator_recheck/input"
ALT = KIBOT / "derived/XNAS_alias_schedule_1971_2026.csv.gz"
RAW = KIBOT / "raw/kibot/raw/WMT.csv"
SPLIT = KIBOT / "raw/kibot/split/WMT.csv"
PINS = {
    RAW: "bab9e25409abbec01675f260088f60b86563f8d1a98a9962c0533c48cc4aed8a",
    SPLIT: "0191c61559404c88a49d5dadc6da725785c9608b4d854b2be8248148ecc63172",
    STOCKS: "d2e27eda5c7ac49ad91d2602a3ab04d79e8f997006d63b4386ae2b3ed5b4d928",
    ALT: "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14",
}
IDENTITY = "SHARADAR:199233"
STRATEGY = "wmt_calendar_validation"
POLICY = "nyse_wmt_calendar_replay_v1"
EARLY_DATE = "2021-11-26"
MARKET = ZoneInfo("America/New_York")
DISPLAY = ZoneInfo("Australia/Melbourne")
sys.path[:0] = [
    str(PROJECT / "03_风控与交易执行/V1.2自有模拟"), str(REPLAY), str(PORTAL),
    str(PORTAL / "wave4"), str(PORTAL / "wave2"), str(HERE.parent / "wave8"),
]
from historical_03_to_04 import report_inputs, verify
from historical_close import sourced_week
from historical_portfolio import SCOPE, load_book, persist
from local_portal import Journal, checked, current_time
from performance import build_report, document, instant, require, timestamp
from run_due import checkpoint, persist_if_changed


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def scoped(path):
    path = path.resolve()
    require(path != HERE and path.is_relative_to(HERE), "OUTPUT_MUST_BE_IN_WAVE11")
    for candidate in [path, *(path.with_name(path.name + suffix) for suffix in ("-journal", "-wal", "-shm"))]:
        require(not candidate.is_symlink() and (not candidate.exists() or candidate.is_dir()
                                               or candidate.stat().st_nlink == 1),
                "OUTPUT_MUST_HAVE_SINGLE_LOCAL_OWNER")
    return path


def write(path, value):
    with scoped(path).open("x") as handle:
        json.dump(value, handle, indent=2, ensure_ascii=False)
        handle.write("\n")


def calendar():
    authority = json.loads(CALENDAR.read_bytes())
    require(authority["market"] == "XNYS" and authority["timezone"] == MARKET.key, "CALENDAR_MARKET_MISMATCH")
    start, end, previous, following = (date.fromisoformat(authority[key]) for key in
                                       ("start", "end", "previous_session", "next_session"))
    require(start.weekday() == 0 and end.weekday() == 6 and previous == start - timedelta(days=3)
            and following == end + timedelta(days=1), "CALENDAR_COVERAGE_INVALID")
    keys = [(previous + timedelta(days=offset)).isoformat() for offset in range((following - previous).days + 1)
            if (previous.weekday() + offset) % 7 < 5]
    holidays, early = authority["holidays"], authority["early_closes"]
    require(set(holidays) | set(early) <= set(keys) and not set(holidays) & set(early), "CALENDAR_EXCEPTION_INVALID")

    def session(key):
        day = date.fromisoformat(key)
        opened = datetime.combine(day, time.fromisoformat(authority["normal_open"]), MARKET)
        closed = datetime.combine(day, time.fromisoformat(early.get(key, authority["normal_close"])), MARKET)
        require(closed > opened, "CALENDAR_CLOSE_NOT_AFTER_OPEN")
        return {"date": key, "open_at": timestamp(opened.isoformat()), "close_at": timestamp(closed.isoformat()),
                "close_type": "early" if key in early else "regular",
                "close_new_york": closed.isoformat(), "close_melbourne": closed.astimezone(DISPLAY).isoformat()}

    trading = {key: session(key) for key in keys if key not in holidays}
    require(digest(ALT) == PINS[ALT], "SECONDARY_CALENDAR_SEAL_CHANGED")
    with gzip_open(ALT, "rt") as stream:
        compared = {row["session_date"]: (timestamp(row["open"].replace(" ", "T")),
                                           timestamp(row["close"].replace(" ", "T")))
                    for row in csv.DictReader(stream) if previous.isoformat() <= row["session_date"] <= following.isoformat()}
    require(compared == {key: (row["open_at"], row["close_at"]) for key, row in trading.items()},
            "OFFICIAL_CORE_AND_SECONDARY_CALENDAR_DIFFER")
    weeks = []
    anchor = trading[previous.isoformat()]
    for offset in range(0, (end - start).days + 1, 7):
        monday = start + timedelta(days=offset)
        weekdays = [(monday + timedelta(days=day)).isoformat() for day in range(5)]
        sessions = [trading[key] for key in weekdays if key in trading]
        require(sessions, "CALENDAR_WEEK_NO_TRADING_SESSION")
        weeks.append({"key": monday.isoformat(), "anchor": anchor, "sessions": sessions,
                      "holidays": [{"date": key, "reason": holidays[key]} for key in weekdays if key in holidays],
                      "weekend": [(monday + timedelta(days=day)).isoformat() for day in (5, 6)]})
        anchor = sessions[-1]
    return {"authority": authority, "source_sha256": digest(CALENDAR), "secondary_sha256": PINS[ALT],
            "weeks": weeks, "trading_with_anchors": trading}


def read_series(path, market_dates, start, end):
    result = {}
    with path.open(newline="") as stream:
        for row in csv.reader(stream):
            if not row or not row[0].endswith("/2021"):
                continue
            key = datetime.strptime(row[0], "%m/%d/%Y").date().isoformat()
            if not start <= key <= end:
                continue
            require(key in market_dates and key not in result, "KIBOT_DUPLICATE_OR_OFF_SESSION")
            _, opened, high, low, closed, volume = row
            first, top, bottom, last = map(Decimal, (opened, high, low, closed))
            require(all(x.is_finite() and x > 0 for x in (first, top, bottom, last))
                    and bottom <= min(first, last) <= max(first, last) <= top and int(volume) > 0,
                    "KIBOT_INVALID_PRICE_BAR")
            result[key] = {"open": opened, "close": closed, "volume": volume}
    require(sorted(result) == sorted(market_dates), "KIBOT_REQUIRED_SESSIONS_MISSING")
    return result


def prices(dated):
    for path in (RAW, SPLIT, STOCKS):
        require(digest(path) == PINS[path], "ARCHIVED_PRICE_OR_IDENTITY_SEAL_CHANGED:" + path.name)
    with STOCKS.open(newline="") as stream:
        identity, = (row for row in csv.DictReader(stream) if row["security_id"] == IDENTITY)
    require((identity["ticker"], identity["cusips"], identity["currency"], identity["category"]) ==
            ("WMT", "931142103", "USD", "Domestic Common Stock"), "WMT_SECURITY_IDENTITY_CHANGED")
    sessions = dated["trading_with_anchors"]
    raw, split = (read_series(path, sessions, min(sessions), max(sessions)) for path in (RAW, SPLIT))
    maximum = max(abs(Decimal(raw[key][column]) - 3 * Decimal(split[key][column]))
                  for key in sessions for column in ("open", "close"))
    require(maximum <= Decimal("0.00015") and
            all(3 * int(raw[key]["volume"]) == int(split[key]["volume"]) for key in sessions),
            "WMT_RAW_SPLIT_CROSSCHECK_FAILED")
    return raw, split, {"security_id": IDENTITY, "exchange_from_2021_sec_filing": "NYSE", "split_factor": 3,
                         "max_raw_minus_tripled_split_usd": str(maximum), "rows_per_mode": len(raw),
                         "volume_scaling_checks": len(raw), "open_close_scaling_checks": 2 * len(raw),
                         "raw_sha256": PINS[RAW], "split_sha256": PINS[SPLIT]}


def input_packet(dated, split, audit):
    sessions = dated["trading_with_anchors"]
    a, b = dated["authority"]["previous_session"], dated["authority"]["next_session"]
    opened, closed = sessions[a]["open_at"], sessions[b]["open_at"]
    decision = "2021-10-28T20:30:00Z"
    order = {"publisher": "02", "scope": SCOPE, "schema_version": "V1.2.02.historical_target.v1",
             "target_kind": "PORTFOLIO_WEIGHTS", "strategy_id": STRATEGY, "currency": "USD",
             "decision_at": decision, "earliest_execution_at": opened, "expires_at": "2021-10-29T14:00:00Z",
             "positions": [{"security_id": IDENTITY, "target_weight": "0.5"}], "cash_weight": "0.5",
             "purpose": "fixed engineering replay target"}
    binding = document(audit)[1]
    opening, ending = {IDENTITY: split[a]["open"]}, {IDENTITY: split[b]["open"]}
    return {
        "config": {"account_id": STRATEGY, "strategy_id": STRATEGY, "currency": "USD", "starting_cash": "1000.00",
                   "scope": SCOPE, "matching": "modeled_complete_fill_at_observed_open", "fee_bps": 10,
                   "max_positions": 1, "price_basis": "vendor_split_normalized", "effective_at": decision},
        "source_bindings": {"sha256": PINS[SPLIT], "vendor_historic_arrived_at": None},
        "research_report_sha256": binding,
        "periods": [{"target": {"status": "TARGET", "target_id": document(order)[1], "target": order},
                     "open_at": opened, "close_at": closed, "open_prices": opening, "close_prices": ending,
                     "cash_per_unit": {IDENTITY: "0.00"},
                     "open_ref": document([PINS[SPLIT], opened, opening])[1],
                     "close_ref": document([PINS[SPLIT], closed, ending, binding])[1]}],
    }


def prepare(out, *, withhold_early_close=False):
    dated = calendar()
    _, split, audit = prices(dated)
    out = scoped(out)
    out.mkdir()
    packet = input_packet(dated, split, audit)
    book = persist(out / "03.sqlite3", packet)
    require(persist(out / "03.sqlite3", packet) == book and verify(book) == 2, "03_REOPEN_OR_CONSERVATION_FAILED")
    available = current_time()
    normalized = report_inputs(book, available)
    report = build_report(normalized)
    scope = {key: book["config"][key] for key in ("account_id", "strategy_id", "currency")}
    source = {"run_id": book["run_id"], "config_id": document(book["config"])[1], **scope}
    history = {"run": source, "performance": report, "config": scope, "original_ledger": book}
    rows = {(IDENTITY, key): row for key, row in split.items()}
    for name, payload in (("calendar.json", dated), ("03_packet.json", packet), ("04_input.json", normalized),
                          ("04_report.json", report), ("price_audit.json", audit)):
        write(out / name, payload)
    header = {"schema": POLICY, "local_prepared_at_utc": available, "vendor_historical_arrived_at_utc": None,
              "calendar_sha256": document(dated)[1], "run": source, "report_id": report["report_id"],
              "book_sha256": document(book)[1]}

    def bundle(quotes, label):
        return {**header, "input_mode": label,
                "weeks": {week["key"]: sourced_week(history, week, quotes, source_ready_at=available, at=available)
                          for week in dated["weeks"]}}

    write(out / "close_bundle.json", bundle(rows, "archived_verified_wmt"))
    if withhold_early_close:
        gap_rows = {key: value for key, value in rows.items() if key[1] != EARLY_DATE}
        write(out / "withheld_early_close.json", bundle(gap_rows, "replay_test_withheld_real_early_close"))
    return {"mode": "prepared", "local_prepared_at_utc": available, "quote_audit": audit,
            "close_bundle_sha256": digest(out / "close_bundle.json"), "03_run_id": book["run_id"],
            "04_report_id": report["report_id"]}


def replay(out, db, cutoff, bundle_path=None, bundle_sha=None, *, before_commit=None):
    out, db = out.resolve(), scoped(db)
    require(out == SEALED_REPLAY_SOURCE.resolve(), "SOURCE_MUST_BE_ACCEPTED_WAVE11_ARCHIVE")
    dated = calendar()
    cutoff, wall = timestamp(cutoff), current_time()
    local_day = instant(cutoff).astimezone(MARKET).date().isoformat()
    authority = dated["authority"]
    require(authority["start"] <= local_day <= authority["end"] and instant(cutoff) <= instant(wall),
            "MARKET_CUTOFF_OUTSIDE_VERIFIED_NYSE_COVERAGE")
    report = json.loads((out / "04_report.json").read_bytes())
    original = json.loads((out / "04_input.json").read_bytes())
    packet = json.loads((out / "03_packet.json").read_bytes())
    book = load_book(out / "03.sqlite3", document(packet)[1])
    require(original == report_inputs(book, report["first_input_complete_at"]) and report == build_report(original)
            and instant(report["first_input_complete_at"]) <= instant(wall), "03_04_SOURCE_BINDING_CHANGED")
    run = {"run_id": book["run_id"], "config_id": document(book["config"])[1],
           **{key: book["config"][key] for key in ("account_id", "strategy_id", "currency")}}
    history = {"run": run, "performance": report}
    require(bool(bundle_path) == bool(bundle_sha), "BUNDLE_AND_SHA_REQUIRED_TOGETHER")
    bundle = None
    if bundle_path:
        bundle_path = bundle_path.resolve()
        require(bundle_path.parent == out and bundle_path.name in {"close_bundle.json", "withheld_early_close.json"},
                "BUNDLE_MUST_BE_IN_ACCEPTED_WAVE11_ARCHIVE")
        require(digest(bundle_path) == bundle_sha, "QUOTE_BUNDLE_SEAL_CHANGED")
        bundle = json.loads(bundle_path.read_bytes())
        require(bundle["schema"] == POLICY and bundle["calendar_sha256"] == document(dated)[1]
                and bundle["report_id"] == report["report_id"] and bundle["run"] == run
                and bundle["book_sha256"] == document(book)[1]
                and bundle["vendor_historical_arrived_at_utc"] is None
                and instant(bundle["local_prepared_at_utc"]) <= instant(wall), "QUOTE_BUNDLE_SOURCE_BINDING_CHANGED")

    journal = Journal(db)
    outcomes = []
    for week in dated["weeks"]:
        if instant(cutoff) < instant(week["sessions"][0]["close_at"]):
            break
        evidence = bundle["weeks"][week["key"]] if bundle else None
        state = checkpoint(week, STRATEGY, history, evidence, cutoff, wall,
                           bundle["local_prepared_at_utc"] if bundle else None)
        state.update(policy_id=POLICY, market_clock="historical_replay",
                     vendor_historical_arrived_at_utc=None,
                     calendar_authority_sha256=dated["source_sha256"])
        for session, row in zip(week["sessions"], state["sessions"], strict=True):
            row["close_type"] = session["close_type"]
            if row["status"] == "ready":
                row["receipt_timing"] = "historical_vendor_arrival_unknown"
        state["weekly"]["last_session_close_at_utc"] = week["sessions"][-1]["close_at"]
        state["weekly"]["vendor_historical_arrived_at_utc"] = None
        state["weekly"]["opening_anchor"] = week["anchor"]["date"]
        action, queued, effective = persist_if_changed(journal, state, before_commit)
        outcomes.append({"week": week["key"], "checkpoint": action, "new_pending": queued,
                         "weekly_status": effective["weekly"]["status"]})
    return {"mode": "historical_once_local_only", "as_of_utc": wall, "market_cutoff_utc": cutoff, "outcomes": outcomes}


def read(db):
    with Journal(scoped(db)).connect() as connection:
        observations = [checked(row) for row in connection.execute("SELECT body,digest FROM observations ORDER BY sequence")]
        outbox = [checked(row) for row in connection.execute("SELECT body,digest FROM outbox ORDER BY sequence")]
        delivered, = connection.execute("SELECT COUNT(*) FROM inbox").fetchone()
    return {"observations": observations, "latest": {row["week"]: row for row in observations},
            "outbox": outbox, "delivered": delivered}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    verbs = parser.add_subparsers(dest="command", required=True)
    verbs.add_parser("calendar")
    prepare_parser = verbs.add_parser("prepare")
    prepare_parser.add_argument("--out", type=Path, required=True)
    prepare_parser.add_argument("--withhold-early-close", action="store_true")
    due_parser = verbs.add_parser("run-due")
    due_parser.add_argument("--source", type=Path, required=True)
    due_parser.add_argument("--db", type=Path, required=True)
    due_parser.add_argument("--market-cutoff", required=True)
    due_parser.add_argument("--bundle", type=Path)
    due_parser.add_argument("--bundle-sha256")
    verbs.add_parser("read").add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "calendar":
        result = calendar()
    elif args.command == "prepare":
        result = prepare(args.out, withhold_early_close=args.withhold_early_close)
    elif args.command == "read":
        result = read(args.db)
    else:
        result = replay(args.source, args.db, args.market_cutoff, args.bundle, args.bundle_sha256)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
