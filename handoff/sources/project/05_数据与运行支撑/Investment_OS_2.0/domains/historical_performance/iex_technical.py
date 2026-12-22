"""One approved AAPL paper trial, independently scoped from strategy runs."""

from contextlib import closing
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from html import escape
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3

from .data import document, instant
from ..user_config import replay
from performance import BASIS, SCHEMA, build_report


API = "/api/iex-technical-trial"
PAGE = "/apps/web/iex-technical-trial"
BOOK = "iex_technical_trial.sqlite3"
EXTERNAL_BOOK = Path("/Volumes/量化研究数据/计算结果/05_数据与运行支撑/AAPL一股技术联调") / BOOK
SYMBOL = "AAPL"
WINDOW_START = "2026-12-14T14:35:00Z"
WINDOW_END = "2026-12-14T14:36:30Z"
CLOSE = "2026-12-14T21:00:00Z"
ACCOUNT = "V12-IEX-TECHNICAL-AAPL-20261214"
SCOPE = "iex_technical_paper_only"
POLICY_ID = "policy-ce264f6d3730470994f960fc3c75bdf6"
CASH = Decimal("10000.00")
LIMIT = Decimal("342.00")
FEE_BPS = 10
FEE_RATE = Decimal(FEE_BPS) / 10000
APPROVAL = {
    "scope": SCOPE, "account_id": ACCOUNT, "symbol": SYMBOL, "source": "alpaca_basic_iex",
    "start": WINDOW_START, "end": WINDOW_END, "close": CLOSE,
    "starting_cash": str(CASH), "position_limit_pct": 10, "quantity": 1,
    "buy_limit": str(LIMIT), "currency": "USD", "fee_bps": FEE_BPS, "quote_age_max_seconds": 2,
    "policy_id": POLICY_ID, "actual_broker_orders": False,
    "approval_chat": "REF_REDACTED", "user_reply": "同意",
}
APPROVAL_SHA = document(APPROVAL)[1]


def checked_price(raw):
    try:
        price = Decimal(str(raw))
    except InvalidOperation:
        return None
    return price if price.is_finite() and price > 0 else None


def usable_ask(message, received):
    if (message.get("T"), message.get("S"), message.get("ax"), message.get("bx")) != ("q", SYMBOL, "V", "V"):
        return None
    if message.get("c") != ["R"] or any(type(message.get(k)) is not int or message[k] < 1 for k in ("as", "bs")):
        return None
    try:
        stamp = instant(message.get("t"))
    except ValueError:
        return None
    if not (instant(WINDOW_START) <= stamp <= received < instant(WINDOW_END)
            and received - stamp <= timedelta(seconds=APPROVAL["quote_age_max_seconds"])):
        return None
    bid, ask = checked_price(message.get("bp")), checked_price(message.get("ap"))
    return ask if bid and ask and bid <= ask <= LIMIT else None


def matching_fill(quote, received, matched_at, policy):
    ask = usable_ask(quote, instant(received))
    if ask is None or usable_ask(quote, instant(matched_at)) != ask:
        raise ValueError("IEX_QUOTE_NOT_ELIGIBLE")
    if (policy.get("config_id"), policy.get("status"), policy.get("strategy_id"), policy.get("mode"),
        policy.get("currency"), Decimal(policy["budget"]), Decimal(policy["max_position_pct"])) != (
        POLICY_ID, "effective", "value", "paper_simulation", "USD", CASH, Decimal(10)
    ):
        raise ValueError("IEX_APPROVED_RISK_POLICY_CHANGED")
    fills = replay.engine.fills_for({SYMBOL: Decimal(1)}, {SYMBOL: ask}, FEE_RATE)
    _, shares, notional, fee, side = fills[0]
    cash = CASH + replay.engine.cash_effect(fills)
    nav = replay.engine.valuation({SYMBOL: shares}, {SYMBOL: ask}, cash)
    fill = {"security_id": SYMBOL, "side": side, "quantity": str(shares), "price": str(ask),
            "notional": str(notional), "fee": str(fee)}
    event = {"event_upper_seq": 1, "kind": "technical_fill", "positions": {SYMBOL: str(shares)},
             "marks": {SYMBOL: str(ask)}, "nav_exact": str(nav), "fills": [fill]}
    initial = {"event_upper_seq": 0, "kind": "initial_cash", "positions": {}, "marks": {},
               "nav_exact": str(CASH)}
    limits = {k: Decimal(policy[k]) for k in replay.FIELDS}
    risk = replay.audit([initial, event], limits, policy["max_positions"])
    if cash < 0:
        raise ValueError("IEX_INSUFFICIENT_CASH")
    return {"status": "filled", "account_id": ACCOUNT, "scope": SCOPE, "approval_sha256": APPROVAL_SHA,
            "recorded_at": matched_at, "quote_received_at": received,
            "positions": event["positions"], "fills": [fill], "cash": str(cash),
            "fees": str(fee), "nav_at_fill": str(nav), "quote": quote, "risk": risk}


def no_fill(reason, received, diagnostics):
    return {"status": "no_fill", "account_id": ACCOUNT, "scope": SCOPE, "approval_sha256": APPROVAL_SHA,
            "recorded_at": received, "positions": {}, "fills": [], "cash": str(CASH), "fees": "0.00",
            "reason": reason, "diagnostics": diagnostics}


def close_report(opening, trade, observed):
    as_of = instant(CLOSE)
    receipt_time = instant(observed)
    if receipt_time < as_of:
        raise ValueError("IEX_CLOSE_TOO_EARLY")
    positions = []
    if opening["positions"]:
        if not trade or trade.get("x") != "V" or type(trade.get("s")) is not int or trade["s"] <= 0:
            raise ValueError("IEX_CLOSE_MARK_UNAVAILABLE")
        mark_time = instant(trade["t"])
        price = checked_price(trade["p"])
        if not price or not as_of - timedelta(minutes=1) <= mark_time < as_of:
            raise ValueError("IEX_CLOSE_MARK_OUTSIDE_LAST_MINUTE")
        positions = [{"instrument_id": SYMBOL, "quantity": opening["positions"][SYMBOL], "mark": {
            "price": str(price), "as_of": trade["t"], "available_at": observed, "ref": document(trade)[1],
        }}]
    ledger = {"scope": SCOPE, "account_id": ACCOUNT, "approval_sha256": APPROVAL_SHA,
              "opening_ledger_id": document(opening)[1], "event_upper_seq": 2, "as_of": CLOSE,
              "available_at": observed, "cash": opening["cash"], "fees_to_date": opening["fees"],
              "positions": positions, "close_mark": trade if positions else None}
    input_04 = {"schema": SCHEMA, "publisher": "03", "scope": SCOPE, "account_id": ACCOUNT,
                "currency": "USD", "return_basis": BASIS, "cash_flow_policy": "no_external_cash_flows",
                "valuation_basis": "IEX_last_minute_trade", "cost_policy": "10_bps_simulated_round_to_cent",
                "execution_assumptions": {"matching": "first_eligible_iex_ask", "approval_sha256": APPROVAL_SHA},
                "source_ledger_id": document(ledger)[1], "source_ledger_sha256": document(ledger)[1],
                "valuations": [
                    {"as_of": WINDOW_START, "available_at": WINDOW_START, "event_upper_seq": 0,
                     "cash": str(CASH), "fees_to_date": "0.00", "positions": []},
                    {k: ledger[k] for k in ("as_of", "available_at", "event_upper_seq", "cash", "fees_to_date", "positions")},
                ]}
    return {"closing_ledger": ledger, "report": build_report(input_04)}


def write_once(path, stage, payload):
    body, digest = document(payload)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS trial (stage TEXT PRIMARY KEY, body TEXT NOT NULL, sha256 TEXT NOT NULL)")
        db.execute("INSERT OR IGNORE INTO trial VALUES (?, ?, ?)", (stage, body, digest))
    return read(path)[stage]


def read(path):
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT stage, body, sha256 FROM trial").fetchall()
    result = {}
    for stage, raw, digest in rows:
        item = json.loads(raw)
        if document(item)[1] != digest:
            raise ValueError("IEX_LEDGER_DIGEST_MISMATCH")
        result[stage] = item
    opening, close = result.get("opening"), result.get("close")
    if opening and opening["approval_sha256"] != APPROVAL_SHA:
        raise ValueError("IEX_LEDGER_APPROVAL_MISMATCH")
    if close:
        ledger, report = close["closing_ledger"], close["report"]
        if (not opening or ledger["opening_ledger_id"] != document(opening)[1]
                or report["source_ledger_id"] != document(ledger)[1] or report["account_id"] != ACCOUNT
                or report["source_ledger_sha256"] != document(ledger)[1]
                or report["event_upper_seq"] != ledger["event_upper_seq"]):
            raise ValueError("IEX_REPORT_LEDGER_MISMATCH")
    return result


def get(handler, url, state):
    if url.query:
        return handler.send_json(400, {"error": "IEX_TRIAL_NO_QUERY_PARAMETERS"})
    try:
        primary_state = PORTAL_STATE
        records = read(EXTERNAL_BOOK if state == primary_state else state / BOOK)
    except (OSError, sqlite3.Error, ValueError, KeyError):
        return handler.send_json(503, {"error": "IEX_TRIAL_RECORD_UNAVAILABLE"})
    if url.path == API:
        return handler.send_json(200, {"approval": APPROVAL, "approval_sha256": APPROVAL_SHA, **records})
    opening, close = records.get("opening", {}), records.get("close", {})
    fill = opening.get("fills", [])
    report = close.get("report", {})
    order_text = (f'模拟成交 {escape(fill[0]["quantity"])} 股，成交价 US${escape(fill[0]["price"])}。' if fill
                  else f'未成交 · {escape(opening["reason"])}' if opening else '等待约定场次。')
    values = ""
    if opening:
        values += f'<p>现金 US${escape(opening["cash"])} · 模拟费用 US${escape(opening["fees"])}</p>'
    if report:
        values += (f'<p>日终净值 US${escape(report["closing_nav"])} · 回报 {escape(report["net_return_pct"])}%</p>'
                   f'<p>03 账本 <code>{escape(report["source_ledger_id"])}</code><br>'
                   f'04 报告 <code>{escape(report["report_id"])}</code></p>')
    elif opening:
        pending = records.get("close_failure", {}).get("reason", "等待日终估值")
        values += f'<p>日终报告待验 · {escape(pending)}</p>'
    html = ('<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" '
            'content="width=device-width,initial-scale=1"><title>AAPL 一股技术联调</title>'
            '<style>body{font:1rem/1.6 system-ui;margin:4rem auto;padding:0 1.2rem;max-width:54rem}'
            'code{overflow-wrap:anywhere}</style><main><a href="/apps/web/">返回 Portal</a>'
            '<h1>AAPL 一股技术联调</h1><p>纽约 12 月 14 日 09:35 · IEX · 本机模拟</p>'
            f'<p>{order_text}</p>{values}<a href="{API}">查看同一账本与报告数据</a></main></html>')
    return handler.send_body(200, "text/html", html.encode())
