"""Read back one account across 03, 04 and Portal, without performing a trade."""
import re

from domains.control.contracts import _require, _time, digest
from domains.execution.admission import _pin, _units
from domains.execution.ledger import replay
from domains.performance.service import review_account
from domains.portal.workspace import Workspace


def _number(value, expected, *, money=False):
    """Compare visible USD amounts in dollars and quantities in whole units."""
    _require(type(value) in (int, str) and re.fullmatch(
        r"-?[0-9]{1,18}(?:\.[0-9]{1,2})?" if money else r"[0-9]{1,18}", str(value)),
        "DISPLAY_NUMBER")
    digits, _, fraction = str(value).lstrip("-").partition(".")
    units = int(digits + fraction.ljust(2, "0")) if money else int(digits)
    _require((-units if str(value).startswith("-") else units) == expected, "DISPLAY_CONFLICT")


def _amounts(row, **expected):
    for key, cents in expected.items():
        if key in row:
            _number(row[key], cents, money=True)


def _published_rows(model, view, page, key, expected):
    block = model.query(page)
    rows = block["items"]
    if rows is None:
        return {}
    by_id = {r.get(key): r for r in rows}
    declared = view.get("gaps", {}).get(page, [])
    _require(len(by_id) == len(rows) and by_id.keys() <= expected.keys()
             and (by_id.keys() == expected.keys() or declared), "PAGE_COVERAGE:" + page)
    return by_id


def _display(model, view, ledger, first, prices, nav, fees, report_id):
    items = model.query("performance")["items"]
    _require(len(items) == 1 and items[0]["record_id"] == report_id, "MIXED_REPORTS")
    _amounts(items[0], opening_nav=first["nav_cents"], closing_nav=nav, nav=nav, fees=fees)
    fills = {k: f for k, f in ledger["fills"].items() if f["seq"] > first["event_upper_seq"]}
    for item in model.query("overview")["items"] or []:
        _amounts(item, nav=nav, cash=ledger["cash_cents"], fees=fees, frozen_cash=ledger["frozen_cents"],
                 settled_cash=ledger["settled_cents"], available_cash=ledger["available_cents"])
        for name, count in (("holdings_count", len(ledger["positions"])), ("fills_count", len(fills))):
            if name in item:
                _number(item[name], count)
    for key, item in _published_rows(model, view, "holdings", "instrument_id", ledger["positions"]).items():
        position = ledger["positions"][key]
        _require(item.get("event_seq") == ledger["event_upper_seq"]
                 and item.get("event_ledger_id", ledger["ledger_id"]) == ledger["ledger_id"], "HOLDING_CUT")
        _number(item.get("quantity"), position["qty"])
        _amounts(item, nav=nav, cash=ledger["cash_cents"], frozen_cash=ledger["frozen_cents"],
                 settled_cash=ledger["settled_cents"], available_cash=ledger["available_cents"],
                 mark=prices[key], cost=position["cost_cents"])
    for key, item in _published_rows(model, view, "execution", "fill_id", fills).items():
        fill = fills[key]
        _require(all(item.get(k) == fill[k] for k in ("instrument_id", "order_id", "side"))
                 and item.get("event_seq") == fill["seq"]
                 and item.get("event_ledger_id", ledger["ledger_id"]) == ledger["ledger_id"]
                 and _time(item["event_at"]) == _time(fill["occurred_at"]), "FILL_CUT")
        _number(item.get("quantity"), fill["qty"])
        if "filled_quantity" in item:
            _number(item["filled_quantity"], fill["qty"])
        _amounts(item, fee=fill["fee_cents"], price=fill["price_cents"],
                 notional=fill["qty"] * fill["price_cents"])


def verify_delivery(inputs, report, view, *, trusted, now):
    """Host provides pins separately. Check arbitrary 03 events and position counts.

    A normalized 04 view uses integer cents, the ledger event upper sequence
    and the final 03 history digest. It must carry every limitation on the
    underlying report. This function issues no permission or business grade.
    """
    for key, source in (("inputs", inputs), ("report", report), ("view", view)):
        _pin(trusted, key, source)
    _require(_time(inputs["as_of"]) <= _time(now), "FUTURE_REPORT")
    _require(digest(review_account(**inputs)) == trusted["report"], "REPORT_REBUILD_CONFLICT")
    series = report["valuation"]
    final = series["points"][-1]
    ledger = replay(inputs["opening"], inputs["events"], as_of=final["snapshot_as_of"],
                    event_upper_seq=final["event_upper_seq"])
    _require(ledger["digest"] == final["snapshot_digest"] == report["snapshot_digest"]
             and ledger["ledger_id"] == report["ledger_id"] and ledger["positions"] == final["positions"]
             and ledger["event_upper_seq"] == report["event_upper_seq"], "STATEMENT_CONFLICT")
    prices = {r["instrument_id"]: r["price_cents"] for r in final["marks"]}
    nav = ledger["cash_cents"] + final["receivable_cents"] - final["payable_cents"]
    for instrument, lot in ledger["positions"].items():
        qty = sum(lot["by_strategy"].values())
        _require(qty == lot["qty"] and instrument in prices, "MISSING_OR_UNASSIGNED_POSITION")
        nav += qty * _units(prices[instrument], 1)
    fee = ledger["fees_cents"] - series["points"][0]["fees_cents"]
    _require(nav == report["nav_cents"] and fee == report["fees_cents"], "REPORT_AMOUNT_CONFLICT")
    model = Workspace(view, run_id=report["run_id"], account_id=report["account_id"],
                      expected_sha256=trusted["view"], permissions={"read"}, now=now)
    page = model.query("performance", record_id=report["report_id"])
    binding = page["binding"]
    _require(all(binding[k] == report[k] for k in ("mode", "ledger_id", "report_id", "currency",
                 "config_id", "scope", "event_upper_seq", "source_run_id"))
             and binding["ledger_snapshot_sha256"] == ledger["digest"]
             and binding["source_ledger_sha256"] == ledger["history_digest"]
             and binding["strategy_id"] == (report["strategy_ids"][0] if
                 len(report["strategy_ids"]) == 1 else "combined")
             and _time(binding["valuation_at_utc"]) == _time(report["as_of"]),
             "PORTAL_BINDING_CONFLICT")
    _require(page["items"] and len(page["items"]) == 1, "PORTAL_REPORT_MISSING")
    item = page["items"][0]
    _require(item.get("source_sha256") == trusted["report"] and
             _time(report["checked_at"]) <= _time(item["available_at"]) and
             _units(item["nav_cents"]) == nav and _units(item["fees_cents"]) == fee,
             "PORTAL_AMOUNT_OR_SOURCE")
    _require(set(report["gaps"]) <= set(view.get("gaps", {}).get("performance", [])),
             "LOST_LIMITATIONS")
    _display(model, view, ledger, series["points"][0], prices, nav, fee, report["report_id"])
    return dict(checked_at=now, report_id=report["report_id"], nav_cents=nav, fees_cents=fee,
                input_sha256=trusted["inputs"], report_sha256=trusted["report"],
                view_sha256=trusted["view"], event_upper_seq=ledger["event_upper_seq"],
                gaps=list(report["gaps"]), business="unverified", execution_eligible=False)
