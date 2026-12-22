"""Look up an exact-window SPY comparator in the existing licensed local snapshot."""
from fractions import Fraction
from decimal import Decimal
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
sys.path[:0] = [str(MAP / "V1.2中控联调"), str(HERE.parents[1] / "selection"), str(HERE.parents[1] / "portal")]
from historical_market_benchmark import SOURCE, read_table
from performance import BASIS, document, instant, require
from selection import load_source

LICENSE = SOURCE / "DATA_HANDOFF.md"


def exact_window(ledger):
    _, refs, sessions, _, _ = load_source()
    market_opens = {date: session_open for date, session_open, _ in sessions}
    clock = [row["as_of"] for row in ledger["valuations"]]
    dates = [instant(at).date().isoformat() for at in clock]
    require(len(dates) == 4 and sorted(set(dates)) == dates
            and all(instant(stamp) == market_opens[day] for stamp, day in zip(clock, dates)),
            "VALUATION_GRID_NOT_EXACT_EXCHANGE_OPEN")
    return clock, dates, refs["calendar"]


def build(ledger, wall_clock):
    clock, dates, calendar_ref = exact_window(ledger)
    license_notes = LICENSE.read_text()
    require("用户已购买 Full History Bundle" in license_notes and "研究对话" in license_notes, "LICENSE_PROVENANCE_MISSING")
    identity, identity_ref = read_table("tickers", [("ticker", "==", "SPY")],
                                        ["ticker", "permaticker", "table", "category"])
    require(len(identity) == 1 and tuple(identity[0][key] for key in ("permaticker", "table", "category"))
            == ("118691", "funds", "ETF"), "SPY_IDENTITY_AMBIGUOUS")
    quotes, quote_ref = read_table("funds", [("ticker", "==", "SPY"), ("date", "in", dates)],
                                   ["ticker", "date", "open", "volume"])
    prices = {row["date"]: Decimal(row["open"]) for row in quotes}
    require(len(quotes) == len(prices) and sorted(prices) == dates and all(
        prices[row["date"]].is_finite() and prices[row["date"]] > 0
        and Decimal(row["volume"]) > 0 for row in quotes), "SPY_OPEN_COVERAGE_MISSING")
    actions, action_ref = read_table("actions", [("ticker", "==", "SPY"),
                                                  ("date", ">=", dates[0]), ("date", "<=", dates[-1])],
                                     ["date", "ticker", "action", "value"])
    require(all(row["action"] == "dividend" and row["date"] not in dates and Decimal(row["value"]).is_finite()
                and Decimal(row["value"]) >= 0 for row in actions), "SPY_ACTION_NOT_SUPPORTED_AT_WINDOW_EDGE")
    availability = wall_clock()
    require(instant(availability) >= instant(clock[-1]), "BENCHMARK_AVAILABILITY_BACKDATED")
    rate = Decimal("0.001")
    accrued, periods = Decimal(0), []
    for i, (start, end) in enumerate(zip(dates, dates[1:])):
        start_value = prices[start] + accrued
        accrued += sum(Decimal(row["value"]) for row in actions if start < row["date"] < end)
        gross = (prices[end] + accrued) / start_value - 1
        if i == 0:
            cost = (1 + gross) - (1 + gross) / (1 + rate)
        elif i == len(dates) - 2:
            cost = prices[end] * rate / start_value
        else:
            cost = Decimal(0)
        periods.append({"start_at": clock[i], "end_at": clock[i + 1], "available_at": availability,
                        "gross_return": str(gross), "cost_fraction": str(cost)})
    quote_basis = ledger["valuation_basis"]
    provenance = {"quote_source": quote_ref, "action_source": action_ref, "identity_source": identity_ref,
                  "calendar_source": calendar_ref, "identity": identity[0], "opens": sorted(quotes, key=lambda row: row["date"]),
                  "dividends": sorted(actions, key=lambda row: row["date"]), "fee_bps_each_side": 10}
    direct = (Fraction(prices[dates[-1]]) * (1 - Fraction(rate)) + Fraction(accrued)) / (
        Fraction(prices[dates[0]]) * (1 + Fraction(rate))) - 1
    return {
        "status": "bound_exact_open_market", "source": provenance,
        "net_fraction_independent": [direct.numerator, direct.denominator],
        "benchmarks": {"market": {
            "kind": "market", "scope": ledger["scope"], "currency": ledger["currency"], "return_basis": BASIS,
            "valuation_basis": quote_basis, "benchmark_id": "SPY_2018_research_buy_hold",
            "source": "pinned local Sharadar funds and dividend actions / SPY",
            "version": document(provenance)[1], "license_ref": str(LICENSE), "cost_policy": "10_bps_buy_and_sell",
            "periods": periods}},
    }
