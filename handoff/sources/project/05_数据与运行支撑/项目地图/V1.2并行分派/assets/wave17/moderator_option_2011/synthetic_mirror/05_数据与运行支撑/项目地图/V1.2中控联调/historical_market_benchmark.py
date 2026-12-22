"""Bind a SPY research benchmark to the historical rotation's exact windows."""
from decimal import Decimal
from hashlib import file_digest
import json
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[2] / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
PINS = {
    "funds": "0f0afcb212c427fca35cacb610f469b104ecb5a73fba9c9b5488112ea0e55f70",
    "actions": "7d49a947786f1e8379524c48379e8aed5d263146568e97477be52b0dcf28aa4f",
    "tickers": "8c8d546b8f727d494645dc7694028a1c3144dc7f049f9505ca380427b3e1e9b4",
}


def read_table(table, filters, columns):
    path = SOURCE / "clean" / f"{table}.parquet"
    audit = json.loads(path.with_suffix(".audit.json").read_bytes())
    original = path.stat()
    with path.open("rb") as handle:
        digest = file_digest(handle, "sha256").hexdigest()
    if digest != PINS[table] or digest != audit["parquet_sha256"]:
        raise ValueError(f"Source binding drift for {table}")
    rows = pq.read_table(path, columns=columns, filters=filters, pre_buffer=False,
                         use_threads=False).to_pylist()
    current = path.stat()
    if (original.st_ino, original.st_size, original.st_mtime_ns) != (
            current.st_ino, current.st_size, current.st_mtime_ns):
        raise ValueError(f"Source changed while reading {table}")
    return rows, dict(path=str(path), sha256=digest, bytes=current.st_size)


def build():
    rotation = HERE / "historical_cost_replay.json"
    verification = json.loads((HERE / "historical_cost_replay_verification.json").read_bytes())
    with rotation.open("rb") as handle:
        sha = file_digest(handle, "sha256").hexdigest()
        if sha != verification["artifact_sha256"]:
            raise ValueError("Historical strategy evidence changed")
        handle.seek(0)
        report = json.load(handle, parse_float=Decimal)
    windows = report["inputs"]["Mom12m"]
    dates = [windows[0]["entry"][:10], *(window["exit"][:10] for window in windows)]
    if [window["entry"][:10] for window in windows] != dates[:-1] or sorted(set(dates)) != dates:
        raise ValueError("Expected non-overlapping consecutive open windows")
    identity, identity_ref = read_table("tickers", [("ticker", "==", "SPY")],
                                        ["ticker", "permaticker", "table", "name", "exchange", "category"])
    if len(identity) != 1 or (identity[0]["permaticker"], identity[0]["table"], identity[0]["category"]) != (
            "118691", "funds", "ETF"):
        raise ValueError("SPY identity is ambiguous")
    quotes, quote_ref = read_table("funds", [("ticker", "==", "SPY"), ("date", "in", dates)],
                                   ["ticker", "date", "open", "volume"])
    prices = {row["date"]: Decimal(row["open"]) for row in quotes}
    if len(quotes) != len(prices) or sorted(prices) != dates or any(
            not prices[row["date"]].is_finite() or prices[row["date"]] <= 0
            or Decimal(row["volume"]) <= 0 for row in quotes):
        raise ValueError("Incomplete opening quote coverage")
    actions, action_ref = read_table("actions", [("ticker", "==", "SPY"),
                                                  ("date", ">=", dates[0]), ("date", "<=", dates[-1])],
                                      ["date", "action", "ticker", "value"])
    if any(row["action"] != "dividend" or row["date"] in dates or
           not Decimal(row["value"]).is_finite() or Decimal(row["value"]) < 0 for row in actions):
        raise ValueError("Unsupported SPY corporate action on the research window")
    periods = []
    accrued = Decimal(0)
    for begin, end, window in zip(dates[:-1], dates[1:], windows, strict=True):
        dividend = sum(Decimal(row["value"]) for row in actions if begin < row["date"] < end)
        start_value = prices[begin] + accrued
        accrued += dividend
        periods.append(dict(period=window["period"], entry=window["entry"], exit=window["exit"],
                            dividend_per_share=str(dividend), cash_per_share=str(accrued),
                            hold_return=str((prices[end] + accrued) / start_value - 1)))
    fees = []
    for scenario in report["results"]["Mom12m"]["scenarios"]:
        bps = scenario["cost_bps_one_way"]
        rate = Decimal(bps) / 10000
        shares = Decimal(1000) / (prices[dates[0]] * (1 + rate))
        terminal = shares * (prices[dates[-1]] * (1 - rate) + accrued)
        net = terminal / 1000 - 1
        fees.append(dict(cost_bps_one_way=bps, terminal_nav=str(terminal), net_return=str(net),
                         buy_sell_assumed_fees=str(shares * rate * (prices[dates[0]] + prices[dates[-1]])),
                         mom12m_minus_spy_return=str(scenario["net_return"] - net)))
    return dict(status="RESEARCH_MARKET_BENCHMARK_BOUND", identity=identity[0],
                identity_source=identity_ref, quote_source=quote_ref, action_source=action_ref,
                strategy_report_sha256=sha, quotes=sorted(quotes, key=lambda row: row["date"]),
                actions=sorted(actions, key=lambda row: row["date"]), periods=periods, scenarios=fees,
                basis="Buy and hold through exact 02 windows; cash distributions at matching economic valuation, no reinvestment",
                limits=["SPY is a research benchmark candidate", "Only the frozen three periods",
                        "Transaction costs are sensitivity assumptions", "Not ETF execution or adoption evidence"])


if __name__ == "__main__":
    output = build()
    print(json.dumps(output, ensure_ascii=False, indent=2))
