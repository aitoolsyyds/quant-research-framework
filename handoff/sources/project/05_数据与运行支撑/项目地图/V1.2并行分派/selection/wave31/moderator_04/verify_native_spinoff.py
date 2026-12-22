"""Read the isolated Verint scenario through the unchanged production 04 report builder."""
from copy import deepcopy
import csv
from decimal import Decimal, localcontext
from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
SELECTION = WAVE.parent
sys.path.insert(0, str(SELECTION / "wave30"))
import merger_reconstruction as prior

KIND = prior.KIND
SECURITY = "SHARADAR:195658"
MONTH = "202101"


def native_reports():
    worker = prior.read(WAVE / "RESULT.json")
    original = prior.read(SELECTION / "wave21/comparison.json")
    _, _, refs, _, _ = prior.model.load_inputs()
    seat_path = SELECTION / "wave21/selected_window_seats.csv"
    with seat_path.open(newline="", encoding="utf-8") as stream:
        seat, = (row for row in csv.DictReader(stream)
                 if row["score_month"] == MONTH and row["security_id"] == SECURITY)
    assert seat["outcome"] == "UNKNOWN_SLOT" and seat["membership_ticker"] == "VRNT"
    assert seat["frozen_label_status"] == "action_unresolved"
    ticker_path = SELECTION.parents[3] / (
        "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/tickers.parquet"
    )
    child, = prior.pq.read_table(ticker_path, columns=["permaticker", "cusips"],
                                 filters=[("ticker", "==", "CGNT"), ("table", "==", "stocks")]).to_pylist()
    assert "M25133105" in child["cusips"].split()
    child_id = int(child["permaticker"])
    enter_day, exit_day = date(2021, 2, 1), date(2021, 3, 1)
    quote_cols = ["permaticker", "date", "ticker", "open", "volume", "field_issue_mask", "zero_volume"]
    quotes = prior.model.group_table(refs["quotes"], [("permaticker", "in", [195658, child_id]),
                                                     ("date", "in", [enter_day, exit_day])], quote_cols)
    prices = {(row["ticker"], row["date"]): row for row in quotes}
    enter = prices[("VRNT", enter_day)]
    finish = prices[("VRNT", exit_day)]
    spin = prices[("CGNT", exit_day)]
    assert all(prior.model.open_status(row) == "POSITIVE_FROZEN_DAILY_OPEN" for row in (enter, finish, spin))
    assert str(enter["open"]) == seat["entry_open"] and str(finish["open"]) == seat["exit_open"]
    assert tuple(Decimal(str(row["open"])) for row in (enter, finish, spin)) == (
        Decimal("74.61"), Decimal("49.94"), Decimal("29.16"))
    budget, quantity = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
    assert quantity == prior.model.entry_size(Decimal(str(enter["open"])), budget)
    opening, parent_exit, child_exit = [prior.model.cents(quantity * Decimal(str(row["open"])))
                                          for row in (enter, finish, spin)]
    fees = sum(prior.model.cents(value / Decimal(1000)) for value in (opening, parent_exit, child_exit))
    assert (opening, parent_exit, child_exit, fees) == (
        Decimal("0.38"), Decimal("0.25"), Decimal("0.15"), Decimal("0.00"))
    gross = (budget - opening + parent_exit + child_exit) / budget - 1
    reported = Decimal(worker["isolated_overlay"]["benchmark_model_gross_return"])
    assert abs(gross - reported) < Decimal("1e-27")

    previous_path = SELECTION / "wave30/ISOLATED_04_BENCHMARK.json"
    previous = prior.read(previous_path)
    replacement = deepcopy(previous)
    replacement.update(benchmark_id="wave31-isolated-verint-spinoff-scenario",
                       version="wave31-isolated-research-v1",
                       source="Wave30 isolated scenario plus the isolated Verint 1:1 Cognyte entitlement")
    assert previous["scope"] == replacement["scope"] == "historical_research_only"
    output_period = replacement["periods"][1]
    assert output_period["member_gross_returns"][SECURITY] is None
    output_period["member_gross_returns"][SECURITY] = str(gross)
    observed_at = datetime.now(timezone.utc).isoformat()
    for period in replacement["periods"]:
        period["available_at"] = observed_at
    missing = [
        [sum(value is None for value in period["member_gross_returns"].values()) for period in packet["periods"]]
        for packet in (previous, replacement)
    ]
    assert missing == [[15, 18, 13], [15, 17, 13]]
    for before, after in zip(previous["periods"], replacement["periods"], strict=True):
        assert before["eligibility"] == after["eligibility"] and before["cost_fraction"] == after["cost_fraction"]
    assert original["selected_window"]["frozen_mother_seat_months"] == 7899
    assert original["selected_window"]["unknown_seats"] == 68 and original["quarterly_full_mother_return"] is None

    native_path = SELECTION.parent / "portal/performance.py"
    sys.path.insert(0, str(native_path.parent))
    import performance as native

    assert Path(native.__file__) == native_path
    market = prior.read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    reports, details = {}, {}
    for strategy, binding in original["original_strategy_reports"].items():
        ledger = prior.model.load_json(binding["04_input_ref"])
        baseline = prior.model.load_json(binding["report_ref"])
        assert native.build_report(ledger, market) == baseline
        before = native.build_report(ledger, {**market, KIND: previous})
        after = native.build_report(ledger, {**market, KIND: replacement})
        assert {key for key in before if before[key] != after[key]} <= {
            "report_id", "benchmark_input_sha256", "benchmarks"}
        assert after["benchmarks"]["market"] == baseline["benchmarks"]["market"]
        result = [native.benchmark_result(KIND, {**packet, "periods": [packet["periods"][1]]}, ledger,
                                          baseline["valuations"][1:3]) for packet in (previous, replacement)]
        assert set(result[0]["missing_members"]) - {SECURITY} == set(result[1]["missing_members"])
        assert len(result[0]["missing_members"]) == 18 and len(result[1]["missing_members"]) == 17
        assert after["benchmarks"][KIND]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        assert "cumulative_net_return_pct" not in after["benchmarks"][KIND]
        reports[strategy] = after
        details[strategy] = {"official_report": binding["report_ref"], "strategy_and_market_unchanged": True,
                             "isolated_period_missing_before": 18, "isolated_period_missing_after": 17}
    assert len(reports) == 2
    prior.write(HERE / "ISOLATED_BENCHMARK.json", replacement)
    prior.write(HERE / "ORIGINAL_04_REPORT_READBACK.json", reports)
    before_after = dict(zip(("before", "after"), map(sum, missing), strict=True))
    prior.write(HERE / "RESULT.json", {"status": "ORIGINAL_04_BOTH_REPORTS_REPLAYED_WITH_ISOLATED_SPINOFF",
          "at": observed_at, "security": SECURITY, "spinoff_security": f"SHARADAR:{child_id}",
          "modeled_slot_gross_return": str(gross), "fee_usd": str(fees), "official_missing": 68,
          "isolated_missing": before_after, "official_change": 0, "readbacks": details,
          "inputs": [prior.ref(WAVE / "RESULT.json"), prior.ref(previous_path), prior.ref(native_path), refs["quotes"]],
          "files": [prior.ref(HERE / name) for name in ("ISOLATED_BENCHMARK.json", "ORIGINAL_04_REPORT_READBACK.json")]})
    print(json.dumps({"isolated_missing": before_after, "native_readbacks": len(details), "formal_increment": 0}))


if __name__ == "__main__":
    with localcontext() as context:
        context.prec = 48
        native_reports()
