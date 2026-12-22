"""Bind three exact frozen same-pool seats to the issuers' historical merger terms."""
from collections import Counter
from copy import deepcopy
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
import json
from importlib.util import module_from_spec, spec_from_file_location
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
sys.path.insert(0, str(SELECTION / "wave21"))
import same_pool as model

KIND = "eligible_universe_equal_weight"
MONTH = "202012"
RETAINED = "research_cash_receivables_smtx_and_unopened_cash_counterfactual"
CASES = {
    "DCOM1": {"old": 197133, "successor": 198128, "archive_successor_ticker": "DCOM", "ratio": "0.648",
              "old_cusip": "253922108", "successor_cusip": "25432X102", "effective_date": "2021-02-01",
              "source_urls": ["https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-10",
                              "https://www.sec.gov/Archives/edgar/data/846617/000110465920116784/tm2028785-5_424b3.htm"]},
    "MCEP": {"old": 192234, "successor": 196479, "archive_successor_ticker": "MCF", "ratio": "1.75",
             "old_cusip": "59560V208", "successor_cusip": "21075N204", "effective_date": "2021-01-21",
             "source_urls": ["https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-2",
                             "https://www.sec.gov/Archives/edgar/data/1071993/000119312521012915/d45293d8k.htm"]},
    "EIDX": {"old": 116512, "successor": 110695, "archive_successor_ticker": "BBIO", "ratio": "1.85",
             "old_cusip": "28249H104", "successor_cusip": "10806X102", "effective_date": "2021-01-26",
             "source_urls": ["https://www.sec.gov/Archives/edgar/data/1731831/000119312521017109/d118113d8k.htm",
                             "https://www.sec.gov/Archives/edgar/data/1731831/000119312520317635/d87012d424b3.htm",
                             "https://infomemo.theocc.com/infomemos?number=48209"]},
}


def read(path):
    return json.loads(path.read_bytes())


def ref(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": model.file_digest(stream, "sha256").hexdigest()}


def write(path, payload):
    with path.open("x", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")
    assert read(path) == payload


def all_label_coverage(coverage, label_refs):
    periods = {}
    for month, pin in label_refs.items():
        with model.check_ref(pin).open(newline="", encoding="utf-8") as stream:
            rows = [row for row in csv.DictReader(stream) if row["horizon_id"] == "1m"]
        assert rows and len({r["security_id"] for r in rows}) == len(rows)
        assert all(r["period_id"] == month and bool(r["forward_return"]) == (r["label_status"] == "valid") for r in rows)
        periods[month] = dict(Counter(r["label_status"] for r in rows))
    assert len(periods) == 48 and len(coverage) == 46
    missing = {m: sum(n for status, n in counts.items() if status != "valid") for m, counts in periods.items()}
    assert all(missing.values())
    windows = [{"order": row["order"], "score_months": row["score_months"], "strategy_pair_state": row["state"],
                "frozen_missing_return_rows": sum(missing[month] for month in row["score_months"])} for row in coverage]
    return {"periods": periods, "windows": windows, "fully_covered_frozen_label_months": 0,
            "fully_covered_frozen_label_windows": 0, "smallest_frozen_month_gap": min(missing.values())}


def exact_dcom_cash_model(archive, refs, original):
    # February 1 is the closing date proved by Nasdaq. Use the sealed Nasdaq session grid.
    import gzip

    calendar = gzip.decompress(model.check_ref(refs["calendar"]).read_bytes()).decode()
    closes = [row["session_date"] for row in csv.DictReader(calendar.splitlines()) if row["session_date"] < "2021-02-01"]
    period = closes[-14:-4]
    assert len(period) == 10 and period[0] == "2021-01-11" and period[-1] == "2021-01-25"
    archive_path = archive / "clean/stocks.parquet"
    rows = pq.read_table(archive_path, columns=["ticker", "date", "close", "closeunadj", "lastupdated"],
                         filters=[("ticker", "==", "DCOM"), ("date", "in", period)], use_threads=False,
                         pre_buffer=False).to_pylist()
    rows.sort(key=lambda row: row["date"])
    assert [row["date"] for row in rows] == period and all(row["closeunadj"] == row["close"] for row in rows)
    average = sum(Decimal(row["closeunadj"]) for row in rows) / len(rows)
    budget = Decimal(original["starting_slot_usd"])
    old_shares = model.entry_size(Decimal(original["entry_open"]), budget)
    expected_shares = old_shares * Decimal(CASES["DCOM1"]["ratio"])
    assert old_shares == Decimal(original["modeled_quantity"]) and 0 < expected_shares < 1
    # Under a separate record-holder scenario this small allocation is all fractional consideration.
    cash = model.cents(expected_shares * average)
    fee = Decimal(original["buy_fee"])
    notional = Decimal(original["buy_notional"])
    gross = (budget - notional + cash) / budget - 1
    end = budget - notional - fee + cash
    return {"schedule_dates": period, "unadjusted_vendor_closes": rows, "vendor_average_usd": str(average),
            "old_virtual_shares": str(old_shares), "exact_successor_share_equivalent": str(expected_shares),
            "whole_successor_shares_in_separate_holder_scenario": 0, "modeled_cash_receivable_usd": str(cash),
            "modeled_ending_value_usd": str(end), "modeled_entry_fee_usd": str(fee),
            "benchmark_model_gross_return": str(gross), "close_basis_exchange_or_paying_agent_attested": False,
            "actual_fractional_allocation_or_payment": None, "source_audit": ref(archive / "clean/stocks.audit.json")}


def preview_04(selection, candidate, now):
    template_path = SELECTION / "wave24/benchmark_packets.json"
    latest = read(SELECTION / "wave24/readback.json")
    assert ref(template_path)["sha256"] == latest["deterministic_output_hashes"][template_path.name]
    template = read(template_path)[RETAINED]
    packet = deepcopy(template)
    packet.update(benchmark_id="wave30-isolated-dime-fractional-receivable-scenario",
                  version="wave30-isolated-research-v1",
                  source="Wave24 frozen pool and privately modeled Dime receivable with licensed historical vendor closes")
    security = "SHARADAR:" + str(CASES["DCOM1"]["old"])
    periods = packet["periods"]
    member_returns = periods[0]["member_gross_returns"]
    assert len(periods) == 3 and security in member_returns and member_returns[security] is None
    assert set(member_returns) == set(periods[0]["eligibility"]["members"]) and len(member_returns) == 2590
    member_returns[security] = candidate["benchmark_model_gross_return"]
    periods[0]["cost_fraction"] = str(Decimal(periods[0]["cost_fraction"]) +
                                     Decimal(candidate["modeled_entry_fee_usd"]) / Decimal(1000))
    for period in periods:
        period["available_at"] = now
    native_path = SELECTION.parent / "portal/performance.py"
    spec = spec_from_file_location("wave30_native_report", native_path)
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    market = read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    reports, summaries = {}, {}
    for strategy, binding in selection["original_strategy_reports"].items():
        ledger = model.load_json(binding["04_input_ref"])
        baseline = model.load_json(binding["report_ref"])
        assert native.build_report(ledger, market) == baseline
        before = native.build_report(ledger, {**market, KIND: template})
        after = native.build_report(ledger, {**market, KIND: packet})
        assert {key for key in after if after[key] != before[key]} <= {"report_id", "benchmark_input_sha256", "benchmarks"}
        assert after["benchmarks"]["market"] == baseline["benchmarks"]["market"]
        a, b = [native.benchmark_result(KIND, {**source, "periods":[source["periods"][0]]}, ledger,
                                       baseline["valuations"][:2]) for source in (template, packet)]
        assert len(a["missing_members"]) == 16 and set(b["missing_members"]) == set(a["missing_members"]) - {security}
        assert after["benchmarks"][KIND]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        assert "cumulative_net_return_pct" not in after["benchmarks"][KIND]
        reports[strategy] = after
        summaries[strategy] = {"starting_missing": len(a["missing_members"]), "research_scenario_missing": len(b["missing_members"]),
                               "official_report_original_sha256": binding["report_ref"]["sha256"],
                               "same_pool_benchmark_status": after["benchmarks"][KIND]["reason"]}
    return packet, reports, summaries


def main():
    coverage, labels, refs, _, _ = model.load_inputs()
    frozen = read(SELECTION / "wave21/comparison.json")
    assert frozen["selected_window"]["order"] == 36 and frozen["quarterly_full_mother_return"] is None
    project = SELECTION.parents[3]
    archive = project / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
    original_seats = SELECTION / "wave21/selected_window_seats.csv"
    with original_seats.open(encoding="utf-8", newline="") as f:
        seats = {r["security_id"]: r for r in csv.DictReader(f) if r["score_month"] == MONTH}
    assert len(seats) == 2590
    instruments = sorted({str(case[k]) for case in CASES.values() for k in ("old", "successor")})
    table = pq.read_table(archive / "clean/tickers.parquet", columns=["permaticker", "table", "ticker", "cusips", "category"],
                          filters=[("permaticker", "in", instruments), ("table", "==", "stocks")]).to_pylist()
    mapped = {int(row["permaticker"]): row for row in table}
    assert len(mapped) == len(table) == 6
    quotes = model.group_table(refs["quotes"], [("permaticker", "in", sorted(mapped)),
                                ("date", "in", [date(2021,1,4), date(2021,2,1)])],
                               ["permaticker", "date", "ticker", "open", "volume", "field_issue_mask", "zero_volume"])
    grid = {(row["permaticker"], row["date"]): row for row in quotes}
    assert len(grid) == len(quotes)
    for name, case in CASES.items():
        seat = seats["SHARADAR:" + str(case["old"])]
        assert seat["outcome"] == "UNKNOWN_SLOT" and seat["membership_ticker"] == name
        assert case["old_cusip"] in mapped[case["old"]]["cusips"].split()
        assert case["successor_cusip"] in mapped[case["successor"]]["cusips"].split()
        enter = grid[(case["old"], date(2021,1,4))]
        finish = grid[(case["successor"], date(2021,2,1))]
        assert finish["ticker"] == case["archive_successor_ticker"] and str(enter["open"]) == seat["entry_open"]
        assert model.open_status(enter) == model.open_status(finish) == "POSITIVE_FROZEN_DAILY_OPEN"
        case.update(frozen_seat=seat["security_id"], frozen_entry_open=seat["entry_open"],
                    successor_research_open=str(finish["open"]), quantity_per_seat=seat["modeled_quantity"],
                    formal_return=None)
    CASES["MCEP"]["blocker"] = "Issuer and Nasdaq identify an LP common unit; original frozen vendor pool classified it as common stock"
    CASES["EIDX"]["blocker"] = "Non-election share ratio established; prescribed Nasdaq five-day VWAP and holder settlement remain unproved"
    CASES["DCOM1"]["blocker"] = "Vendor closes reproduce the contractual pricing rule; official closing-price basis and actual holder payment remain unproved"
    candidate = exact_dcom_cash_model(archive, refs, seats["SHARADAR:197133"])
    now = datetime.now(timezone.utc).isoformat()
    packet, reports, previews = preview_04(frozen, candidate, now)
    write(HERE / "ISOLATED_04_BENCHMARK.json", packet)
    write(HERE / "ISOLATED_04_REPORTS.json", reports)
    write(HERE / "ACTUAL_EVIDENCE.json", {"status": "THREE_FROZEN_MERGER_SEATS_VERIFIED_ONE_ISOLATED_04_SCENARIO",
          "at": now, "coverage": all_label_coverage(coverage, labels), "benchmark_window": 36,
          "cases": CASES, "dime_separate_holder_reconstruction": candidate, "native_04_preview": previews,
          "formal_return_added": 0, "formal_membership_changed": False, "original_frozen_labels_changed": False,
          "selected_seats": ref(original_seats), "rights": refs["source_rights"], "quotes": refs["quotes"]})
    print(HERE / "ACTUAL_EVIDENCE.json")


if __name__ == "__main__":
    with localcontext() as context:
        context.prec = 48
        main()
