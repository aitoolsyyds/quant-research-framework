"""Independently reopen the row output and reproduce it in rational arithmetic."""
from collections import Counter, defaultdict
from contextlib import closing
import csv
from datetime import date, datetime
from fractions import Fraction as F
from hashlib import file_digest
from pathlib import Path
import json
import math
import sqlite3

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
UNIT, CAPITAL, TOL = F(1, 10**6), F(1000), F(1, 10**38)


def path_for(ref):
    path = Path(ref["path"])
    with path.open("rb") as handle:
        assert file_digest(handle, "sha256").hexdigest() == ref["sha256"], path
    return path


def rounded(value):
    return F((100 * value + F(1, 2)) // 1, 100)


def valid_open(row):
    return (row is not None and row["open"] is not None and math.isfinite(row["open"]) and row["open"] > 0
            and row["volume"] is not None and math.isfinite(row["volume"]) and row["volume"] > 0
            and row["zero_volume"] is False and row["field_issue_mask"] == 0)


def check_price_export(record, prefix, raw):
    assert record[prefix + "_open"] == (str(raw["open"]) if raw and raw["open"] is not None else "")
    assert record[prefix + "_daily_volume"] == (str(raw["volume"]) if raw and raw["volume"] is not None else "")
    assert record[prefix + "_field_issue_mask"] == (str(raw["field_issue_mask"]) if raw else "")


def independent_period(rows, frozen, members, quotes, aggregate):
    month, n = aggregate["score_month"], len(members)
    assert n == len(rows) == len(frozen) == aggregate["frozen_mother_n"]
    assert set(members) == set(frozen) == {row["security_id"] for row in rows}
    priceable, unknown, retained, entered_unknown = 0, 0, 0, 0
    net_sum = F(0)
    fee_sum = F(0)
    budget = CAPITAL / n
    for seat in rows:
        name, member = seat["security_id"], members[seat["security_id"]]
        label = frozen[name]
        first, last = (date.fromisoformat(seat[key][:10]) for key in ("entry_at", "exit_at"))
        before, after = (quotes.get((member["permaticker"], day)) for day in (first, last))
        assert seat["exchange_at_decision"] == member["exchange_reconstructed"] == "NASDAQ"
        assert seat["slot_weight_exact"] == f"1/{n}" and seat["score_month"] == month
        assert seat["frozen_label_status"] == label["label_status"] and seat["frozen_label_return"] == label["forward_return"]
        assert datetime.fromisoformat(label["signal_available_at"]) == datetime.fromisoformat(seat["decision_at"])
        assert datetime.fromisoformat(member["eligibility_asof_utc"]) <= datetime.fromisoformat(seat["decision_at"])
        assert datetime.fromisoformat(label["expected_entry_at"]) == datetime.fromisoformat(seat["entry_at"])
        assert datetime.fromisoformat(label["expected_exit_at"]) == datetime.fromisoformat(seat["exit_at"])
        check_price_export(seat, "entry", before)
        check_price_export(seat, "exit", after)
        investable = valid_open(before) and (not member["last_trade_exit_date"] or
                       date.fromisoformat(member["last_trade_exit_date"]) >= first) and (
                       not member["life_start_date"] or date.fromisoformat(member["life_start_date"]) <= first)
        if not investable:
            assert seat["outcome"] == "UNKNOWN_SLOT" and not seat["modeled_quantity"] and not seat["buy_notional"]
            assert not seat["ending_value"] and not seat["modeled_return"]
            unknown += 1
            continue
        entry = F(str(before["open"]))
        qty = F(seat["modeled_quantity"])
        assert qty >= 0 and (qty / UNIT).denominator == 1 and qty * entry <= budget
        buy = rounded(qty * entry)
        open_fee = rounded(buy / 1000)
        plus_one = (qty + UNIT) * entry
        assert plus_one > budget or rounded(plus_one) + rounded(rounded(plus_one) / 1000) > budget
        assert buy + open_fee <= budget and F(seat["buy_notional"]) == buy and F(seat["buy_fee"]) == open_fee
        if qty == 0:
            assert seat["outcome"] == "MODEL_CASH_RETAINED" and seat["modeled_return"] == "0"
            assert abs(F(seat["ending_value"]) - budget) < TOL
            retained += 1
            continue
        economics_known = label["label_status"] == "valid" and valid_open(after)
        if economics_known:
            closed = F(str(after["open"]))
            residual = 1 + F(label["forward_return"]) - closed / entry
            economics_known = residual >= -F(1, 10**10)
        if not economics_known:
            assert seat["outcome"] == "UNKNOWN_SLOT" and not seat["ending_value"] and not seat["modeled_return"]
            entered_unknown += 1
            unknown += 1
            continue
        distribution = F(0) if abs(residual) <= F(1, 10**10) else rounded(qty * entry * residual)
        sell = rounded(qty * closed)
        close_fee = rounded(sell / 1000)
        terminal = budget - buy - open_fee + sell - close_fee + distribution
        net = terminal / budget - 1
        assert seat["outcome"] == "COMPLETE_MODELED_SLOT"
        assert F(seat["economic_income"]) == distribution
        assert F(seat["sell_notional"]) == sell and F(seat["sell_fee"]) == close_fee
        assert abs(F(seat["ending_value"]) - terminal) < TOL and abs(F(seat["modeled_return"]) - net) < TOL
        net_sum += net
        fee_sum += open_fee + close_fee
        priceable += 1
    assert (priceable, retained, unknown) == tuple(aggregate["slot_states"][k] for k in
         ("COMPLETE_MODELED_SLOT", "MODEL_CASH_RETAINED", "UNKNOWN_SLOT"))
    assert entered_unknown == aggregate["unknown_after_model_buy"]
    assert unknown and aggregate["research_model_full_return"] is None and aggregate["frozen_formal_full_return"] is None
    assert F(aggregate["priced_model_buy_and_sale_fees_usd"]) == fee_sum
    results = {"known_net_contribution_at_mother_denominator": net_sum/n,
               "ex_post_priced_only_net_mean": net_sum/priceable,
               "ex_post_drop_unknown_keep_model_cash_mean": net_sum/(priceable+retained),
               "nonnegative_ending_wealth_lower_bound_only": (net_sum-unknown)/n,
               "priceable_subset_minus_known_mother_contribution_pp": (net_sum/priceable-net_sum/n)*100}
    for key, value in results.items():
        assert abs(F(aggregate[key])-value) < TOL, (month, key)
    return results


def main():
    report = json.loads((HERE / "comparison.json").read_bytes())
    census = json.loads((HERE / "coverage_census.json").read_bytes())
    rows = defaultdict(list)
    with (HERE / "selected_window_seats.csv").open(newline="") as handle:
        for row in csv.DictReader(handle):
            rows[row["score_month"]].append(row)
    refs = report["input_refs"]
    months = list(rows)
    shortlist = [row for row in census["windows"] if row["routine_comparison_candidate"]]
    chosen = min(shortlist, key=lambda row: (F(row["unknown_seats"], row["frozen_mother_seat_months"]), row["order"]))
    assert len(census["windows"]) == 46 and len(shortlist) == 13 and chosen == census["selected"] == report["selected_window"]
    assert chosen["order"] == 36 and months == chosen["score_months"]
    raw_members = pq.read_table(path_for(refs["eligibility"]), filters=[("score_month", "in", list(map(int, months))),
                              ("eligible", "==", True)], columns=["security_id", "score_month", "permaticker",
                              "exchange_reconstructed", "eligibility_asof_utc", "life_start_date", "last_trade_exit_date"]).to_pylist()
    members = defaultdict(dict)
    for row in raw_members:
        month, name = str(row["score_month"]), row["security_id"]
        assert name == f"SHARADAR:{row['permaticker']}" and name not in members[month]
        members[month][name] = row
    keys = sorted({row["permaticker"] for row in raw_members})
    days = sorted({date.fromisoformat(row[key][:10]) for sub in rows.values() for row in sub for key in ("entry_at", "exit_at")})
    raw_quotes = pq.read_table(path_for(refs["quotes"]), filters=[("permaticker", "in", keys), ("date", "in", days)],
                              columns=["permaticker", "date", "open", "volume", "zero_volume", "field_issue_mask"]).to_pylist()
    quotes = {(row["permaticker"], row["date"]): row for row in raw_quotes}
    assert len(quotes) == len(raw_quotes)
    prices_ = []
    for summary in report["periods"]:
        month = summary["score_month"]
        with path_for(report["selected_label_refs"][month]).open(newline="") as handle:
            scope = [row for row in csv.DictReader(handle) if row["horizon_id"] == "1m"]
        labs = {row["security_id"]: row for row in scope}
        assert len(labs) == len(scope)
        prices_.append(independent_period(rows[month], labs, members[month], quotes, summary))
    for metric, output in {
        "ex_post_priced_only_net_mean": "rebalanced_priced_only_diagnostic_net_decimal",
        "ex_post_drop_unknown_keep_model_cash_mean": "rebalanced_drop_unknown_keep_cash_diagnostic_net_decimal",
        "nonnegative_ending_wealth_lower_bound_only":
            "benchmark_model_hypothetical_all_unknown_lose_full_slot_lower_bound_net_decimal",
    }.items():
        gross = math.prod(1 + row[metric] for row in prices_)
        assert abs(F(report[output]) - (gross - 1)) < TOL
    run_ids = []
    for factor, original in report["original_strategy_reports"].items():
        report_body = json.loads(path_for(original["report_ref"]).read_bytes())
        book = json.loads(path_for(original["source_book_ref"]).read_bytes())
        ledger_path = Path(original["source_book_ref"]["path"]).parent / "ledger.sqlite3"
        with closing(sqlite3.connect(ledger_path.resolve().as_uri()+"?mode=ro", uri=True)) as db:
            assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
            assert db.execute("SELECT run_id FROM portfolio_runs").fetchall() == [(book["run_id"],)]
            sqlite_events = [json.loads(row[0]) for row in db.execute("SELECT snapshot FROM portfolio_events ORDER BY seq")]
        assert sqlite_events == book["events"] and report_body["report_id"] == original["report_id"]
        assert report_body["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing"
        assert F(report_body["closing_nav"]) == F(sqlite_events[-1]["cash"])
        run_ids.append(book["run_id"])
    outcomes = Counter(row["outcome"] for group in rows.values() for row in group)
    assert outcomes == {"COMPLETE_MODELED_SLOT": 7769, "MODEL_CASH_RETAINED": 62, "UNKNOWN_SLOT": 68}
    assert report["formal_same_pool_windows_added"] == 0 and report["quarterly_full_mother_return"] is None
    state = {"status": "PASS", "reopened_frozen_seat_months": sum(outcomes.values()), "states": dict(outcomes),
             "quarter_diagnostic_compounds": 3, "volume_and_lifecycle_rechecked": True,
             "prior_strategy_sqlite_run_ids": run_ids, "full_mother_return_remains_null": True}
    (HERE / "verification.json").write_text(json.dumps(state, indent=2) + "\n")
    print(json.dumps(state))


if __name__ == "__main__":
    main()
