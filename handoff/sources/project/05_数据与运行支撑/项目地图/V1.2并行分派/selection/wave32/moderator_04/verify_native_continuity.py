"""Replay the twelve isolated SPAC continuity seats through the original 04."""
from collections import Counter
from copy import deepcopy
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
SELECTION = WAVE.parent
sys.path.insert(0, str(SELECTION / "wave30"))
import merger_reconstruction as original

MONTHS = ("202012", "202101", "202102")
BEFORE_COUNTS = (15, 17, 13)
AFTER_COUNTS = (10, 12, 11)
KIND = original.KIND


def verified_changes(worker):
    seat_path = SELECTION / "wave21/selected_window_seats.csv"
    with seat_path.open(encoding="utf-8", newline="") as stream:
        seats = {(row["score_month"], row["security_id"]): row for row in csv.DictReader(stream)}
    changes = {}
    for record in worker["isolated_overlays"]:
        key = record["score_month"], record["security_id"]
        assert key not in changes
        seat = seats[key]
        assert seat["outcome"] == "UNKNOWN_SLOT" and seat["frozen_label_status"] == "action_unresolved"
        assert seat["entry_proof"] == seat["exit_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
        budget = Decimal(seat["starting_slot_usd"])
        start, end = Decimal(seat["entry_open"]), Decimal(seat["exit_open"])
        quantity = original.model.entry_size(start, budget)
        assert quantity == Decimal(seat["modeled_quantity"])
        buy, sell = original.model.cents(start * quantity), original.model.cents(end * quantity)
        assert buy == Decimal(seat["buy_notional"])
        fees = [original.model.cents(value / Decimal(1000)) for value in (buy, sell)]
        assert fees == [Decimal(record["entry_fee_usd"]), Decimal(record["exit_fee_usd"])] == [0, 0]
        assert Decimal(record["period_cost_delta_fraction"]) == 0
        gross = (budget - buy + sell) / budget - 1
        for column in ("benchmark_model_gross_return", "benchmark_model_net_return"):
            assert abs(gross - Decimal(record[column])) < Decimal("1e-27")
        changes[key] = str(gross)
    assert len(changes) == 12
    assert Counter(month for month, _ in changes) == dict(zip(MONTHS, (5, 5, 2), strict=True))
    return changes


def verify():
    worker_path = WAVE / "RESULT.json"
    worker = original.read(worker_path)
    previous_path = SELECTION / "wave31/moderator_04/ISOLATED_BENCHMARK.json"
    previous = original.read(previous_path)
    comparison = original.read(SELECTION / "wave21/comparison.json")
    assert comparison["selected_window"]["unknown_seats"] == 68
    assert comparison["selected_window"]["frozen_mother_seat_months"] == 7899
    assert comparison["quarterly_full_mother_return"] is None
    changes = verified_changes(worker)
    candidate = deepcopy(previous)
    candidate.update(benchmark_id="wave32-isolated-spac-continuity-scenario",
                     version="wave32-isolated-research-v1",
                     source="Wave31 isolated scenario plus twelve reviewed virtual SPAC continuity seats")
    assert candidate["scope"] == "historical_research_only"
    now = datetime.now(timezone.utc).isoformat()
    for period, month in zip(candidate["periods"], MONTHS, strict=True):
        returns = period["member_gross_returns"]
        for (changed_month, security), value in changes.items():
            if changed_month == month:
                assert security in period["eligibility"]["members"] and returns[security] is None
                returns[security] = value
        period["available_at"] = now
    for before, after, count_before, count_after in zip(previous["periods"], candidate["periods"],
                                                        BEFORE_COUNTS, AFTER_COUNTS, strict=True):
        assert before["eligibility"] == after["eligibility"] and before["cost_fraction"] == after["cost_fraction"]
        assert sum(value is None for value in before["member_gross_returns"].values()) == count_before
        assert sum(value is None for value in after["member_gross_returns"].values()) == count_after

    native_path = SELECTION.parent / "portal/performance.py"
    sys.path.insert(0, str(native_path.parent))
    import performance as native

    assert Path(native.__file__) == native_path
    market = original.read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    reports, evidence = {}, {}
    for strategy, binding in comparison["original_strategy_reports"].items():
        ledger = original.model.load_json(binding["04_input_ref"])
        baseline = original.model.load_json(binding["report_ref"])
        assert native.build_report(ledger, market) == baseline
        prior = native.build_report(ledger, {**market, KIND: previous})
        actual = native.build_report(ledger, {**market, KIND: candidate})
        assert {key for key in prior if prior[key] != actual[key]} <= {
            "report_id", "benchmark_input_sha256", "benchmarks"}
        assert actual["benchmarks"]["market"] == baseline["benchmarks"]["market"]
        counts = []
        for i, month in enumerate(MONTHS):
            pre, post = [native.benchmark_result(KIND, {**packet, "periods": [packet["periods"][i]]},
                                                  ledger, baseline["valuations"][i:i+2])
                         for packet in (previous, candidate)]
            removed = {security for changed_month, security in changes if changed_month == month}
            assert set(pre["missing_members"]) - removed == set(post["missing_members"])
            counts.append([len(pre["missing_members"]), len(post["missing_members"])])
        assert counts == [[15, 10], [17, 12], [13, 11]]
        assert actual["benchmarks"][KIND]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        assert "cumulative_net_return_pct" not in actual["benchmarks"][KIND]
        reports[strategy] = actual
        evidence[strategy] = {"official_report": binding["report_ref"], "market_and_strategy_preserved": True,
                              "period_missing": counts}
    assert len(reports) == 2
    original.write(HERE / "ISOLATED_BENCHMARK.json", candidate)
    original.write(HERE / "ORIGINAL_04_REPORT_READBACK.json", reports)
    original.write(HERE / "RESULT.json", {"status": "ORIGINAL_04_BOTH_REPORTS_REPLAYED_WITH_12_ISOLATED_SEATS",
                   "isolated_before_after": [sum(BEFORE_COUNTS), sum(AFTER_COUNTS)], "formal_unknown": 68,
                   "formal_increment": 0, "readbacks": evidence, "at": now,
                   "inputs": [original.ref(path) for path in (worker_path, previous_path, native_path)],
                   "outputs": [original.ref(HERE / name) for name in
                               ("ISOLATED_BENCHMARK.json", "ORIGINAL_04_REPORT_READBACK.json")]})
    print("Original 04 read both reports, isolated missing 45 → 33, formal missing 68")


if __name__ == "__main__":
    with localcontext() as context:
        context.prec = 48
        verify()
