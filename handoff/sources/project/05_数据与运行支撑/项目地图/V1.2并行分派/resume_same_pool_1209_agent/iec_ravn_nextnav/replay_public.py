"""Replay two cash rights and one one-for-one common-share continuation in original 04."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import probe


prior, pool = probe.prior, probe.pool
LOCAL = HERE / "run-native-before-public/RESULT.json"
LOCAL_SHA = "d0b5d2d57758b38aba083a6aea757d445609763d476b8f30cf5167bde4e8244f"
PUBLIC = HERE.parent / "CONTROLLER_IEC_RAVN_NN_ORIGINAL_PUBLIC_2026-12-09.json"
PUBLIC_SHA = "dd7782d7211e9ec3853f4f3624042866f9149860bfb62bd7ffc386c96ecdb481"


def build_case(case, public, stock_rows, stock_ref):
    ticker, seat = case["ticker"], case["frozen_seat"]
    identity, actions = case["identity"], case["native_vendor_actions"]
    assert seat["security_id"] == case["security_id"] == "SHARADAR:" + identity["permaticker"]
    assert seat["entry_quote_ticker"] == identity["ticker"] == ticker
    start, end = (prior.instant(seat[key]) for key in ("entry_at", "exit_at"))
    opening = Decimal(seat["entry_open"])
    start_row = stock_rows[ticker, start.date().isoformat()]
    assert opening == Decimal(start_row["open"]) and start_row["close"] == start_row["closeunadj"]
    assert Decimal(start_row["volume"]) == Decimal(seat["entry_daily_volume"]) > 0
    budget, quantity = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
    assert quantity == pool.entry_size(opening, budget)
    paid = pool.cents(opening * quantity)
    entry_fee = pool.cents(paid * pool.RATE)
    residual = budget - paid - entry_fee
    assert paid == Decimal(seat["buy_notional"]) == Decimal("0.32") and entry_fee == Decimal(seat["buy_fee"]) == 0
    assert residual == Decimal(seat["residual_cash_after_buy"])
    if ticker == "NN":
        outcome = stock_continuation(case, public, stock_rows, start, end, quantity)
    else:
        outcome = cash_outcome(case, public, start, end, quantity)
    net_terminal = Decimal(outcome["net_terminal_usd"])
    return {"security_id": seat["security_id"], "month": seat["score_month"], "ticker": ticker,
            "original_hold_interval": [start.isoformat(), end.isoformat()], "identity": identity,
            "local_prerequisite_case": case, "original_entry_price_usd": str(opening), "original_entry_quantity": str(quantity),
            "opening_quote": start_row, "source_vendor_quotes": stock_ref, "native_vendor_actions": actions,
            "paid_usd": str(paid), "entry_fee_usd": str(entry_fee), "economic_terminal_model": outcome,
            "return_fraction": str((residual + net_terminal - budget) / budget),
            "public_corporate_action": public, "historic_project_first_receipt": None, "actual_account_receipt_or_fill": None}


def cash_outcome(case, public, start, end, quantity):
    identity, actions, seat = case["identity"], case["native_vendor_actions"], case["frozen_seat"]
    assert public["permanent_security_id"] == case["security_id"] and public["cusip"] in identity["cusips"].split()
    filing = case["source_issuer_8k_metadata"]
    assert identity["secfilings"].endswith("CIK=" + filing["cik"])
    assert filing["primaryDocument"] in public["sources"][0]
    assert f"/data/{int(filing['cik'])}/{filing['accession'].replace('-', '')}/" in public["sources"][0]
    assert case["form25"]["security_class"] == "Common Stock" and public["security_class"] == "common_stock"
    assert filing["reportDate"] == public["legal_exchange_day"]
    lower, upper = map(prior.instant, public["conservative_effective_interval_utc"])
    assert start < lower < upper < end and lower.date().isoformat() == public["legal_exchange_day"]
    if case["ticker"] == "IEC":
        tender = prior.instant(public["tender_deadline_utc"])
        assert start < tender < lower and public["role"] == "model_cash_entitlement_on_non_tendered_eligible_ordinary_share"
    else:
        assert public["role"] == "model_cash_entitlement_on_eligible_ordinary_share"
    assert seat["last_trade_exit_date"] < public["legal_exchange_day"]
    assert seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
    cash, = [r for r in actions if r["action"] == "acquisitioncash"]
    assert {r["action"] for r in actions} == {"acquisitioncash", "acquisitionby", "delisted"}
    assert cash["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE" and cash["date"] == seat["last_trade_exit_date"]
    face_value = Decimal(public["cash_per_share_usd"])
    assert Decimal(cash["value"]) == face_value
    return {"method": "retrospective eligible common cash right", "cash_per_share_usd": str(face_value),
            "modeled_holder": "ordinary outstanding shares within the described eligible scope, with no dissent or special holder status",
            "net_terminal_usd": str(pool.cents(face_value * quantity)), "terminal_fee_usd": "0.00"}


def stock_continuation(case, public, stock_rows, start, end, quantity):
    identity, actions, seat = case["identity"], case["native_vendor_actions"], case["frozen_seat"]
    assert public["permanent_security_id"] == case["security_id"] == "SHARADAR:632412"
    assert public["from_symbol"] == "TMTS" and public["to_symbol"] == "NN"
    assert public["from_class"] == "class_a_common_stock" and public["to_class"] == "common_stock"
    assert set(identity["cusips"].split()) == {public["from_cusip"], public["to_cusip"]} == {"84677L109", "65345N106"}
    assert public["from_cusip"] != case["unrelated_reused_ticker_identity"]["cusips"]
    filing = case["source_issuer_8k_metadata"]
    assert identity["secfilings"].endswith("CIK=" + filing["cik"])
    assert any(filing["primaryDocument"] in source and filing["accession"].replace("-", "") in source for source in public["sources"])
    assert Decimal(public["cash_leg_usd"]) == 0
    assert public["role"] == "modeled_nonredeeming_spartacus_class_a_ordinary_share_only"
    ratio = Decimal(public["share_ratio"])
    assert ratio == 1
    effective = prior.instant(public["market_announced_effective_at_utc"])
    first_session = public["market_symbol_change_session"]
    assert start < effective < end and first_session > effective.date().isoformat()
    assert first_session <= end.date().isoformat()
    assert {r["action"] for r in actions} == {"tickerchangefrom", "tickerchangeto", "namechangefrom", "namechangeto",
                                              "sicchangefrom", "sicchangeto", "spacmerger", "relation"}
    assert {(r["action"], r["contraticker"], r["date"]) for r in actions if r["action"].startswith("tickerchange")} == {
        ("tickerchangefrom", "TMTS", first_session), ("tickerchangeto", "NN", first_session)}
    assert seat["exit_proof"] == "POSITIVE_FROZEN_DAILY_OPEN" and seat["exit_quote_ticker"] == "NN"
    end_row = stock_rows["NN", end.date().isoformat()]
    price = Decimal(seat["exit_open"])
    assert price == Decimal(end_row["open"]) and end_row["close"] == end_row["closeunadj"]
    assert Decimal(end_row["volume"]) == Decimal(seat["exit_daily_volume"]) > 0
    proceeds = pool.cents(quantity * ratio * price)
    fee = pool.cents(proceeds * pool.RATE)
    assert fee == 0
    return {"method": "original virtual common position held through nonredemption one-for-one share conversion",
            "converted_successor_quantity": str(quantity * ratio), "settlement_model_exit_open": end_row,
            "net_terminal_usd": str(proceeds - fee), "terminal_fee_usd": str(fee),
            "archived_ticker_price_check_scope": "Diagnostic correspondence only; original frozen Sharadar supplies the modeled entry and exit."}


def run(out):
    ref, public_ref = prior.pin(LOCAL), prior.pin(PUBLIC)
    assert ref["sha256"] == LOCAL_SHA and public_ref["sha256"] == PUBLIC_SHA
    local, public = prior.read(LOCAL), prior.read(PUBLIC)
    assert public["source_record_type"] == "original_public_corporate_actions_for_retrospective_replay"
    assert public["formal_rows_added"] == 0 and not public["actual_account_payment_established"]
    assert not public["historical_project_first_receipt_established"]
    previous = pool.load_json(local["predecessor_181"])
    base = pool.load_json(local["kept_isolated_benchmark"])
    actual_original = pool.load_json(local["original_window"])
    formal = pool.load_json(actual_original["exact_same_pool_benchmark_input"])
    local_cases = local["candidate_slots"]
    symbols = [case["ticker"] for case in local_cases]
    dates = {case["frozen_seat"][key][:10] for case in local_cases for key in ("entry_at", "exit_at")}
    stocks, stock_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "close", "closeunadj", "volume"],
                                          [("ticker", "in", symbols), ("date", "in", sorted(dates))])
    by_key = {(row["ticker"], row["date"]): row for row in stocks}
    assert len(by_key) == len(stocks)
    valuations = [build_case(case, public[case["ticker"]], by_key, stock_ref) for case in local_cases]
    # The original $1,000 / 3,084 allocation is stored at finite Decimal precision.
    expected_values = {"IEC": Decimal(0), "RAVN": Decimal(0), "NN": Decimal("0.06168000000000000000000000001")}
    assert {r["ticker"]: Decimal(r["return_fraction"]) for r in valuations} == expected_values

    now = datetime.now(timezone.utc)
    assert now >= prior.instant(public["observed_at"])
    after = deepcopy(base)
    after.update(benchmark_id="window44-isolated-iec-ravn-nextnav-legal-actions",
                 version="window44-iec-ravn-nextnav-v1", source=base["source"] + "; two cash rights and one 1:1 common-share continuation")
    for r in valuations:
        period = after["periods"][prior.SCOPE.index(r["month"])]
        assert period["member_gross_returns"][r["security_id"]] is None and prior.instant(period["available_at"]) <= now
        period["member_gross_returns"][r["security_id"]] = r["return_fraction"]
        period["available_at"] = now.isoformat()

    matrix, = [r for r in pool.load_json(actual_original["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    reports = {}
    for factor, inputs in matrix["strategies"].items():
        refs = inputs["files"]
        ledger, posted = [pool.load_json(refs[k]) for k in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted
        assert prior.build_report(ledger, market | {prior.BENCH: base}) == pool.load_json(previous["original_04"][factor]["isolated_04_report"])
        report = prior.build_report(ledger, market | {prior.BENCH: after})
        assert report["benchmarks"]["market"] == posted["benchmarks"]["market"]
        assert all(report[k] == posted[k] for k in posted if k not in {"report_id", "benchmark_input_sha256", "benchmarks"})
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        rows = {}
        for i, month in enumerate(prior.SCOPE):
            expected = {r["security_id"] for r in valuations if r["month"] == month}
            left, right = base["periods"][i], after["periods"][i]
            assert left["eligibility"] == right["eligibility"] == formal["periods"][i]["eligibility"]
            assert left["cost_fraction"] == right["cost_fraction"] == formal["periods"][i]["cost_fraction"] is None
            assert set(left["member_gross_returns"]) == set(right["member_gross_returns"])
            assert {k for k, v in left["member_gross_returns"].items() if v != right["member_gross_returns"][k]} == expected
            checks = [prior.benchmark_result(prior.BENCH, q | {"periods": [q["periods"][i]]}, ledger, posted["valuations"][i:i + 2])
                      for q in (formal, base, after)]
            assert all(r["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for r in checks)
            f, a, b = [set(r["missing_members"]) for r in checks]
            assert b == a - expected and expected <= f
            rows[month] = {"formal_missing": len(f), "isolated_before": len(a), "isolated_after": len(b),
                           "only_removed": sorted(expected), "original_04": checks[-1]}
        totals = {key: sum(r[key] for r in rows.values()) for key in ("formal_missing", "isolated_before", "isolated_after")}
        assert totals == {"formal_missing": 195, "isolated_before": 181, "isolated_after": 178}
        reports[factor] = {"periods": rows, "totals": totals, "formal_report": refs["04_report.json"],
                           "isolated_04_report": prior.save(out / f"{factor}_04_READBACK.json", report)}
    return {"status": "THREE_COMMON_SHARE_CORPORATE_ACTIONS_REPLAYED_BY_ORIGINAL_04_ISOLATED", "window": 44,
            "observed_at_utc": now.isoformat(), "qualified_local_inputs": ref, "official_public_source_evidence": public_ref,
            "basis_predecessor_181": local["predecessor_181"], "new_isolated_seat_return": valuations,
            "original_04": reports, "formal_missing": 195, "formal_rows_added": 0, "isolated_missing_before": 181,
            "isolated_missing_after": 178, "full_same_pool_return": None,
            "isolated_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", after)}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and label.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
