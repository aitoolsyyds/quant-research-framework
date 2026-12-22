"""Replay three cash acquisition seats bounded by official legal effective windows."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import triage


prior, pool = triage.prior, triage.pool
TRIAGE = HERE / "run-001/RESULT.json"
TRIAGE_SHA = "f7d5692df66a8c4b05a67f5d5c570a40fc268c38e256b01b53f8e8aaa1e0f22b"
PUBLIC = HERE.parent / "CONTROLLER_PUBLIC_CASH_AND_STOCK_ACTIONS_BATCH_2026-12-09.json"
PUBLIC_SHA = "915f8e75fd3aa35c47fac47756434e20bfdb89074d22e0a5c81a25c022da9fe0"
CASES = {"CSOD": ("202109", "SHARADAR:193982", Decimal("0.03084")),
         "XLRN": ("202110", "SHARADAR:195230", Decimal("0.03125")),
         "QADB": ("202110", "SHARADAR:196874", Decimal(0))}
HELD_IDS = {("202108", "SHARADAR:197776"), ("202108", "SHARADAR:192600")}


def valuation(symbol, candidate, evidence, frozen):
    month, security, expected = CASES[symbol]
    seat = candidate["original_slot"]
    assert (seat["month"], seat["security_id"], seat["ticker"]) == (month, security, symbol)
    assert seat["formal_missing"] and seat["isolated_missing"] and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
    assert seat["entry_proof"] == triage.ENDPOINT_OK and seat["exit_proof"] == triage.ENDPOINT_MISSING
    vendor = candidate["identity"]
    assert pool.D(seat["entry_volume"]) > 0 and security == "SHARADAR:" + vendor["permaticker"]
    assert vendor["secfilings"].endswith("CIK=" + evidence["company_cik"]) and vendor["currency"] == "USD"
    assert evidence["cusip"] in vendor["cusips"].split()
    classes = {item["class"] for item in candidate["form25_originals"]}
    assert evidence["security_class"] in classes and evidence["excluded"]
    if symbol == "QADB":
        assert evidence["security_class"] == "Class B Common Stock" and evidence["cusip"] == "74727D207"
        assert next(item for item in candidate["form25_originals"] if item["class"] == "Class B Common Stock")["accession"] == "0001354457-21-001295"
    if "sec_filing_acceptance_at_utc" in evidence:
        assert prior.instant(evidence["sec_filing_acceptance_at_utc"]) == prior.instant(candidate["independent_8k_index"]["acceptanceDateTime"])

    start, end = (prior.instant(seat[field]) for field in ("entry_at_utc", "exit_at_utc"))
    event = evidence["effective_window_utc"]
    lower, upper = (prior.instant(event[field]) for field in ("after_at_or_after", "before_exclusive"))
    assert start < lower < upper < end and event["exact_effective_at_utc"] is None
    if symbol == "XLRN":
        assert prior.instant(evidence["tender_expiry_at_utc"]) == lower
        assert evidence["tender_expiry_at_utc"] != evidence["sec_filing_acceptance_at_utc"]
        assert "still-outstanding common stock" in evidence["untendered_common_right"]
    else:
        assert prior.instant(evidence["halt_from_utc"]) < lower
        assert evidence["last_trading_date"] < lower.date().isoformat()

    quote, = [r for r in frozen if r["permaticker"] == int(vendor["permaticker"])]
    assert quote["date"] == start.date() and quote["ticker"] == symbol and pool.open_status(quote) == triage.ENDPOINT_OK
    opening = Decimal(seat["entry_open"])
    assert opening == Decimal(str(quote["open"])) == Decimal(candidate["positive_vendor_entry_quote"]["open"])
    assert Decimal(str(quote["volume"])) == Decimal(seat["entry_volume"]) == Decimal(candidate["positive_vendor_entry_quote"]["volume"])
    cash, = [r for r in seat["original_action_refs"] if r["action"] == "acquisitioncash"]
    face = Decimal(evidence["cash_usd_per_share"])
    assert Decimal(cash["value"]) == face and cash["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE"
    active_types = {row["action"] for row in seat["original_action_refs"]}
    assert active_types <= {"acquisitioncash", "acquisitionby", "delisted", "relation"}

    quantity = Decimal(seat["quantity"])
    budget = pool.CAPITAL / Decimal({"202109": 3084, "202110": 3125}[month])
    assert quantity == pool.entry_size(opening, budget)
    entry_notional = pool.cents(quantity * opening)
    entry_fee = pool.cents(entry_notional * pool.RATE)
    residual = budget - entry_notional - entry_fee
    assert entry_notional == Decimal("0.32") and entry_fee == 0
    receivable = pool.cents(quantity * face)
    fraction = (residual + receivable - budget) / budget
    assert fraction == expected
    return {"symbol": symbol, "security_id": security, "month": month, "frozen_positive_open": opening.to_eng_string(),
            "frozen_positive_volume": seat["entry_volume"], "modeled_quantity": str(quantity), "entry_notional_usd": str(entry_notional),
            "retrospectively_modeled_cash_receivable_usd": str(receivable), "modeled_net_slot_return_fraction": str(fraction),
            "modeled_holder": "ordinary market purchase, no tender, no dissent, no rollover, no affiliation with parties",
            "effective_window_utc": event, "holding_at_utc": [seat["entry_at_utc"], seat["exit_at_utc"]],
            "sec_and_market_terms": evidence, "original_corresponding_seat_and_local_sources": candidate,
            "authority_scope": "retrospective isolated economic wealth only", "historic_project_first_receipt": None,
            "cash_receipt_in_account": None}


def pfbi_diagnostic(candidate, public):
    require_days = ["2021-09-10", "2021-09-13", "2021-09-14", "2021-09-15", "2021-09-16"]
    rows, source = prior.vendor_rows("stocks", ["ticker", "date", "close", "closeunadj", "volume"],
                                     [("ticker", "==", "PEBO"), ("date", "in", require_days)])
    assert sorted(r["date"] for r in rows) == require_days and all(Decimal(r["volume"]) > 0 for r in rows)
    ratio = Decimal(public["ordinary_exchange_ratio"])
    assert ratio == Decimal("0.58") and public["local_official_fractional_cash_metric_or_cash_receipt"] is None
    shares = Decimal(candidate["original_slot"]["quantity"]) * ratio
    rounded = shares.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
    assert shares == Decimal("0.01050090") and rounded == Decimal("0.011")
    return {"security_id": "SHARADAR:197776", "status": "WITHHELD_OFFICIAL_FIVE_SESSION_FRACTIONAL_CASH_RATE_MISSING",
            "cash_in_lieu_terms": public, "before_rounding_successor_share_fraction": str(shares),
            "contractual_rounded_share_fraction": str(rounded), "expected_nasdaq_closing_sale_weighted_sessions": require_days,
            "sharadar_daily_close_and_total_volume_present_for_diagnosis": rows, "diagnostic_vendor_source": source,
            "closing_sale_event_volume_metric_observed": False, "official_cash_price_or_payment_observed": False,
            "minimum_input": "The settlement agent's actual contractual per-share cash rate or authenticated Nasdaq closing-sale prices and the weights prescribed in section 3.03 for all five dates."}


def run(out):
    triage_ref, public_ref = prior.pin(TRIAGE), prior.pin(PUBLIC)
    assert triage_ref["sha256"] == TRIAGE_SHA and public_ref["sha256"] == PUBLIC_SHA
    assessment, public = prior.read(TRIAGE), prior.read(PUBLIC)
    assert assessment["formal_missing"] == 195 and assessment["isolated_missing"] == 184
    assert public["status"] == "PRIMARY_PUBLIC_REFERENCE_FACTS_BATCH_FOR_RETROSPECTIVE_ECONOMIC_RIGHTS"
    assert public["formal_rows_added"] == 0 and not public["actual_account_payment_established"]
    assert not public["historical_project_first_receipt_established"]
    candidates = {item["original_slot"]["ticker"]: item for item in assessment["candidate_slots"]}
    assert set(candidates) == {*CASES, "PFBI", "SHSP"}
    windows = []
    for symbol in CASES:
        seat = candidates[symbol]["original_slot"]
        perm = int(seat["security_id"].split(":")[1])
        dates = [date.fromisoformat(seat[field][:10]) for field in ("entry_at_utc", "exit_at_utc")]
        windows.append([("permaticker", "==", perm), ("date", "in", dates)])
    quotes = pool.group_table(assessment["sources"]["original_05_quotes"], windows,
                              ["permaticker", "ticker", "date", "open", "volume", "zero_volume", "field_issue_mask"])
    applied = [valuation(symbol, candidates[symbol], public[symbol], quotes) for symbol in CASES]
    pfbi = pfbi_diagnostic(candidates["PFBI"], public["PFBI"])

    latest = pool.load_json(assessment["sources"]["moderator_184_receipt"])
    original = pool.load_json(assessment["sources"]["original_window"])
    pool.check_ref(assessment["sources"]["official_04"])
    before = pool.load_json(assessment["sources"]["isolated_packet"])
    formal = pool.load_json(assessment["sources"]["formal_packet"])
    after = deepcopy(before)
    now = datetime.now(timezone.utc)
    assert now >= prior.instant(public["observed_at"])
    after.update(benchmark_id="window44-isolated-csod-xlrn-qadb-cash-rights",
                 version="window44-three-common-cash-corporate-actions-v1",
                 source=before["source"] + "; CSOD, XLRN, and QADB official cash consideration and bounded effective windows")
    for item in applied:
        period = after["periods"][prior.SCOPE.index(item["month"])]
        assert period["member_gross_returns"][item["security_id"]] is None and prior.instant(period["available_at"]) <= now
        period["member_gross_returns"][item["security_id"]] = item["modeled_net_slot_return_fraction"]
        period["available_at"] = now.isoformat()

    window, = [r for r in pool.load_json(original["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(window["market_input"])["benchmark_04_input"]
    reports = {}
    for strategy, trip in window["strategies"].items():
        refs = trip["files"]
        ledger, fixed = [pool.load_json(refs[key]) for key in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == fixed
        assert prior.build_report(ledger, market | {prior.BENCH: before}) == pool.load_json(latest["original_04"][strategy]["isolated_04_report"])
        native = prior.build_report(ledger, market | {prior.BENCH: after})
        assert native["benchmarks"]["market"] == fixed["benchmarks"]["market"]
        assert all(native[key] == fixed[key] for key in fixed if key not in {"report_id", "benchmark_input_sha256", "benchmarks"})
        assert native["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        periods = {}
        for i, month in enumerate(prior.SCOPE):
            left, right = before["periods"][i], after["periods"][i]
            expected = {security for target_month, security, _ in CASES.values() if target_month == month}
            assert left["eligibility"] == right["eligibility"] == formal["periods"][i]["eligibility"]
            assert left["cost_fraction"] == right["cost_fraction"] == formal["periods"][i]["cost_fraction"] is None
            assert set(left["member_gross_returns"]) == set(right["member_gross_returns"])
            assert {key for key, value in left["member_gross_returns"].items() if value != right["member_gross_returns"][key]} == expected
            verdicts = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]}, ledger, fixed["valuations"][i:i + 2])
                        for packet in (formal, before, after)]
            assert all(verdict["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for verdict in verdicts)
            official_missing, prior_missing, new_missing = [set(verdict["missing_members"]) for verdict in verdicts]
            assert new_missing == prior_missing - expected and expected <= official_missing
            assert {security for target_month, security in HELD_IDS if target_month == month} <= new_missing
            periods[month] = {"formal_missing": len(official_missing), "isolated_before": len(prior_missing),
                              "isolated_after": len(new_missing), "only_removed": sorted(expected), "native_verdict": verdicts[-1]}
        total = {key: sum(p[key] for p in periods.values()) for key in ("formal_missing", "isolated_before", "isolated_after")}
        assert total == {"formal_missing": 195, "isolated_before": 184, "isolated_after": 181}
        reports[strategy] = {"periods": periods, "totals": total, "formal_report": refs["04_report.json"],
                             "isolated_04_report": prior.save(out / f"{strategy}_04_READBACK.json", native)}
    return {"status": "THREE_PUBLIC_CASH_RIGHTS_REPLAYED_BY_ORIGINAL_04_ISOLATED", "window": 44,
            "observed_at_utc": now.isoformat(), "triage_184_baseline": triage_ref, "verified_public_terms": public_ref,
            "newly_accepted_in_isolation": applied, "PFBI_rejected": pfbi,
            "SHSP_rejected": {"security_id": "SHARADAR:192600", "minimum_evidence": "Exact legal conversion time and Nasdaq open entitlement."},
            "original_04": reports, "formal_missing": 195, "formal_rows_added": 0,
            "isolated_missing_before": 184, "isolated_missing_after": 181, "full_same_pool_return": None,
            "isolated_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", after)}


if __name__ == "__main__":
    label, = sys.argv[1:]
    destination = HERE / label
    assert destination.parent == HERE and label.startswith("run-")
    destination.mkdir()
    print(json.dumps(prior.save(destination / "RESULT.json", run(destination)), ensure_ascii=False))
