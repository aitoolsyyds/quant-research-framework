"""Apply the controller-verified TRIL common-share rights and retain the SHSP refusal."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import json
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import verify as blocked


prior, pool = blocked.prior, blocked.pool
LOCAL_CASES = HERE / "run-local-before-source/RESULT.json"
LOCAL_CASES_SHA = "de5e83620c8c1c0b384c4eac2f042598b4517829f25db1889080a4e88c60f8d5"
CONTROLLER = HERE.parent / "CONTROLLER_PUBLIC_SEC_EXCHANGE_ACTIONS_2026-12-09.json"
CONTROLLER_SHA = "44fc3949047227234660f1b9e25e226136cb27e1a18c9580d7acf77dff9692f0"
TRIL, SHSP = "SHARADAR:124309", "SHARADAR:192600"


def economics(local, public):
    seat, vendor = local["seat"], local["identity"]
    assert seat["security_id"] == TRIL and seat["membership_ticker"] == seat["entry_quote_ticker"] == vendor["ticker"] == "TRIL1"
    assert vendor["permaticker"] == "124309" and vendor["secfilings"].endswith("CIK=" + public["company_cik"])
    assert public["cusip"] == "89620X506" and public["cusip"] in vendor["cusips"].split()
    assert "TRIL" in vendor["relatedtickers"].split() and local["form25"]["class"] == public["security_class"] == "Common Shares"
    assert public["sources"][0]["accession"] == local["issuer_8k_index"]["accession"]
    assert prior.instant(public["sec_acceptance_at_utc"]) == prior.instant(local["issuer_8k_index"]["acceptanceDateTime"])
    assert public["last_trading_date"] == seat["last_trade_exit_date"] == "2021-11-16"
    assert public["closure_day_remained_halted"] is True and public["suspension_effective_date"] == "2021-11-18"
    open_time, close_time = (prior.instant(seat[field]) for field in ("entry_at", "exit_at"))
    halt, effective, sec_acceptance = (prior.instant(public[field]) for field in ("halt_from_utc", "effective_at_utc", "sec_acceptance_at_utc"))
    assert open_time < halt < effective < sec_acceptance < close_time
    assert effective.isoformat() == "2021-11-17T08:01:00+00:00"
    assert all(public[key] is None for key in ("public_announcement_first_time_utc", "project_historical_first_seen_utc", "simulated_or_actual_cash_receipt"))
    assert public["exception_categories"] == ["shares already held by acquirer or its affiliates",
                                              "shareholders who validly exercised dissent rights"]

    case = blocked.CASES[0]
    rows, quote_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"], [
        ("ticker", "in", [case.symbol, "TRIL"]), ("date", "in", [str(open_time.date()), public["last_trading_date"],
                                                                 str(effective.date()), public["suspension_effective_date"], str(close_time.date())])])
    quotes = {row["date"]: row for row in rows}
    assert len(rows) == 2 and set(quotes) == {str(open_time.date()), public["last_trading_date"]}
    assert all(row["ticker"] == vendor["ticker"] and row["close"] == row["closeunadj"] and Decimal(row["volume"]) > 0 for row in rows)
    actions = pool.pq.read_table(blocked.cnbka.previous.ACTIONS, filters=[("permaticker", "==", 124309), ("date", ">=", str(open_time.date()))],
                                 use_threads=False, pre_buffer=False).to_pylist()
    assert not any(row["action"] in {"split", "adrratiosplit", "splitdividend", "stockdividend"} for row in actions)
    assert actions == local["window_vendor_actions"]
    assert {row["action"] for row in actions} == {"acquisitioncash", "acquisitionby", "delisted", "tickerchangefrom", "tickerchangeto"}
    assert all(row["date"] == public["last_trading_date"] and not row["known_additional_rights_exception"] for row in actions)
    assert {(row["action"], row["contraticker"]) for row in actions if row["action"].startswith("tickerchange")} == {
        ("tickerchangefrom", "TRIL"), ("tickerchangeto", "TRIL1")}
    cash, = [row for row in actions if row["action"] == "acquisitioncash"]
    face = Decimal(public["holder_consideration_usd_per_share"])
    assert (Decimal(cash["value"]), cash["contraticker"], cash["source_unit_mode"]) == (
        face, "PFE", "USD_PER_EVENT_NOMINAL_TARGET_SHARE")
    assert face == Decimal("18.50") == Decimal(local["vendor_cash_is_uncorroborated_usd_per_share"])

    opening = Decimal(seat["entry_open"])
    assert opening == Decimal(quotes[str(open_time.date())]["open"]) == Decimal("18.07")
    budget, quantity = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
    assert quantity == pool.entry_size(opening, budget) == Decimal("0.017708")
    entry_notional = pool.cents(opening * quantity)
    entry_fee = pool.cents(entry_notional * pool.RATE)
    residual = budget - entry_notional - entry_fee
    assert entry_notional == Decimal(seat["buy_notional"]) == Decimal("0.32")
    assert entry_fee == Decimal(seat["buy_fee"]) == 0 and residual == Decimal(seat["residual_cash_after_buy"]) == 0
    receivable = pool.cents(quantity * face)
    fraction = (residual + receivable - budget) / budget
    assert receivable == Decimal("0.33") and fraction == Decimal("0.03125")
    return {"security_id": TRIL, "month": "202110", "approved_cusip": public["cusip"], "authorized_local_model_seat": seat,
            "confirmed_price_source": quote_ref, "positive_model_entry_open_usd": str(opening),
            "economic_cash_right_per_share_usd": str(face), "retrospective_only": True,
            "holder_assumption": "ordinary third-party shares, no dissent election in the modeled account",
            "public_terms_and_exceptions": public, "public_first_observed_by_project_historically_at": None,
            "account_cash_received_at": None, "vendor_quote_observations": rows,
            "last_exchange_trade_date": public["last_trading_date"], "legal_effective_at_utc": effective.isoformat(),
            "modeled_quantity": str(quantity), "entry_fee_usd": str(entry_fee), "modeled_receivable_usd": str(receivable),
            "isolated_gross_and_net_return_fraction": str(fraction)}


def run(out):
    local_ref, controller_ref = prior.pin(LOCAL_CASES), prior.pin(CONTROLLER)
    assert local_ref["sha256"] == LOCAL_CASES_SHA and controller_ref["sha256"] == CONTROLLER_SHA
    local, controller = prior.read(LOCAL_CASES), prior.read(CONTROLLER)
    assert controller["status"] == "PRIMARY_PUBLIC_REFERENCE_FACTS_FOR_RETROSPECTIVE_ECONOMIC_RIGHTS"
    assert controller["formal_rows_added"] == 0 and "does not pin downloaded HTML" in controller["retrieval"]
    refused_tril, refused_shsp = local["rejected_cases"]
    assert (refused_tril["security_id"], refused_shsp["security_id"]) == (TRIL, SHSP)
    applied = economics(refused_tril, controller["TRIL"])
    shsp = controller["SHSP"]
    assert shsp["cusip"] in refused_shsp["identity"]["cusips"].split() and shsp["security_class"] == refused_shsp["form25"]["class"]
    assert shsp["company_cik"] == refused_shsp["issuer_8k_index"]["cik"] and shsp["sources"][0]["accession"] == refused_shsp["issuer_8k_index"]["accession"]
    assert Decimal(shsp["holder_consideration_usd_per_share"]) == Decimal(refused_shsp["vendor_cash_is_uncorroborated_usd_per_share"])
    assert shsp["effective_at_utc"] is None and shsp["intraday_suspension_exact_at_utc"] is None
    assert shsp["effective_date"] == refused_shsp["seat"]["entry_at"][:10] == "2021-09-01"

    previous = pool.load_json(local["predecessor"])
    original = pool.load_json(previous["original_window"])
    before = pool.load_json(local["retained_isolated_packet"])
    formal = pool.load_json(original["exact_same_pool_benchmark_input"])
    after = deepcopy(before)
    now = datetime.now(timezone.utc)
    assert now >= prior.instant(controller["observed_at"])
    assert prior.instant(before["periods"][2]["available_at"]) <= now
    after.update(benchmark_id="window44-isolated-trillium-common-share-retrospective-receivable",
                 version="window44-tril1-public-dual-source-v1", source=before["source"] + "; SEC and Nasdaq TRIL cash entitlement")
    assert before["periods"][2]["member_gross_returns"][TRIL] is None
    after["periods"][2]["member_gross_returns"][TRIL] = applied["isolated_gross_and_net_return_fraction"]
    after["periods"][2]["available_at"] = now.isoformat()
    assert after["periods"][0]["member_gross_returns"][SHSP] is None
    assert after["periods"][1]["member_gross_returns"]["SHARADAR:115860"] == "0.03084000000000000000000000000"
    assert after["periods"][2]["member_gross_returns"]["SHARADAR:187906"] == after["periods"][2]["member_gross_returns"]["SHARADAR:198346"] == "0"
    window, = [row for row in pool.load_json(original["original_matrix"]) if row["order"] == 44]
    market = pool.load_json(window["market_input"])["benchmark_04_input"]
    reports = {}
    for strategy, metadata in window["strategies"].items():
        refs = metadata["files"]
        ledger, posted_report = [pool.load_json(refs[name]) for name in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted_report
        report = prior.build_report(ledger, market | {prior.BENCH: after})
        assert report["benchmarks"]["market"] == posted_report["benchmarks"]["market"]
        assert all(report[key] == posted_report[key] for key in posted_report if key not in {"report_id", "benchmark_input_sha256", "benchmarks"})
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        periods = {}
        for i, month in enumerate(prior.SCOPE):
            points = posted_report["valuations"][i:i + 2]
            left, right = before["periods"][i], after["periods"][i]
            assert left["eligibility"] == right["eligibility"] == formal["periods"][i]["eligibility"]
            assert left["cost_fraction"] == right["cost_fraction"] == formal["periods"][i]["cost_fraction"] is None
            expected = {TRIL} if month == "202110" else set()
            assert set(left["member_gross_returns"]) == set(right["member_gross_returns"])
            assert {k for k, v in left["member_gross_returns"].items() if v != right["member_gross_returns"][k]} == expected
            verdicts = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]}, ledger, points)
                        for packet in (formal, before, after)]
            assert all(v["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for v in verdicts)
            original_missing, old_missing, new_missing = [set(v["missing_members"]) for v in verdicts]
            assert new_missing == old_missing - expected and expected <= original_missing
            if month == "202108":
                assert SHSP in new_missing
            periods[month] = {"formal_missing": len(original_missing), "isolated_before": len(old_missing),
                              "isolated_after": len(new_missing), "only_removed": sorted(expected), "original_04": verdicts[-1]}
        totals = {key: sum(row[key] for row in periods.values()) for key in ("formal_missing", "isolated_before", "isolated_after")}
        assert totals == {"formal_missing": 195, "isolated_before": 185, "isolated_after": 184}
        reports[strategy] = {"periods": periods, "totals": totals, "formal_report": refs["04_report.json"],
                             "isolated_04_report": prior.save(out / f"{strategy}_04_READBACK.json", report)}
    return {"status": "ONE_PUBLIC_COMMON_SHARE_RIGHT_REPLAYED_AND_SHSP_REFUSAL_RETAINED", "window": 44,
            "overlay_observed_at_utc": now.isoformat(), "local_only_refusal": local_ref, "controller_public_evidence": controller_ref,
            "local_first_original_04": local["original_04_code"], "newly_accepted_in_isolation": applied,
            "shsp_still_refused": {"security_id": SHSP, "verified_public_right_per_share_usd": shsp["holder_consideration_usd_per_share"],
                                   "reason": "SAME_SESSION_LEGAL_EFFECTIVE_TIME_AND_RIGHT_AT_OPEN_UNPROVEN",
                                   "minimum_evidence": "Delaware Certificate of Merger filing or specified time, tied to a Nasdaq opening print/status proving entitlement at the modeled entry.",
                                   "public_terms": shsp},
            "original_04": reports, "formal_missing": 195, "formal_rows_added": 0, "isolated_missing_before": 185,
            "isolated_missing_after": 184, "full_same_pool_return": None,
            "isolated_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", after)}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and label.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
