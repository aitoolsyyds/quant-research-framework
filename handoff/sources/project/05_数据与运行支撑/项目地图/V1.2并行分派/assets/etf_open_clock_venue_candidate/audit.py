"""Read true SPY sources and run the original ETF/opening acceptance boundaries."""
from argparse import ArgumentParser
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ASSETS = HERE.parent
LANES = ASSETS.parent
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = OS / "local"
SECURITY = "SHARADAR:118691"
CASE = "spy-etf-close-20210730"
TICK = ASSETS / "wave11/spy_timed_record.json"

sys.path.insert(0, str(OS))
from domains.data_support import close_batches, managed_open_market as opening
from domains.historical_performance import asset_research, etf_close_preview
from domains.user_config import etf_research, managed_close, managed_open_sources
from performance import instant


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha256(path.read_bytes()).hexdigest()}


def rejected(reason, call, *args):
    try:
        call(*args)
    except ValueError as exc:
        actual = getattr(exc, "code", str(exc))
        require(actual == reason, f"ORIGINAL_REFUSAL_CHANGED {actual}")
        return {"status": "rejected", "reason": actual}
    raise ValueError(f"EXPECTED_ORIGINAL_REFUSAL {reason}")


def cli(module, args, reason):
    argv = [sys.executable, "-B", "-m", module, *map(str, args)]
    proc = subprocess.run(argv, cwd=OS, capture_output=True, text=True, timeout=35)
    result = json.loads(proc.stdout)
    require(proc.returncode == 2 and result["reason"] == reason, f"ORIGINAL_CLI_REFUSAL_CHANGED {proc.stdout}")
    return {"argv": argv, "exit": proc.returncode, "output": result}


def historical_closes():
    result = asset_research.prepare(CASE)
    report, evidence = result["report"], result["evidence"]
    require(report["source_ledger_id"] == result["checkpoints"][-1]["ledger_id"] == evidence["source_ledger_id"]
            and evidence["historical_project_intake_at"] is None and evidence["current_formal_etf_run_id"] is None,
            "SPY_RESEARCH_ARCHIVE_PROVENANCE_CHANGED")
    require(result["checkpoints"][0]["event_upper_seq"] == 7 and report["event_upper_seq"] == 8
            and evidence["same_cutoff_liquidation_not_used"]["event_upper_seq"] == 9,
            "SPY_RESEARCH_ARCHIVE_CUTOFF_CHANGED")
    return {
        "case": CASE, "source_scope": report["scope"], "source_run_id": evidence["source_run_id"],
        "source_ledger_id": evidence["source_ledger_id"], "source_prefix_sha256": evidence["source_prefix_sha256"],
        "report_id": report["report_id"], "opening_nav": report["opening_nav"], "closing_nav": report["closing_nav"],
        "fees": report["fees"], "paired_03_slices": result["checkpoints"],
        "model_dividend_payment_cash": evidence["modeled_pay_cash_credit_usd"],
        "bounded_before_terminal_liquidation": evidence["same_cutoff_liquidation_not_used"],
        "source_market_dates": [row["business_date"] for row in result["checkpoints"]],
        "source_archive_actual_received_at": evidence["source_archive_received_at"],
        "historical_market_time_project_received_at": None,
        "first_actual_local_reconciled_at": evidence["local_reconciled_inputs_available_at"],
        "formal_run": None,
    }


def archived_tick():
    actual = read(TICK)
    opening_capture = LANES / "research/wave12/pcap_capture.json"
    preopen_capture = LANES / "research/wave13/zip_preopen.json"
    identity = actual["separate_etf_identity"]
    cross = actual["post_cutoff_opening_cross"]
    pre = actual["cuts"]["cut_092929500_et"]["best_among_tracked_only"]["sell"]
    require(identity["instrument_id"] == SECURITY and actual["historical_project_intake_at"] is None
            and actual["historical_strategy_target_and_route"] is None and actual["execution_eligible"] is False
            and cross["venue_mic"] == "XNAS" and identity["listing_mic"] == "ARCX",
            "ORIGINAL_SPY_SCOPE_CHANGED")
    require(read(opening_capture)["sha256"] == actual["opening_source_sha256"]
            and instant(read(opening_capture)["captured_at"]) == instant(actual["opening_archive_received_in_2026"])
            and actual["original_archive_payload"]["sha256"] == read(preopen_capture)["payload"]["sha256"]
            and instant(read(preopen_capture)["captured_at"]) == instant(actual["archive_received_in_2026"]),
            "ORIGINAL_SPY_RECEIPT_BINDING_CHANGED")

    observed_order = {"observed_at": pre["added"]["exchange_event_at"], "received_at": actual["archive_received_in_2026"],
                      "source_version": actual["original_archive_payload"]["sha256"]}
    observed_cross = {"observed_at": cross["exchange_event_utc"], "received_at": actual["opening_archive_received_in_2026"],
                      "source_version": actual["opening_source_sha256"]}
    cut = actual["cuts"]["cut_092929500_et"]["cutoff_at"]
    # Original 03 clock checks the historical execution source itself. Vendor receipt
    # remains a separate field and cannot stand in for the project archive receipt.
    historic_preopen = rejected("ETF_QUOTE_NOT_RECEIVED", etf_research.known, observed_order, cut,
                                observed_order["source_version"], "ETF_QUOTE_NOT_RECEIVED")
    historic_cross = rejected("ETF_QUOTE_NOT_RECEIVED", etf_research.known, observed_cross, cut,
                              observed_cross["source_version"], "ETF_QUOTE_NOT_RECEIVED")

    # Identity-only projection of the actual opening record. The actual Arca listing
    # stays ARCX and the real capture venue stays XNAS as recorded by the source.
    session = cross["exchange_event_utc"][:10]
    id_row = {"security_id": SECURITY, "vendor_instrument_id": str(cross["stock_locate"]),
              "listing_mic": identity["listing_mic"], "venue_mic": cross["venue_mic"], "session_date": session}
    venue_refusal = rejected("05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID", opening.opening_quotes,
                             {"rows": [id_row], "declared_rows": 1, "session_date": session}, {},
                             {"instruments": {SECURITY: {"instrument_id": str(cross["stock_locate"]),
                                                          "listing_mic": identity["listing_mic"]}}},
                             {SECURITY}, f"{session}T13:30:00Z")
    stop = pre["first_subsequent_change"]
    require(stop["message_type"] == "D" and stop["event_ns"] < cross["exchange_event_unix_ns"],
            "ORIGINAL_ORDER_LIFETIME_CHANGED")
    return {
        "evidence": ref(TICK), "original_preopen_receipt": ref(preopen_capture), "original_cross_receipt": ref(opening_capture),
        "fund_identity": identity, "vendor_bbo_is_full_consolidated": actual["is_full_book_or_nbbo"],
        "real_preopen": {"observed_order": observed_order, "visible_ask_usd": pre["price_usd"],
                         "visible_order_shares": pre["remaining_shares"], "decision_cut": cut,
                         "vendor_received": pre["added"]["vendor_receive_at"], "exchange_cancelled_at": stop["exchange_event_at"],
                         "vendor_cancel_received_at": stop["vendor_receive_at"], "native_03_clock": historic_preopen},
        "real_opening_cross": {"observed_cross": observed_cross, "matched_venue": cross["venue_mic"],
                               "vendor_received": cross["vendor_receive_utc"], "price_usd": cross["price_usd"],
                               "venue_cross_matched_total": cross["matched_shares"], "proved_model_executable_quantity": None,
                               "native_03_clock": historic_cross, "native_current_05_listing_or_venue": venue_refusal},
        "historical_project_received_by_execution": None,
    }


def likely_current_sources():
    directory = LANES / "research/wave6/captured"
    manifest_path = directory / "manifest.json"
    manifest = read(manifest_path)
    evidence = manifest["requests"]["nyse_opening_2026-12-04"]
    capture = directory / evidence["file"]
    bound = ref(capture)
    require(bound["sha256"] == evidence["sha256"], "NYSE_ORIGINAL_SAMPLE_CHANGED")
    records = read(capture)
    spy = [row for row in records if row["symbol"] == "SPY"]
    require(not spy, "CURRENT_NYSE_SAMPLE_NOW_HAS_SPY_REEVALUATE")
    native = rejected("05_OPEN_BATCH_MISSING_DUPLICATE_OR_WRONG_SECURITY", opening.opening_quotes,
                      {"rows": spy, "declared_rows": len(spy)}, {},
                      {"instruments": {SECURITY: {}}}, {SECURITY}, "2026-12-04T14:30:00Z")
    receipt_scope = close_batches.authority()
    cases = set(receipt_scope["allowed_instruments"].values())
    require(SECURITY not in cases, "CLOSE05_SPY_ENTITLEMENT_CHANGED")
    return {
        "archived_exchange_public_opening": {"manifest": ref(manifest_path), "receipt": bound,
             "project_capture_window": [manifest["captured_from_utc"], manifest["captured_through_utc"]],
             "record_count": len(records), "symbols_venues": sorted({f"{row['symbol']}/{row['mic']}" for row in records}),
             "SPY_records": len(spy), "native_SPY_coverage": native},
        "canonical_05_daily_close": {"scope": receipt_scope["valuation_basis"], "allowed_security_ids": sorted(cases),
                                      "registered_catalog_batch_ids": sorted(receipt_scope["batches"]), "SPY_present": False},
        "canonical_managed_open_schema": {"eligible_asset_class": "common_stock",
                                          "source_price_unit": opening.PRICE_UNIT,
                                          "source_quantity_unit": opening.QUANTITY_UNIT,
                                          "fund_listing_mic": "ARCX",
                                          "separate_target_and_market_receipts_required": True},
    }


def latest_score_and_mark():
    path = ASSETS / "wave7/moderator_joint/read_only_etf_receipt.json"
    score = read(path)
    fund_path = ASSETS / "wave5/latest_02/receipt.json"
    fund = read(fund_path)["evidence"]
    mark = fund["next_session_open_reference"]
    delivery = fund["known_vendor_receipts"]["funds"]
    require(score["security_id"] == SECURITY and score["order_target"] is None and
            score["analysis_target"] is None and score["execution_eligible"] is False, "NATIVE_02_SPY_SCOPE_CHANGED")
    cut = mark["session_open_at"]
    price = mark["vendor_open_usd"]
    actual = {"observed_at": cut, "received_at": delivery["completed_at"], "source_version": delivery["sha256"]}
    native = rejected("ETF_VALUATION_NOT_RECEIVED", etf_research.marks_at,
                      {SECURITY: price}, cut, {SECURITY}, {(SECURITY, etf_research.utc(cut)): actual}, delivery["sha256"])
    return {
        "native_02_receipt": ref(path), "origin_funds_receipt": ref(fund_path), "original_02_score": score["research_score"],
        "period": score["period_id"], "actual_02_received_at_utc": score["received_at"], "formal_target": None,
        "research_daily_open_reference": {"original_price": price, **actual, "native_03_mark_cutoff": native},
    }


def audit(out):
    protected = [etf_research.CATALOG, close_batches.AUTHORITY, managed_close.REGISTRY, LOCAL / "policies.sqlite3",
                 LOCAL / "data_support/quote_batches.sqlite3", TICK]
    before = [ref(path) for path in protected]
    require(sha256(etf_research.CATALOG.read_bytes()).hexdigest() == etf_research.CATALOG_SHA256
            and not read(etf_research.CATALOG)["packets"] and not managed_close.registry()["runs"],
            "ORIGINAL_AUTHORITY_CHANGED_REEVALUATE_SCOPE")
    old = historical_closes()
    tick = archived_tick()
    current = likely_current_sources()
    score = latest_score_and_mark()
    actual_run = old["source_run_id"]
    native_current = cli("domains.data_support.managed_open_market", ["probe", "--run", actual_run],
                         "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")

    private = out / "state"
    private.mkdir()
    db = private / "policies.sqlite3"
    shutil.copyfile(LOCAL / db.name, db)
    private_original = ref(db)
    source = ASSETS / "wave7/moderator_joint/read_only_etf_receipt.json"
    cli_03 = cli("domains.user_config.replay", ["--policy-db", db, "start", "--policy-scope", "etf",
                 "--packet", source, "--packet-sha256", ref(source)["sha256"]], "ETF_HISTORICAL_PACKET_NOT_APPROVED")
    cli_04 = cli("domains.historical_performance.admitted",
                 ["--state-dir", private, "publish", "--source-run-id", actual_run,
                  "--event-upper-seq", "8", "--experiment-id", "etf_spy_historical_input", "--policy-scope", "etf"],
                 "ADMITTED_RUN_UNKNOWN")
    require(private_original == ref(db) and before == [ref(path) for path in protected], "POLICY_OR_ORIGINAL_SOURCE_CHANGED")
    result = {
        "status": "TRUE_SPY_RESEARCH_ACCOUNTING_READ_FORMAL_SIMULATION_UNAVAILABLE", "at_utc": datetime.now(timezone.utc).isoformat(),
        "historical_simulation_approval_count": 0, "current_run_approval_count": 0,
        "existing_original_03_04_etf_research_close": old, "archived_actual_preopen_and_cross": tick,
        "actual_current_source_inventory": current, "actual_latest_spy_score_and_mark": score,
        "native_05_managed_probe": native_current, "native_03_historical_start_refusal": cli_03,
        "native_04_historical_publish_refusal": cli_04,
        "first_native_compatible_future_replay": {
            "only_scope": "single ETF paper simulation through existing historical replay after original real receipt capture",
            "fresh_source": "approved SPY venue and ETF share units, time-sequenced bid/ask with separate executable share sizes, durable "
                            "project receipt before target decision, then valid through actual modeled fill with cancellation evidence",
            "approval": "same-run ETF membership/rating/target receipts, authorized ETF account and risk policy, known simulated capital, "
                        "route, fee and shares; controller binds exact source hashes and verified user approval in original ETF catalog",
            "valuation": "source-versioned opening and ending marks independently received by their original modeled cutoffs",
            "one_window": "normal session with no dividend event required within the selected window",
            "original_order": ["domains.user_config.replay start --policy-scope etf",
                               "domains.user_config.replay read", "domains.historical_performance.admitted publish --policy-scope etf",
                               "domains.historical_performance.admitted read"],
        },
        "untouched_protected_origins": before, "formal_writes": 0, "new_ETF_trade_rows": 0, "external_calls": 0,
        "actual_broker_contact": False,
    }
    (out / "RESULT.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    print(json.dumps(ref(out / "RESULT.json"), ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    require(out.is_relative_to(HERE) and out != HERE, "ISOLATED_OUTPUT_REQUIRED")
    out.mkdir(exist_ok=False)
    audit(out)


if __name__ == "__main__":
    main()
