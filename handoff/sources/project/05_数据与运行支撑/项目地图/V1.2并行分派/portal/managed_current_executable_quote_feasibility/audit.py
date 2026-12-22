"""Read current market data entitlements and run the original read-only checks."""

import csv
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo

import pyarrow.parquet as parquet

HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches, managed_open_market
from domains.opportunities import current_intake, managed_open_evidence
from domains.user_config import managed_close, managed_open_sources, replay
from performance import instant, timestamp


PROJECT = replay.PROJECT
QUOTE_STATE = ENGINE / "local/data_support"
QUOTE_DATABASE = QUOTE_STATE / "quote_batches.sqlite3"
HISTORICAL_ITCH = PARALLEL / "assets/wave11/spy_timed_record.json"
HISTORICAL_03_PROBE = PARALLEL / "assets/wave12/moderator_recheck_1418/same_cut_evidence.json"
HISTORICAL_WARRANT_REFUSALS = PARALLEL / "execution/wave29/RESULT.json"
OTHER_DATA_RESEARCH = PARALLEL / "selection/wave38/RESULT.json"
KIBOT_STOCK_DATA = PROJECT / "因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/免费数据覆盖与缺口.md"
PUBLIC = {
    "sharadar_daily_spec": "https://data.nasdaq.com/databases/SEP/documentation?anchor=sample-data",
    "nasdaq_bbo_message": "https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQ_QBBO_Specification.pdf#page=10",
    "nasdaq_opening_cross_scope": "https://www.nasdaqtrader.com/Trader.aspx?id=OpenClose",
    "nasdaq_itch_opening_cross": "https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification_5.0.pdf#page=16",
    "nasdaq_itch_noii": "https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification_5.0.pdf#page=17",
    "databento_mbp1_bbo": "https://databento.com/docs/schemas/mbp-1",
    "databento_itch": "https://databento.com/docs/datasets/xnas-itch",
    "kibot_history_scope": "https://www.kibot.com/free-historical-intraday-data.html",
}


def path_hash(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": path_hash(path)}


def obj(path):
    return json.loads(path.read_bytes())


def check_ref(reference):
    path = PROJECT / reference["path"]
    assert path_hash(path) == reference["sha256"], str(path)
    return path


def negative(call, expected):
    try:
        call()
    except ValueError as error:
        assert str(error) == expected, str(error)
        return expected
    raise AssertionError("expected refusal " + expected)


def json_process(args, expected_exit, *, directory=ENGINE):
    proc = subprocess.run([sys.executable, "-B", *map(str, args)], cwd=directory, capture_output=True, text=True)
    assert proc.returncode == expected_exit, proc.stderr
    return json.loads(proc.stdout)


def msft_wmt_current():
    policy = current_intake.POLICY
    cutoff_cards = []
    for symbol in ("WMT", "MSFT"):
        snapshot = current_intake.SNAPSHOTS / f"{symbol}_native_05_snapshot.json"
        actual_sha = obj(snapshot)["snapshot_sha256"]
        for mode in ("value", "short_term"):
            argv = [PARALLEL / "research/real_handoff.py", "judge", snapshot,
                    "--expected-sha256", actual_sha, "--path", mode, "--policy-id", policy, "--close-state", QUOTE_STATE]
            actual = json_process(argv, 0)["card"]
            proof_file = current_intake.PROOF / f"{symbol}_{mode}_current.json"
            assert actual == obj(proof_file)["card"]
            assert actual["execution_eligible"] is False and actual["decision"] == "insufficient_evidence"
            refusal = negative(lambda: managed_open_evidence.checked_native(
                {"native_record": ref(proof_file), "native_card_id": actual["card_id"]},
                {"scope": managed_open_sources.CURRENT, "native_mode": managed_open_evidence.LIVE,
                 "purpose": "managed_open_target_simulation_only", "native_policy": {}}, {}, actual["decision_at"]),
                "01_OPEN_NATIVE_CURRENT_RECORD_NOT_QUALIFIED")
            cutoff_cards.append({"symbol": symbol, "security_id": actual["permanent_security_id"], "style": mode,
                                 "judgment_at_utc": actual["decision_at"],
                                 "judgment_at_ny": instant(actual["decision_at"]).astimezone(ZoneInfo("America/New_York")).isoformat(),
                                 "issuer_stamped_publication": actual["issuer_observation"]["first_publication_at"],
                                 "issuer_actual_local_receipt": actual["issuer_observation"]["local_observation_at"],
                                 "listing_actual_local_receipt": actual["listing_observed_at"],
                                 "existing_basis_or_quote": actual["close_reference"]["use"],
                                 "firm_ask": actual["firm_ask"], "ask_size": actual["ask_size_shares"],
                                 "actual_quote_receipt": actual["quote_project_received_at"],
                                 "decision": actual["decision"], "approval": actual["policy_approval"],
                                 "formal_01_receipt": actual["formal_decision_received_at"],
                                 "signed_current_admission_refusal": refusal, "reasons": actual["reason_codes"],
                                 "original_proof": ref(proof_file)})
    cli = json_process(["-m", "domains.opportunities.managed_open_evidence", "audit"], 0)
    assert cli["current_qualification_status"] == "01_OPEN_NO_QUALIFIED_NATIVE_01_DECISION"
    assert cli["execution_eligible_display_rows"] == 0
    return {"native_audit_status": cli["current_qualification_status"],
            "native_disclosed_eligible_current_cards": cli["execution_eligible_display_rows"], "real_cards": cutoff_cards}


def daily_close():
    authority = close_batches.authority()
    batch_id, batch = next(iter(authority["batches"].items()))
    receipt_path = check_ref(batch["receipt"])
    rows_path = check_ref(batch["payload"])
    native_request = obj(receipt_path)
    received = native_request["response_received_at"]
    before_source = timestamp((instant(received) - timedelta(microseconds=1)).isoformat())
    source_fail = negative(lambda: close_batches.source_payload(batch_id, before_source, False),
                           "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    source_ok = close_batches.source_payload(batch_id, received, False)
    latest = datetime.now(timezone.utc).isoformat()
    saved = close_batches.read(QUOTE_STATE, latest, False, batch=batch_id)
    registration = saved["registered_at"]
    just_before = timestamp((instant(registration) - timedelta(microseconds=1)).isoformat())
    registration_fail = negative(lambda: close_batches.read(QUOTE_STATE, just_before, False, batch=batch_id),
                                 "CLOSE_BATCH_NOT_VISIBLE")
    at_registration = close_batches.read(QUOTE_STATE, registration, False, batch=batch_id)
    assert saved == at_registration and saved["proof"] == source_ok
    markets = []
    for day in batch["dates"]:
        day_view = close_batches.read(QUOTE_STATE, registration, False, day=day)
        observed = close_batches.valuation_marks(QUOTE_STATE, day=day, as_of=registration)
        assert day_view["marks_only"] is True and len(observed["marks"]) == 2
        markets.append({"settled_day": day, "securities": sorted(observed["marks"]), "marks_only": day_view["marks_only"]})
    with rows_path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        fields, actual_rows = reader.fieldnames, sum(1 for _ in reader)
    assert fields == close_batches.FIELDS and actual_rows == native_request["rows_received"] == 4
    only_close = negative(lambda: managed_open_market.feed_authority(authority, {"scope": managed_open_sources.CURRENT}),
                          "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    assert path_hash(close_batches.LICENSE) == close_batches.LICENSE_SHA
    historical_parquet = close_batches.PROVIDER / "clean/stocks.parquet"
    full_history_exist = parquet.ParquetFile(historical_parquet).schema.names
    assert {"open", "volume", "closeunadj"} <= set(full_history_exist) and "ask" not in full_history_exist
    return {"active_close_authority": ref(close_batches.AUTHORITY), "license": ref(close_batches.LICENSE),
            "scope": batch["scope"], "source_id": authority["source_id"], "basis": authority["valuation_basis"],
            "source_first_publication_unknown": native_request["provider_first_published_at"] is None,
            "actual_source_receipt_at": received, "actual_05_db_registration_at": registration,
            "source_before_receipt_refusal": source_fail, "store_before_registration_refusal": registration_fail,
            "current_retained_05_columns": fields, "current_rows": actual_rows, "original_marks_verified": markets,
            "opening_feed_explicit_refusal_from_actual_close_authority": only_close,
            "historical_sep_file": str(historical_parquet.relative_to(PROJECT)), "historical_sep_columns": full_history_exist}


def historical_examples():
    case = obj(HISTORICAL_ITCH)
    sample = obj(HISTORICAL_03_PROBE)
    assert (case["scope"] == "local_demonstration_observed_tracked_orders_only" and
            not case["execution_eligible"] and not case["is_full_book_or_nbbo"])
    actual_archived_refusal = negative(lambda: replay.approved_packet(
        HISTORICAL_03_PROBE, path_hash(HISTORICAL_03_PROBE), "value"), "HISTORICAL_PACKET_NOT_APPROVED")
    quote = case["cuts"]["cut_092929500_et"]["best_among_tracked_only"]["sell"]
    change = quote["first_subsequent_change"]
    cross = case["post_cutoff_opening_cross"]
    assert change["message_type"] == "D" and cross["cross_type"] == "O" and cross["matched_shares"] == 172
    assert change["event_ns"] < cross["exchange_event_unix_ns"]
    assert case["historical_project_intake_at"] is None and sample["market"]["applicable_own_quantity"] is None
    negative_history = obj(HISTORICAL_WARRANT_REFUSALS)
    assert negative_history["native_exit_counts"]["2"] == 14
    return {"local_historical_itch_artifact": ref(HISTORICAL_ITCH), "security": case["symbol"], "venue": case["venue"],
            "trade_scope": case["scope"], "quote_is_full_book_or_nbbo": case["is_full_book_or_nbbo"],
            "exchange_quote_at": quote["added"]["exchange_event_at"], "vendor_received_at": quote["added"]["vendor_receive_at"],
            "project_historically_received_at": case["historical_project_intake_at"],
            "project_archive_captured_in_2026_at": case["archive_received_in_2026"],
            "observed_sample_ask_usd": quote["price_usd"], "observed_sample_displayed_shares": quote["remaining_shares"],
            "quote_cancellation_at": change["exchange_event_at"], "actual_auction_price_usd": cross["price_usd"],
            "actual_auction_exchange_time": cross["exchange_event_utc"], "actual_auction_vendor_time": cross["vendor_receive_utc"],
            "actual_auction_total_match": cross["matched_shares"], "actual_own_paper_capacity": sample["market"]["applicable_own_quantity"],
            "authorized_route": sample["market"]["authorized_route"],
            "historical_approved_reader_refusal": actual_archived_refusal,
            "daily_volume_lower_level_prior_refusal_counts": negative_history["native_exit_counts"],
            "historical_refusal_proof": ref(HISTORICAL_WARRANT_REFUSALS),
            "local_historical_other_source_scope": obj(OTHER_DATA_RESEARCH)["local_source_index"],
            "historical_kibot_entitlement_report": ref(KIBOT_STOCK_DATA)}


def run():
    real_files = [QUOTE_DATABASE, opening_policy(), managed_close.REGISTRY, close_batches.AUTHORITY,
                  ENGINE / "local/opportunities.sqlite3", ENGINE / "local/policies.sqlite3", HISTORICAL_ITCH]
    protected = [ref(path) for path in real_files]
    close = daily_close()
    current = msft_wmt_current()
    prior = historical_examples()
    probe = json_process(["-m", "domains.data_support.managed_open_market", "probe", "--run", "0" * 64], 2)
    assert probe == {"status": "rejected", "reason": "OPEN_INPUT_NO_APPROVED_CURRENT_RUN"}
    registry = managed_close.registry()
    openings, _ = managed_open_sources.session_times(registry["calendar"], "2026-12-08")
    assert protected == [ref(path) for path in real_files]
    return {"status": "BLOCKED_BOTH_CURRENT_EXECUTABLE_INPUTS_WITH_NATIVE_REJECTIONS",
            "audit_utc": datetime.now(timezone.utc).isoformat(), "01_company_event_offer": current,
            "03_opening_liquidity": {"production_probe": probe, "current_registry_runs": len(registry["runs"]),
                "checked_current_trading_session_ny": "2026-12-08", "session_core_open_utc": openings},
            "original_05_close_positive_controls": close, "historical_product_comparisons": prior,
            "public_specification_links": PUBLIC, "canonical_references_before_and_after_equal": protected,
            "production_writes": 0, "authenticated_requests": 0, "credentials_used": 0, "purchases": 0}


def opening_policy():
    return PARALLEL / "research/current_common_stock_policy.json"


if __name__ == "__main__":
    root = Path(mkdtemp(prefix="audit-", dir=HERE))
    result = root / "RESULT.json"
    result.write_text(json.dumps(run(), ensure_ascii=False, indent=2) + "\n")
    print(result)
