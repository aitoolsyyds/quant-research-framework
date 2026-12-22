"""Verify SPY read-only score consumption after the real receipt and native admission refusals."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = HERE.parents[2]
LANES = HERE.parents[1]
ASSETS = HERE.parent
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SPY = "SHARADAR:118691"
SOURCE_DIR = ASSETS / "wave5/latest_02"
SOURCE_TOOL = ASSETS / "wave5/snapshot_research.py"
CANDIDATE_ID = "spy-etf-mom12m-post-receipt-202610"

sys.path[:0] = [str(PORTAL), str(LANES / "selection")]
import selection
from domains.historical_performance import research_registration as native_02
from domains.user_config import replay
from domains.user_config.store import SimulationPolicies


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def write(path, item):
    path.write_text(json.dumps(item, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha(path)}


def cutoff(value):
    result = datetime.fromisoformat(value)
    require(result.utcoffset() == timedelta(0), "UTC_REQUIRED")
    return result


def inventory(receipt):
    source = read(ASSETS / "wave4/etf_research_config.json")["sources"]["normalized_tickers"]
    path = PROJECT / source["path"]
    require(sha(path) == source["sha256"], "TICKERS_SNAPSHOT_HASH_MISMATCH")
    ticker_receipt = receipt["evidence"]["known_vendor_receipts"]["tickers"]
    funds_receipt = receipt["evidence"]["known_vendor_receipts"]["funds"]
    normalization = read(path.with_suffix(".audit.json"))
    require(normalization["source_sha256"] == ticker_receipt["sha256"]
            and normalization["parquet_sha256"] == source["sha256"]
            and cutoff(ticker_receipt["completed_at"]) <= cutoff(funds_receipt["completed_at"])
            <= cutoff(receipt["recorded_at_utc"]), "SAME_BATCH_TICKER_RECEIPT_MISMATCH")
    columns = ["ticker", "table", "category", "permaticker", "exchange", "isdelisted", "currency",
               "firstpricedate", "lastpricedate", "lastupdated", "cusips", "figi"]
    classified = pq.read_table(path, filters=[("category", "=", "ETF")], columns=columns).to_pylist()
    funds = [row for row in classified if row["table"] == "funds"]
    ids = {row["permaticker"] for row in funds}
    require(len(ids) == len(funds) and all(item.isdigit() for item in ids), "AMBIGUOUS_FUND_IDENTITY")
    spy, = (row for row in funds if row["ticker"] == "SPY")
    require(spy["permaticker"] == "118691" and spy["exchange"] == "NYSEARCA" and spy["isdelisted"] == "N",
            "SPY_METADATA_IDENTITY_CHANGED")
    cohort = [row for row in funds if row["isdelisted"] == "N"]
    # The following are counts of supplier classifications, never membership or rankings.
    by_venue = Counter(row["exchange"] for row in cohort)
    by_price_date = Counter(row["lastpricedate"] for row in cohort)
    study = PROJECT / "因子研究与量化选股/中控/首轮实验已授权配置_v1.json"
    strategy = read(study)
    require("ETF" in strategy["scope"]["exclude"], "REVIEW_NEW_EXISTING_AUTHORIZED_UNIVERSE")
    spec = MAP / "2026-12-05/制作规格/07_配置确认与实施细节.md"
    require("ETF 细分及期权合约和策略许可仍待细化" in spec.read_text(), "REVIEW_NEW_ETF_POLICY")
    return {
        "kind": "source_identity_inventory_only",
        "all_etf_classified_rows": len(classified),
        "fund_eligible_listing_records": None,
        "classified_fund_ids": len(ids),
        "ticker_snapshot_received_at_utc": ticker_receipt["completed_at"],
        "as_of_research_receipt_utc": receipt["recorded_at_utc"],
        "other_table_rows_excluded": len(classified) - len(funds),
        "vendor_fund_rows_flagged_not_delisted": len(cohort),
        "vendor_fund_rows_flagged_delisted": len(funds) - len(cohort),
        "not_delisted_by_vendor_venue": dict(sorted(by_venue.items())),
        "not_delisted_by_last_price_date": dict(sorted(by_price_date.items())),
        "spy_source_identity": spy,
        "authorized_strategy_membership": None,
        "cohort_rank_generated": False,
        "catalog_checks": {"funded_tickers_snapshot": source, "stock_study_authorization": ref(study),
                           "v12_asset_policy": ref(spec), "etf_research_scope": ref(ASSETS / "wave4/etf_research_config.json")},
    }


def parse_scores_negative(score_file):
    _, _, _, batches, _ = selection.load_source()
    batch = batches["Mom12m", "202105"]
    metadata = json.loads(selection.checked_bytes(batch["metadata"]))
    try:
        selection.parse_scores(score_file.read_bytes(), set(), metadata, historical_percentile=True)
    except selection.Rejected as exc:
        require(str(exc) == "SCORE_SCHEMA_MISMATCH", f"WRONG_NATIVE_02_SCORE_FAILURE:{exc}")
        return str(exc)
    raise ValueError("UNSUPPORTED_RESEARCH_JSON_ENTERED_OFFICIAL_SCORE_CONTRACT")


def local_disposition(receipt, score, source_inventory):
    decision_at = cutoff(receipt["recorded_at_utc"])
    listing = source_inventory["spy_source_identity"]
    require(score["security_id"] == SPY and score["score_period"] == "202610"
            and listing["permaticker"] == SPY.split(":")[1], "RESEARCH_SCORE_IDENTITY_MISMATCH")
    require(cutoff(score["source_snapshot_received_at"]) < cutoff(score["calculated_at_utc"]) <= decision_at,
            "RECEIPT_CHRONOLOGY_MISMATCH")
    old_open = receipt["evidence"]["next_session_open_reference"]
    dividend = receipt["evidence"]["most_recent_distribution_in_snapshot"]
    require(not old_open["execution_eligible"] and cutoff(old_open["session_open_at"]) < decision_at
            and cutoff(old_open["project_funds_file_received_at"]) > cutoff(old_open["session_open_at"])
            and all(old_open[key] is None for key in ("timestamp_received_by_at_open", "auction_order_cutoff", "executable_qty")),
            "QUOTE_EVIDENCE_CHANGED_REVIEW_NEEDED")
    require(dividend["issuer_announcement_at"] is dividend["actual_cash_posting_at"] is None,
            "DIVIDEND_EVENT_TIMING_CHANGED_REVIEW_NEEDED")
    prior_pool = source_inventory["authorized_strategy_membership"]
    require(prior_pool is None and score["formal_target"] is None and not score["formal_admission"],
            "REVIEW_NEW_FORMAL_AUTHORIZATION")
    blockers = {
        "eligibility": ["NO_APPROVED_POST_RECEIPT_ETF_UNIVERSE_OR_MEMBERSHIP"],
        "02_target": ["NO_AUTHORIZED_ETF_SCORING_POOL", "NO_FORMAL_02_ETF_TARGET"],
        "03_simulation": ["NO_FORMAL_02_ETF_TARGET", "NO_EFFECTIVE_APPROVED_ETF_SIMULATION_POLICY",
                          "NO_CONTEMPORANEOUS_EXECUTABLE_QUOTE", "NO_AUTHORIZED_ACCOUNT_CONTEXT"],
        "quote_evidence": ["OBSERVED_OPEN_PRECEDES_RESEARCH_RECORD", "PROJECT_CAPTURE_AFTER_OBSERVED_OPEN",
                           "NO_CONTEMPORANEOUS_DELIVERY_PROOF", "NO_AUCTION_CUTOFF", "NO_EXECUTABLE_QUANTITY"],
    }
    return {
        "schema": "V1.2.02.etf.research_observation_candidate.v1",
        "case_id": CANDIDATE_ID,
        "candidate_created_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_known_as_of_utc": receipt["recorded_at_utc"],
        "source_snapshot_received_at": score["source_snapshot_received_at"],
        "source_receipt": ref(SOURCE_DIR / "receipt.json"),
        "score_input": ref(SOURCE_DIR / "score.json"),
        "security_id": SPY, "symbol": "SPY", "period_id": score["score_period"],
        "factor_id": score["factor_id"], "definition_version": score["definition_version"],
        "research_score": score["score"], "status": "RESEARCH_EVIDENCE_READY_FOR_ISOLATED_02_CONSUMPTION",
        "research_attachment": "snapshot_observation_at_actual_receipt",
        "source_data_use": "existing_local_etf_research_only",
        "cohort_percentile": None, "universe_eligibility": None, "decision_at": None, "analysis_target": None,
        "order_target": None, "risk_policy_id": None, "capital": None, "execution_eligible": False,
        "local_disposition": blockers,
        "quote_observation": {k: old_open[k] for k in ("session_date", "session_open_at", "project_funds_file_received_at")},
        "dividend_observation": dividend,
    }


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    require(re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name), "INVALID_OUTPUT_DIRECTORY")
    out = HERE / args.run_name
    out.mkdir()
    results = {}

    def call(label, command, expected_exit, expected):
        argv = [sys.executable, "-B", *map(str, command)]
        result = subprocess.run(argv, cwd=PORTAL, capture_output=True, text=True, timeout=30)
        body = json.loads(result.stdout)
        require(result.returncode == expected_exit and
                ((body.get("reason") if expected_exit else body["status"]) == expected),
                f"UNEXPECTED_NATIVE_RESULT:{label}:{body}:{result.stderr}")
        results[label] = {"argv": argv, "exit_code": result.returncode, "response": body}
        return body

    source_receipt = read(SOURCE_DIR / "receipt.json")
    source_score = read(SOURCE_DIR / "score.json")
    seal = sha(SOURCE_DIR / "receipt.json")
    prior = read(ASSETS / "wave5/RESULT.json")
    require(prior["read_receipt_sha256"] == seal and prior["recent_score"] == source_score
            and source_receipt["score_sha256"] == sha(SOURCE_DIR / "score.json"),
            "WAVE5_COORDINATE_BINDING_CHANGED")

    def upstream(name, at, code, verdict):
        return call(name, [SOURCE_TOOL, "query", SOURCE_DIR.name, "--receipt-sha256", seal,
                           "--as-of", at.isoformat()], code, verdict)

    receipt_at = cutoff(source_receipt["recorded_at_utc"])
    upstream("before_project_collection", cutoff(source_score["source_snapshot_received_at"]) - timedelta(microseconds=1),
             2, "SOURCE_SNAPSHOT_NOT_YET_RECEIVED")
    upstream("before_research_receipt", receipt_at - timedelta(microseconds=1), 2, "RESEARCH_RECEIPT_NOT_YET_AVAILABLE")
    first = upstream("read_only_at_research_receipt", receipt_at, 0, "RESEARCH_SCORE_AVAILABLE")
    reopen = upstream("new_process_at_research_receipt", receipt_at, 0, "RESEARCH_SCORE_AVAILABLE")
    require(first == reopen and first["score"] == source_score, "RESEARCH_SCORE_REOPEN_DIFFERED")

    identity_inventory = inventory(source_receipt)
    write(out / "identity_inventory.json", identity_inventory)
    candidate = local_disposition(source_receipt, first["score"], identity_inventory)
    candidate_path = out / "02_research_observation_candidate.json"
    write(candidate_path, candidate)
    require(read(candidate_path) == candidate, "CANDIDATE_READBACK_CHANGED")

    # The bound 02 registration path requires a known research case and original target/card IDs.
    case_id = native_02.AMTX_CASE_ID
    amtx = read(PROJECT / native_02.CASE_BINDINGS[case_id][0])
    original_card = amtx["card"]["card_id"]
    original_target = amtx["originating_02_research_target"]["target_id"]
    require(CANDIDATE_ID not in native_02.CASE_BINDINGS, "ETF_CASE_BINDING_NEEDS_REVIEW")
    etf_state = out / "isolated_etf_state"
    stock_state = out / "isolated_02_stock_control"
    etf_state.mkdir()
    stock_state.mkdir()

    def research_chain(state, label, case, card, target, exit_code, expected):
        return call(label, ["-m", "domains.historical_performance.feedback", "--state-dir", state,
                            "receive-research", "--case-id", case, "--card-id", card, "--target-id", target],
                    exit_code, expected)

    research_chain(etf_state, "02_new_etf_research_case", CANDIDATE_ID, sha(candidate_path),
                   seal, 2, "RESEARCH_CASE_UNKNOWN")
    research_chain(etf_state, "02_previous_case_with_etf_attachment", case_id, sha(candidate_path),
                   original_target, 2, "RESEARCH_CARD_BINDING_MISMATCH")
    require(not (etf_state / "feedback_receipts.sqlite3").exists(), "REJECTED_ETF_ANNOTATION_LEFT_WRITES")
    control = research_chain(stock_state, "02_existing_verified_case_control", case_id, original_card, original_target,
                             0, "RESEARCH_EVIDENCE_ACCEPTED")
    require(control["analysis_target"] is None and control["order_target"] is None, "STOCK_CONTROL_HAS_ORDER")
    parsed = parse_scores_negative(SOURCE_DIR / "score.json")

    policy_db = etf_state / "policies.sqlite3"
    SimulationPolicies(policy_db).initialize()
    database_before = sha(policy_db)
    catalog = read(replay.CATALOG)
    require(sha(replay.CATALOG) == replay.CATALOG_SHA256, "REPLAY_CATALOG_CHANGED")
    existing = []
    for packet_hash, packet in catalog["packets"].items():
        native, provenance = replay.approved_packet(PROJECT / packet["packet"]["path"], packet_hash,
                                                     packet["policy_scopes"][0])
        require(native["config"].get("asset_class") != "ETF"
                and all(item["security_id"] != SPY for period in native["periods"]
                        for item in period["target"]["target"]["positions"]), "REVIEW_NEW_ETF_ADMISSION_PACKET")
        existing.append({"experiment": packet["experiment_id"], "source_run_id": provenance["source_run_id"],
                         "packet_sha256": packet_hash})
    for name, path, provided, denial in (
        ("03_read_only_score", SOURCE_DIR / "score.json", sha(SOURCE_DIR / "score.json"), "HISTORICAL_PACKET_NOT_APPROVED"),
        ("03_02_candidate_without_target", candidate_path, sha(candidate_path), "HISTORICAL_PACKET_NOT_APPROVED"),
        ("03_candidate_borrowed_stock_hash", candidate_path, existing[0]["packet_sha256"], "PACKET_SHA256_MISMATCH"),
    ):
        call(name, ["-m", "domains.user_config.replay", "--policy-db", policy_db, "start", "--policy-scope", "value",
                    "--packet", path, "--packet-sha256", provided], 2, denial)
    # The original publication path has no admitted run corresponding to this research observation.
    call("04_no_native_admission", ["-m", "domains.historical_performance.admitted", "--state-dir", etf_state,
         "publish", "--source-run-id", sha(candidate_path), "--event-upper-seq", "0",
         "--experiment-id", CANDIDATE_ID, "--policy-scope", "value"], 2, "ADMITTED_RUN_UNKNOWN")
    require(database_before == sha(policy_db) and not (etf_state / "admitted_history.sqlite3").exists(),
            "REJECTED_REQUEST_CHANGED_FORMAL_STATE")
    with closing(sqlite3.connect(policy_db.as_uri() + "?mode=ro", uri=True)) as db:
        actual_tables = {row[0] for row in db.execute("select name from sqlite_master where type='table'")}
        require(not {"portfolio_runs", "portfolio_events", "replay_admissions", "replay_review_evidence"} & actual_tables,
                "NATIVE_REPLAY_TABLE_CREATED_BY_REJECTED_REQUEST")
    for obj in (candidate["source_receipt"], candidate["score_input"]):
        require(sha(PROJECT / obj["path"]) == obj["sha256"], "SOURCE_CHANGED_DURING_CHECK")
    write(out / "verification.json", {
        "status": "RESEARCH_SCORE_CONSUMED_FORMAL_ETF_ELIGIBILITY_AND_SIMULATION_HELD",
        "observed_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_inventory": ref(out / "identity_inventory.json"),
        "candidate": ref(candidate_path),
        "historical_csv_parser": parsed,
        "native_cases": sorted(native_02.CASE_BINDINGS),
        "native_catalog": {"source": ref(replay.CATALOG), "accepted_original_stock_controls": existing},
        "results": results,
        "isolated_etf_policy_db_unchanged": True, "native_etf_research_registration_rows": 0,
        "native_etf_portfolio_events": 0, "native_etf_admission_rows": 0, "native_etf_formal_reports": 0,
    })
    print(f"{len(results)} native and isolated CLI readbacks verified; SPY remains a research observation.")


if __name__ == "__main__":
    main()
