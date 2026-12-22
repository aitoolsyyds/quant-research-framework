"""Reopen one original MARA history across 05, 01, 02 and 03 in private state."""
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
LANES, PROJECT = HERE.parents[1], HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(HERE.parent), str(ENGINE)]
import judgment_target
import selection
from domains.data_support import close_batches, managed_open_market
from domains.historical_performance import research_registration
from domains.user_config import managed_close, managed_opening, replay

SECURITY = "SHARADAR:192581"
CASE_ID = research_registration.CASE_ID
CASE = PROJECT / research_registration.CASE
PERIOD, FACTOR = "202105", "Mom12m"
PACKET = "01ecd823b8b631d1752e9e339443f281444048f8ab2c19ba0b4743ad99019955"
COVERAGE = PROJECT / "05_数据与运行支撑/项目地图/V1.2中控联调/historical_open_coverage.json"


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def opened(path):
    return json.loads(path.read_bytes())


def pin(path):
    path = path.resolve()
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def save(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def command(run, label, *args, wanted=0):
    argv = [sys.executable, "-B", *map(str, args)]
    result = subprocess.run(argv, cwd=PROJECT, env=os.environ | {"PYTHONPATH": str(ENGINE)}, capture_output=True,
                            text=True, check=False, timeout=45)
    stop = {"argv": argv, "actual_exit": result.returncode, "stdout": result.stdout, "stderr": result.stderr.strip(),
            "observed_at": datetime.now(timezone.utc).isoformat()}
    save(run / f"{label}.json", stop)
    require(result.returncode == wanted, (label, result.returncode, result.stderr))
    return json.loads(result.stdout) if result.stdout.strip() else stop


def reject(fn, reason):
    try:
        fn()
    except (ValueError, replay.Rejected) as error:
        code = getattr(error, "code", str(error))
        require(code == reason, code)
        return code
    raise RuntimeError("Expected rejection: " + reason)


def original_score(target):
    contract, refs, sessions, index, schedule = selection.load_source()
    entry = index[FACTOR, PERIOD]
    metadata = json.loads(selection.checked_bytes(entry["metadata"]))
    scores_csv = selection.checked_bytes(metadata["files"]["scores.csv"])
    elig = contract["inputs"]["eligibility"]
    elig_rows = pq.read_table(elig["path"], columns=["security_id"], filters=[
        ("score_month", "=", int(PERIOD)), ("eligible", "=", True)]).to_pylist()
    ids = {row["security_id"] for row in elig_rows}
    decision = schedule[FACTOR, PERIOD]
    lookup = selection.receive_scores(entry, metadata, scores_csv, ids, decision)
    late = reject(lambda: selection.receive_scores(entry, metadata, scores_csv, ids, decision - timedelta(microseconds=1)),
                  "FUTURE_SCORE")
    missing = reject(lambda: selection.receive_scores(None, metadata, scores_csv, ids, decision), "MISSING_BATCH")
    score_source = contract["inputs"]["scores"]
    rows = pq.read_table(score_source["path"], filters=[("security_id", "=", SECURITY), ("factor_id", "=", FACTOR),
                                                           ("period_id", "=", PERIOD)]).to_pylist()
    exact_elig = pq.read_table(elig["path"], filters=[("security_id", "=", SECURITY),
                                                       ("score_month", "=", int(PERIOD))]).to_pylist()
    require(len(rows) == len(exact_elig) == 1 and exact_elig[0]["eligible"], "MARA frozen source row missing")
    seat, = [row for row in target["target"]["positions"] if row["security_id"] == SECURITY]
    require(str(lookup[SECURITY]) == seat["score"] == "1" and float(lookup[SECURITY]) == rows[0]["score"]
            and selection.ranked(lookup, 10)[0] == SECURITY and seat["rank"] == 1 and seat["target_weight"] == "0.1",
            "MARA rank and score drift")
    session, = [row for row in sessions if row[0] == metadata["earliest_execution_session_date"]]
    require(session[1] == selection.instant(target["target"]["earliest_execution_at"]), "exchange session drift")
    return {"security_id": SECURITY, "eligible_vendor_reconstruction": True,
            "eligibility_basis": exact_elig[0]["eligibility_reason"], "score": seat["score"], "rank": seat["rank"],
            "target_weight": seat["target_weight"], "batch": metadata["batch_id"], "target_id": target["target_id"],
            "source_rows_matched": 1, "score_batch_rows": len(lookup), "eligible_pool": len(ids),
            "score_available_at": decision.isoformat(), "first_session_open_at": session[1].isoformat(),
            "no_batch_refusal": missing, "early_consumer_refusal": late,
            "source_pins": {"scores": score_source, "eligibility": elig, "calendar": refs["calendar"]}}


def old_packet(run, target):
    grant = opened(replay.CATALOG)["packets"][PACKET]
    path = PROJECT / grant["packet"]["path"]
    packet, basis = replay.approved_packet(path, PACKET, "value")
    old_ref = basis["controller_history_receipt"]
    original = opened(PROJECT / old_ref["path"])["history"]["original_ledger"]
    period, = [obj for obj in packet["periods"] if obj["target"]["target_id"] == target["target_id"]]
    require(period["target"] == target, "original packet target is not the frozen original envelope")
    db = run / "03_mara_mom12m_replay.sqlite3"
    first = replay.engine.persist(db, packet)
    reopened = replay.engine.load_book(db, grant["source_run_id"])
    require(first == reopened == original and len(reopened["events"]) == 8, "03 original reopened chain differs")
    event, = [row for row in reopened["events"] if row["kind"] == "rebalance" and row["target_id"] == target["target_id"]]
    trade, = [row for row in event["fills"] if row["security_id"] == SECURITY]
    require(event["marks_ref"] == period["open_ref"] and event["price_grid"][SECURITY] == period["open_prices"][SECURITY]
            and trade["side"] == "buy", "MARA original modeled execution price or fill unavailable")
    require(event["as_of"] == period["open_at"] and replay.engine.utc(event["as_of"]) >
            replay.engine.utc(target["target"]["decision_at"]), "MARA opening clock drift")
    save(run / "03_ORIGINAL_LEDGER_READBACK.json", reopened)
    return {"packet": pin(path), "approval": old_ref, "original_run_id": reopened["run_id"],
            "original_ledger_exact": True, "ledger_event_count": len(reopened["events"]), "event_seq": event["event_upper_seq"],
            "event_clock": event["as_of"], "event_ledger_id": event["ledger_id"],
            "open_price_usd_split_normalized_model": event["price_grid"][SECURITY],
            "modeled_trade": trade, "modeled_position_after": event["positions"][SECURITY],
            "marks_ref": event["marks_ref"], "latest_terminal_ledger_id": reopened["events"][-1]["ledger_id"],
            "historical_target_execution_binding": target["target"]["execution_binding"],
            "allowed_purpose": basis["purpose"], "matching": packet["config"]["matching"],
            "original_model_prices_source": packet["source_bindings"], "sqlite": pin(db)}


def main():
    run = Path(mkdtemp(prefix="mara-", dir=HERE)).resolve()
    state = run / "research-state"
    state.mkdir()
    protected_paths = [CASE, replay.CATALOG, managed_close.REGISTRY, close_batches.AUTHORITY,
                       Path(judgment_target.__file__), Path(selection.__file__), Path(replay.engine.__file__),
                       managed_opening.LOCAL_STATE / "opportunities.sqlite3"]
    protected = [pin(path) for path in protected_paths]
    case = opened(CASE)
    card = case["card"]
    original = case["originating_02_research_target"]
    target = json.loads(research_registration.checked_bytes(original["target_file"]))
    signed_01 = command(run, "01_ARCHIVAL_REPLAY", CASE.parent / "build_case.py", "replay")
    require(signed_01 == case and card["licensed_score_security_id"] == SECURITY, "01 historical archived bytes differ")
    checked = command(run, "02_ANNOTATION_RECEIVE_NOW", "-m", "domains.historical_performance.feedback",
                      "--state-dir", state, "receive-research", "--case-id", CASE_ID, "--card-id", card["card_id"],
                      "--target-id", target["target_id"])
    cut, received = card["decision_at"], checked["received_at"]
    args = ("-m", "domains.historical_performance.feedback", "--state-dir", state, "read-research",
            "--receipt-id", checked["receipt_id"])
    rejected = command(run, "02_HISTORICAL_RECEIPT_READ_REFUSED", *args, "--as-of", cut, wanted=2)
    visible = command(run, "02_ACTUAL_RECEIPT_READBACK", *args, "--as-of", received)
    require(rejected["reason"] == "RESEARCH_RECEIPT_NOT_VISIBLE" and visible == checked
            and checked["historical_project_ingestion_at"] is None, "late archive was incorrectly accepted")
    wrap = run / "MARA_ORIGINAL_CARD_WRAPPER.json"
    save(wrap, {"card": card})
    denied = command(run, "02_HISTORICAL_JUDGMENT_REFUSED", selection.__file__, "--judgment-card", wrap,
                     "--admission-id", CASE_ID, wanted=2)
    require(denied["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD", "MARA original card unexpectedly passed")
    invalid_target = run / "02_ORIGINAL_REJECTION_BODY.json"
    save(invalid_target, denied)
    denied_db = run / "03_must_not_exist.sqlite3"
    no_order = command(run, "03_SUBMIT_REFUSED", replay.NATIVE / "paper_ledger.py", "--db", denied_db,
                       "submit", "--target", invalid_target, wanted=2)
    require(no_order["stderr"] == "NO_TARGET" and not denied_db.exists(), "03 wrote evidence for a missing target")
    selected = original_score(target)
    portfolio = old_packet(run, target)

    coverage = json.loads(research_registration.checked_bytes(case["later_price_reference"]["binding"]))
    marks = [row for row in coverage["observations"] if row.get("security_id") == SECURITY]
    source_pins = {
        "research_use_licence": case["license"], "case": pin(CASE), "coverage": pin(COVERAGE),
        "approved_historical_packet_list": pin(replay.CATALOG), "registered_05_source": pin(close_batches.AUTHORITY),
    }
    require(research_registration.checked_bytes(case["license"]), "original license body absent")
    licence = close_batches.authority()
    missing = reject(lambda: managed_open_market.feed_authority(licence, {}), "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    current = managed_close.registry()
    require([pin(path) for path in protected_paths] == protected, "a read-only source changed during evidence capture")
    summary = {"status": "PARTIAL_TRUE_EQUITY_MARA_ORIGINAL_RESEARCH_AND_MODEL_REPLAY_ONLY", "security_id": SECURITY,
               "primary_exchange": "XNAS", "cutoff": cut, "source_refs": source_pins, "05": {"opening_permission_gate": missing,
                "historical_raw_executable_price": case["later_price_reference"]["unadjusted_execution_price"],
                "historical_executable_capacity": case["later_price_reference"]["intraday_available_size"],
                "historical_quote_scope": case["later_price_reference"]["metric_purpose"],
                "observed_coverage_rows": len(marks), "actual_originated_price_scope": licence["valuation_basis"]},
               "01": {"archive_clock": case["research_material_archived_at"], "historical_project_received_at": None,
                      "decision": card["decision"], "visible_public_evidence_ids": card["evidence_ids"],
                      "archive_replay_matched": True, "source_documents": case["archival_evidence"]},
               "02": {"restricted_annotation": checked, "historical_at_cutoff": rejected,
                      "judgment_gate": denied, "score": selected, "registered_historical_judgment_admissions":
                      len(judgment_target.HISTORICAL_ADMISSIONS)},
               "03": {"strict_submit": no_order, "strict_ledger_created": False, "permitted_model_replay": portfolio,
                      "approved_managed_current_runs": len(current["runs"])},
               "scope": {"complete_historical_05_01_02_03": False, "market_execution_verified": False,
                         "production_used": False, "shared_writes": 0, "external_connections": 0},
               "observed_at": datetime.now(timezone.utc).isoformat(), "run": str(run)}
    save(run / "RESULT.json", summary)
    print(json.dumps({"status": summary["status"], "result": pin(run / "RESULT.json")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
