"""Verify the latest real SPY research receipt and official 03 entitlement independently."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ASSETS = HERE.parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SELECT = LANES / "selection/selection.py"
ETF_CONTROL = SELECT.with_name("etf_control.json")
PRIOR = ASSETS / "next_etf_admission_evidence_candidate/RESULT.json"
CURRENT_MARK_DELTA = LANES / "portal/current_close_receipt_boundary_candidate/moderator_readback_0434_cSXO1Z/RESULT.json"
ROUTE_CONTROL = LANES / "portal/managed_open_sources_increment_integration/pipeline-ioc-price-limit-0_bex1sp/intake"
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches, managed_open_market
from domains.user_config import etf_research, managed_close, managed_open_sources, managed_opening, replay


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def reference(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def run(args, cwd):
    argv = [sys.executable, "-B", *map(str, args)]
    cmd = subprocess.run(argv, cwd=cwd, check=False, text=True, capture_output=True, timeout=30)
    return {"argv": argv, "exit": cmd.returncode, "stderr": cmd.stderr.strip(), "body": json.loads(cmd.stdout)}


def native_refusal(action, expected):
    try:
        action()
    except ValueError as error:
        reason = getattr(error, "code", str(error))
        check(reason == expected, (reason, expected))
        return reason
    raise RuntimeError(f"expected refusal {expected}")


def exact_spy_score(catalog):
    artifact = catalog["refs"]["original_02_receipt"]
    source = PROJECT / artifact["path"]
    check(digest(source) == artifact["sha256"] and source.stat().st_size == artifact["bytes"], "02 original receipt drift")
    observed = read(source)
    boundary = datetime.fromisoformat(catalog["frozen_at"])
    verb = [SELECT, "--etf-research-case", catalog["positive_case_id"], "--as-of"]
    early = run([*verb, (boundary - timedelta(microseconds=1)).isoformat()], PROJECT)
    current = run([*verb, boundary.isoformat()], PROJECT)
    body = current["body"]
    check(early["exit"] == 2 and early["body"]["reason"] == "ETF_RESEARCH_POOL_NOT_YET_EFFECTIVE"
          and current["exit"] == 0 and body["status"] == "ETF_RESEARCH_SCORE_ACCEPTED"
          and body["instrument"]["instrument_id"] == observed["security_id"] == "SHARADAR:118691"
          and body["bindings"]["original_02_receipt_sha256"] == artifact["sha256"]
          and body["target_status"] == "NO_ANALYSIS_TARGET" and body["analysis_target"] is None
          and body["risk_policy_version"] is None and body["funding_version"] is None
          and body["order_target"] is None and body["order_authorization"] is False, "research scope mismatch")
    return source, observed, {"one_microsecond_before": early, "at_native_control_release": current}


def current_asset_boundary(registry):
    target_file = ROUTE_CONTROL / "02-target.json"
    publisher_file = ROUTE_CONTROL / "opening-publisher-authority.json"
    proof_file = ROUTE_CONTROL / "combined-registry.json"
    target, publishers, proof = map(read, (target_file, publisher_file, proof_file))
    run_id, session = target["run_id"], target["session_date"]
    check(proof["scope"] == publishers["scope"] == managed_open_sources.CONTROL
          and run_id == publishers["run_id"] and target["asset_class"] == "common_stock", "fixture not safely isolated")
    start, closes = managed_open_sources.session_times(registry["calendar"], session)
    original = [publishers, run_id, session, proof["runs"][run_id], start, closes[session], target["decision_at"]]
    stock_accept = managed_open_sources.target_clock(target, *original)
    etf_rejection = native_refusal(
        lambda: managed_open_sources.target_clock({**target, "asset_class": "ETF"}, *original),
        "OPEN_INPUT_TARGET_RUN_SCOPE_OR_POLICY")
    return {"old_stock_input_is_test_only": True, "unchanged_stock_input_hash": stock_accept,
            "changing_only_asset_class_to_ETF": etf_rejection,
            "input_refs": [reference(path) for path in (target_file, publisher_file, proof_file)]}


def main():
    today = datetime.now(timezone.utc)
    policy_path = managed_opening.LOCAL_STATE / "policies.sqlite3"
    critical = (policy_path, etf_research.CATALOG, ETF_CONTROL, managed_close.REGISTRY, close_batches.AUTHORITY,
                Path(etf_research.__file__), Path(managed_open_sources.__file__), SELECT)
    originals = {path: digest(path) for path in critical}
    previous = read(PRIOR)
    registry = managed_close.registry()
    source, original_02, received = exact_spy_score(read(ETF_CONTROL))
    score = received["at_native_control_release"]["body"]
    current_db = replay.shared_store(policy_path)
    cutoffs = {"2023_observed_market": previous["historical_decision_cut"],
               "latest_SPY_daily_open_reference": score["reference_price"]["time"],
               "latest_original_02_receipt": score["original_02_received_at"],
               "audit_wall_clock": today.isoformat()}
    effective = {}
    for label, cutoff in cutoffs.items():
        state = current_db.state("etf", cutoff)
        if state["effective"] is None:
            with current_db.transaction() as conn:
                rejection = native_refusal(lambda: replay.effective(current_db, conn, "etf", cutoff), "POLICY_NOT_AVAILABLE")
        else:
            rejection = None
        effective[label] = {"at": cutoff, "status": state["effective_status"], "policy_versions": len(state["versions"]),
                            "draft_present": state["draft"] is not None, "native_policy_refusal": rejection}
    approval = read(etf_research.CATALOG)
    check(digest(etf_research.CATALOG) == etf_research.CATALOG_SHA256, "official ETF catalog bytes drift")
    with TemporaryDirectory(prefix="official-refusal-", dir=HERE) as scratch:
        copy = Path(scratch) / "policies.sqlite3"
        with closing(sqlite3.connect(policy_path.as_uri() + "?mode=ro", uri=True)) as official, closing(sqlite3.connect(copy)) as private:
            official.backup(private)
        before_copy = digest(copy)
        result = run(["-m", "domains.user_config.replay", "--policy-db", copy, "start",
                      "--policy-scope", "etf", "--packet", source, "--packet-sha256", digest(source)], ENGINE)
        check(result["exit"] == 2 and result["body"]["reason"] == "ETF_HISTORICAL_PACKET_NOT_APPROVED"
              and digest(copy) == before_copy, "negative replay changed private state or approval status")
    market_authority = close_batches.authority()
    new_05_run = read(CURRENT_MARK_DELTA)
    latest_day = new_05_run["calendar"]["latest_closed_trading_session"]
    marks = close_batches.read(managed_opening.LOCAL_STATE / "data_support", today.isoformat(), False, day=latest_day)
    actual_mark_ids = {row["security_id"] for row in marks["revisions"]}
    check(actual_mark_ids <= set(market_authority["allowed_instruments"].values())
          and original_02["security_id"] not in actual_mark_ids and marks["marks_only"], "current marks need fresh ETF review")
    feed_denial = native_refusal(lambda: managed_open_market.feed_authority(market_authority, {}),
                                "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    managed_run_denial = native_refusal(lambda: managed_open_sources.run_approval(managed_opening.LOCAL_STATE, "0" * 64),
                                       "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    route = current_asset_boundary(registry)
    check(originals == {path: digest(path) for path in critical}, "canonical registries, code or policies modified")
    report = {"status": "NO_AUTHORIZED_ETF_02_05_RISK_03_SIMULATION_INTERSECTION_IN_CHECKED_AUTHORITIES",
              "verified_at": today.isoformat(), "prior_audit": reference(PRIOR),
              "fresh_02_original_receipt": reference(source), "latest_02_two_clock_readback": received,
              "official_ETF_policy_by_cutoff": effective, "official_ETF_catalog_size": len(approval["packets"]),
              "latest_real_02_receipt_as_03_input": result, "isolated_policy_database_unchanged": True,
              "new_canonical_05_readback": {"source": reference(CURRENT_MARK_DELTA), "valuation_only": marks["marks_only"],
                                           "session": latest_day, "allowed_symbols": market_authority["allowed_instruments"],
                                           "SPY_present": original_02["security_id"] in actual_mark_ids,
                                           "raw_open_authority": feed_denial},
              "current_03_registered_run_count": len(registry["runs"]), "current_03_no_run_refusal": managed_run_denial,
              "independent_current_asset_route_test": route,
              "canonical_read_only_sha256": {str(path.relative_to(PROJECT)): sha for path, sha in originals.items()},
              "new_ETF_targets": 0, "new_ETF_simulation_runs": 0, "broker_calls": 0}
    (HERE / "RESULT.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(report["status"], report["verified_at"])


if __name__ == "__main__":
    main()
