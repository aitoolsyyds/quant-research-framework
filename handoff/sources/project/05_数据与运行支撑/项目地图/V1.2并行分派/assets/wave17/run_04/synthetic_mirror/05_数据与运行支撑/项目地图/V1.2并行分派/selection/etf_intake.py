"""Read the sealed local ETF study through the score receiver, with no target admission."""
from datetime import datetime, timezone
import json
from pathlib import Path

from selection import body_sha, checked_bytes, digest, instant, receive_scores, require


CONTROL = Path(__file__).with_name("etf_control.json")
CONTROL_SHA = "3a9ae1c90a17109a4de5b53a352516d0e625905940011bb4a1f8007f1fc78915"
SCOPE = "isolated_research_observation_only"
SECURITY = "SHARADAR:118691"
IDENTITY_FIELDS = ("instrument_id", "asset_class", "symbol", "listing_mic", "currency", "isin",
                   "cusip", "figi", "share_unit")


def bound_ref(project, ref):
    path = (project / ref["path"]).resolve()
    require(path.is_relative_to(project), "ETF_SOURCE_PATH_OUTSIDE_PROJECT")
    return checked_bytes({**ref, "path": path})


def historical_refusal(source, review, cutoff, ref):
    security = source["instrument"]
    require(all(security[field] == review["instrument"][field] for field in
                ("instrument_id", "isin", "listing_mic", "currency", "share_unit")),
            "ETF_HISTORICAL_IDENTITY_MISMATCH")
    require(cutoff == instant(source["historical_decision_probe_at"]), "ETF_HISTORICAL_PROBE_CLOCK_MISMATCH")
    require(source["permission"] == {"scope": "historical_research_only", "execution_target_permitted": False}
            and source["order_authorization"] is False and source["native_02_target"] is None
            and source["market"]["historical_project_intake_at"] is None
            and source["market"]["applicable_own_quantity"] is None
            and security["approved_for_etf_strategy"] is None
            and all(instant(row["received_at"]) > cutoff for row in source["source_receipts"].values()),
            "ETF_HISTORICAL_PROBE_EVIDENCE_CHANGED")
    return {
        "status": "REJECTED",
        "reason": "ETF_HISTORICAL_ADMISSION_UNPROVEN",
        "security_id": SECURITY,
        "period_id": source["score"]["period_id"],
        "as_of": cutoff.isoformat(),
        "source_evidence_sha256": ref["sha256"],
        "blockers": ["NO_APPROVED_HISTORICAL_ETF_POOL", "NO_CONTEMPORANEOUS_PROJECT_RECEIPT",
                     "NO_AUTHORIZED_ETF_STRATEGY_OR_ACCOUNT", "NO_APPROVED_EXECUTABLE_QUOTE_OR_QUANTITY"],
        "research_score": None, "analysis_target": None, "order_target": None, "order_authorization": False,
    }, 2


def receive(project, case_id, as_of):
    registry = json.loads(checked_bytes({"path": CONTROL, "sha256": CONTROL_SHA}))
    require(registry["schema"] == "V1.2.02.etf_research_intake_registry.v1", "ETF_CONTROL_SCHEMA_MISMATCH")
    require(case_id in (registry["positive_case_id"], registry["historical_case_id"]), "ETF_RESEARCH_CASE_UNKNOWN")
    cutoff = instant(as_of)
    require(cutoff <= datetime.now(timezone.utc), "ETF_RESEARCH_CUTOFF_IN_FUTURE")
    refs = registry["refs"]
    review = json.loads(bound_ref(project, refs["approval_scope"]))
    require(review["scope"] == "historical_research_only" and review["can_create_execution_target"] is False,
            "ETF_DATA_LICENSE_SCOPE_INVALID")
    if case_id == registry["historical_case_id"]:
        ref = refs["historical_2023_probe"]
        return historical_refusal(json.loads(bound_ref(project, ref)), review, cutoff, ref)

    pool, control = registry["pool"], registry["control"]
    control_at = instant(registry["frozen_at"])
    require(instant(pool["effective_from"]) == instant(control["effective_from"]) == control_at <= cutoff,
            "ETF_RESEARCH_POOL_NOT_YET_EFFECTIVE")
    require(pool["asset_class"] == "ETF" and pool["scope"] == control["scope"] == SCOPE
            and control["status"] == "ISOLATED_RESEARCH_CONTROL" and control["pool_sha256"] == body_sha(pool)
            and control["approval_scope_sha256"] == refs["approval_scope"]["sha256"]
            and control["data_terms_sha256"] == refs["permission_handoff"]["sha256"]
            and control["order_authorization"] is False
            and all(control[key] is None for key in ("approved_execution_strategy", "risk_policy_version",
                                                     "funding_version")),
            "ETF_RESEARCH_STRATEGY_AUTHORIZATION_MISMATCH")
    bound_ref(project, refs["permission_handoff"])
    bound_ref(project, refs["permissions_boundary"])
    bound_ref(project, refs["field_dictionary"])
    members = {member["instrument_id"]: member for member in pool["members"]}
    require(len(members) == len(pool["members"])
            and members == {SECURITY: {field: review["instrument"][field] for field in IDENTITY_FIELDS}},
            "ETF_RESEARCH_POOL_MEMBERSHIP_MISMATCH")
    member = members[SECURITY]
    require(member["asset_class"] == "ETF" and member["listing_mic"] == "ARCX"
            and member["currency"] == "USD" and member["share_unit"] == "one_fund_share",
            "ETF_SECURITY_IDENTITY_MISMATCH")

    original, source, research = (json.loads(bound_ref(project, refs[key])) for key in
                                  ("original_02_receipt", "source_receipt", "research_score"))
    manifest = json.loads(bound_ref(project, refs["vendor_download"]))
    funds = next(row for row in manifest["tables"] if row["table"] == "funds")
    vendor_receipt = source["evidence"]["known_vendor_receipts"]["funds"]
    vendor_id = source["evidence"]["recent_vendor_identity"]
    require((vendor_id["permaticker"], vendor_id["category"], vendor_id["exchange"], vendor_id["currency"],
             vendor_id["cusips"], vendor_id["figi"])
            == (SECURITY.split(":")[1], "ETF", "NYSEARCA", member["currency"], member["cusip"], member["figi"])
            and original["security_id"] == research["security_id"] == SECURITY
            and original["currency"] == member["currency"] and original["listing_mic"] == member["listing_mic"]
            and original["symbol"] == member["symbol"] and research["asset_class"] == "ETF",
            "ETF_SOURCE_SECURITY_BINDING_MISMATCH")
    require(funds["status"] == "DOWNLOADED" and funds["sha256"] == vendor_receipt["sha256"]
            and funds["completed_at"] == vendor_receipt["completed_at"] == research["source_snapshot_received_at"]
            and source["funds_manifest_sha256"] == refs["vendor_download"]["sha256"]
            and original["source_score_sha256"] == source["score_sha256"] == refs["research_score"]["sha256"]
            and original["source_receipt_sha256"] == refs["source_receipt"]["sha256"]
            and original["receipt_id"] == control["original_02_receipt_id"]
            and original["consumer"] == "02" and original["status"] == "ETF_RESEARCH_OBSERVATION_ACCEPTED"
            and source["scope"] == "local_read_only_etf_research"
            and research["historical_signal_available_at"] is None and research["formal_target"] is None
            and research["formal_admission"] is False and original["analysis_target"] is None
            and original["order_target"] is None and original["order_authorization"] is False,
            "ETF_SOURCE_PERMISSION_OR_RECEIPT_MISMATCH")

    meta = registry["batch_metadata"]
    period, factor, version = (meta[key] for key in ("period_id", "factor_id", "definition_version"))
    require((period, factor, version) == (research["score_period"], research["factor_id"], research["definition_version"])
            == (original["period_id"], original["factor_id"], original["definition_version"])
            and (factor, version) == (control["factor_id"], control["definition_version"]),
            "ETF_FACTOR_OR_PERIOD_MISMATCH")
    score_at, source_at, acquired, calculated, receipt_at = tuple(instant(value) for value in
        (meta["signal_available_at"], original["source_research_available_at"], funds["completed_at"],
         research["calculated_at_utc"], original["received_at"]))
    require(acquired < calculated <= score_at == source_at == instant(source["recorded_at_utc"])
            <= instant(original["candidate_available_at"]) <= receipt_at <= control_at,
            "ETF_RESEARCH_SCORE_OR_RECEIPT_CLOCK_MISMATCH")
    raw = registry["score_csv"].encode()
    require(digest(raw) == registry["score_csv_sha256"], "ETF_SCORE_CONTENT_BINDING_MISMATCH")
    scores = receive_scores(registry["batch_entry"], meta, raw, set(members), cutoff, historical_percentile=False)
    require(str(scores[SECURITY]) == research["score"] == original["research_score"], "ETF_SCORE_VALUE_MISMATCH")
    reference = source["evidence"]["next_session_open_reference"]
    require(reference["execution_eligible"] is False and reference["executable_qty"] is None
            and reference["timestamp_received_by_at_open"] is None, "ETF_RESEARCH_PRICE_SCOPE_CHANGED")
    return {
        "schema": "V1.2.02.etf_score_observation.v1", "consumer": "S04-01",
        "status": "ETF_RESEARCH_SCORE_ACCEPTED", "case_id": case_id, "scope": SCOPE,
        "batch_id": meta["batch_id"], "period_id": period, "factor_id": factor, "definition_version": version,
        "batch_status": meta["batch_status"], "research_pool_count": len(members), "valid_score_count": len(scores),
        "pool_id": pool["id"], "pool_version": pool["version"], "instrument": member,
        "research_strategy_id": control["strategy_id"], "research_strategy_version": control["strategy_version"],
        "research_score": str(scores[SECURITY]), "score_basis": "closeadj_split_and_dividend_adjusted_research",
        "source_snapshot_received_at": acquired.isoformat(), "signal_available_at": score_at.isoformat(),
        "original_02_received_at": receipt_at.isoformat(), "research_control_available_at": control_at.isoformat(),
        "historical_first_project_receipt_at": None, "source_market_archive": vendor_receipt,
        "reference_price": {"time": reference["session_open_at"], "usd_per_share": reference["vendor_open_usd"],
                            "basis": "vendor_split_normalized_daily_open", "execution_eligible": False},
        "actual_trade_price": None, "historical_eligibility": None, "cohort_percentile": None,
        "target_status": "NO_ANALYSIS_TARGET", "analysis_target": None, "order_target": None,
        "decision_at": None, "earliest_execution_at": None, "risk_policy_version": None, "funding_version": None,
        "execution_eligible": False, "order_authorization": False,
        "target_blockers": ["NO_APPROVED_ETF_EXECUTION_STRATEGY_OR_MEMBERSHIP",
                            "NO_APPROVED_RISK_OR_FUNDS_VERSION", "NO_CONTEMPORANEOUS_EXECUTABLE_QUOTE_OR_QUANTITY",
                            "NO_HISTORICAL_MARKET_PROJECT_INTAKE"],
        "bindings": {"registry_sha256": CONTROL_SHA, "pool_sha256": body_sha(pool),
                     "research_strategy_control_sha256": body_sha(control), "score_csv_sha256": digest(raw),
                     **{key + "_sha256": refs[key]["sha256"] for key in
                        ("approval_scope", "permission_handoff", "original_02_receipt", "source_receipt",
                         "research_score", "vendor_download")}},
    }, 0
