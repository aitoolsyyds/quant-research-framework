"""Bind the reviewed SPY snapshot observation to a read-only research receipt."""
import json

from .research_registration import checked_bytes
from performance import document, instant, require, timestamp


KIND = "etf_research_observation"
CASE_ID = "spy-etf-mom12m-post-receipt-202610"
CANDIDATE = {
    "path": "05_数据与运行支撑/项目地图/V1.2并行分派/assets/wave6/wave6_verified_01/02_research_observation_candidate.json",
    "sha256": "d83e08b7693f3d12d53bca5ff104bad353ad13867825dbc90fb7b7bd38d60c1c",
}
SECURITY_ID = "SHARADAR:118691"
LISTING_MIC = "ARCX"
CURRENCY = "USD"


def bound_body():
    candidate = json.loads(checked_bytes(CANDIDATE))
    receipt_ref, score_ref = (candidate[key] for key in ("source_receipt", "score_input"))
    receipt, score = (json.loads(checked_bytes(ref)) for ref in (receipt_ref, score_ref))
    require(candidate["case_id"] == CASE_ID and candidate["source_data_use"] == "existing_local_etf_research_only"
            and candidate["status"] == "RESEARCH_EVIDENCE_READY_FOR_ISOLATED_02_CONSUMPTION"
            and all(candidate[key] is None for key in ("decision_at", "cohort_percentile", "universe_eligibility",
                                                        "analysis_target", "order_target", "risk_policy_id", "capital"))
            and candidate["execution_eligible"] is False
            and score["formal_target"] is None and score["formal_admission"] is False
            and score["historical_signal_available_at"] is None
            and receipt["scope"] == "local_read_only_etf_research", "ETF_OBSERVATION_SCOPE_MISMATCH")
    issuer = receipt["evidence"]["recent_vendor_identity"]
    require((issuer["permaticker"], issuer["category"], issuer["exchange"], issuer["currency"])
            == ("118691", "ETF", "NYSEARCA", CURRENCY)
            and candidate["security_id"] == score["security_id"] == SECURITY_ID
            and candidate["symbol"] == "SPY" and score["asset_class"] == "ETF"
            and receipt["score_sha256"] == score_ref["sha256"]
            and (candidate["period_id"], candidate["factor_id"], candidate["definition_version"], candidate["research_score"])
            == (score["score_period"], score["factor_id"], score["definition_version"], score["score"]),
            "ETF_OBSERVATION_SOURCE_BINDING_MISMATCH")
    received, calculated, research_recorded, candidate_recorded = (
        instant(value) for value in (score["source_snapshot_received_at"], score["calculated_at_utc"],
                                      receipt["recorded_at_utc"], candidate["candidate_created_at_utc"]))
    require(received < calculated <= research_recorded <= candidate_recorded
            and candidate["source_snapshot_received_at"] == score["source_snapshot_received_at"]
            and candidate["input_known_as_of_utc"] == receipt["recorded_at_utc"],
            "ETF_OBSERVATION_SOURCE_CLOCK_MISMATCH")
    gaps = {
        "eligibility": "NO_APPROVED_POST_RECEIPT_ETF_UNIVERSE_OR_MEMBERSHIP",
        "risk_policy": "NO_EFFECTIVE_APPROVED_ETF_SIMULATION_POLICY",
        "executable_quote": "NO_CONTEMPORANEOUS_EXECUTABLE_QUOTE",
        "account_context": "NO_AUTHORIZED_ACCOUNT_CONTEXT",
    }
    missing = candidate["local_disposition"]
    require(gaps["eligibility"] in missing["eligibility"]
            and all(code in missing["03_simulation"] for key, code in gaps.items() if key != "eligibility")
            and receipt["evidence"]["next_session_open_reference"]["execution_eligible"] is False,
            "ETF_OBSERVATION_DEPENDENCIES_CHANGED")
    return {
        "schema": "v12-etf-research-observation-receipt/1",
        "receipt_id": document([KIND, CANDIDATE["sha256"], receipt_ref["sha256"]])[1],
        "case_id": CASE_ID, "consumer": "02", "status": "ETF_RESEARCH_OBSERVATION_ACCEPTED",
        "scope": "post_receipt_read_only_etf_research", "symbol": "SPY", "security_id": SECURITY_ID,
        "listing_mic": LISTING_MIC, "currency": CURRENCY, "factor_id": score["factor_id"],
        "definition_version": score["definition_version"], "period_id": score["score_period"],
        "research_score": score["score"], "candidate_sha256": CANDIDATE["sha256"],
        "source_receipt_sha256": receipt_ref["sha256"], "source_score_sha256": score_ref["sha256"],
        "source_snapshot_received_at": timestamp(score["source_snapshot_received_at"]),
        "source_research_available_at": timestamp(receipt["recorded_at_utc"]),
        "candidate_available_at": timestamp(candidate["candidate_created_at_utc"]),
        "missing_evidence": gaps, "cohort_percentile": None, "decision_at": None,
        "analysis_target": None, "order_target": None, "execution_eligible": False, "order_authorization": False,
    }


def request(case_id, candidate_sha256, source_receipt_sha256, security_id, listing_mic, currency, as_of, now):
    require(case_id == CASE_ID, "ETF_OBSERVATION_UNKNOWN")
    require(candidate_sha256 == CANDIDATE["sha256"], "ETF_OBSERVATION_CANDIDATE_MISMATCH")
    require(security_id == SECURITY_ID, "ETF_OBSERVATION_SECURITY_MISMATCH")
    require(listing_mic == LISTING_MIC, "ETF_OBSERVATION_MARKET_MISMATCH")
    require(currency == CURRENCY, "ETF_OBSERVATION_CURRENCY_MISMATCH")
    body = bound_body()
    require(source_receipt_sha256 == body["source_receipt_sha256"], "ETF_OBSERVATION_RECEIPT_MISMATCH")
    require(instant(as_of) <= instant(now), "ETF_OBSERVATION_CUTOFF_IN_FUTURE")
    require(instant(as_of) >= instant(body["candidate_available_at"]), "ETF_OBSERVATION_NOT_YET_AVAILABLE")
    return body


def verify_stored(row, body, now):
    require({key: value for key, value in row.items() if key != "received_at"} == body
            and instant(body["candidate_available_at"]) <= instant(row["received_at"]) <= instant(now),
            "ETF_OBSERVATION_STORED_BINDING_MISMATCH")
    return row
