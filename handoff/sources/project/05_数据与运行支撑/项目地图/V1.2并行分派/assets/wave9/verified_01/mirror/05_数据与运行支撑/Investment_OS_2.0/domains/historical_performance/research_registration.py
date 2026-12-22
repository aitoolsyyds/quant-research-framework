"""Register the reviewed historical 01 annotation against the original 02 research record."""
from hashlib import sha256
import json

from . import admitted
from performance import document, instant, require, timestamp


CASE_ID = "mara-mom12m-202105"
CASE = "05_数据与运行支撑/项目地图/V1.2并行分派/research/wave14/mara_case.json"
CASE_SHA = "ce973f1e0783aa1e60e2b839bf9a7756579459391a31d936025ffa99d73d9f7e"
KIND = "01_research_annotation"
RECEIPT_BODY_SHA = "69968fede75c84d1191d09f7d9e87b88083cf24c82cc319a0fdbe2469d9594dd"
AMTX_CASE_ID = "amtx-russell-reconstitution-short-term-202106"
CASE_BINDINGS = {
    CASE_ID: (CASE, CASE_SHA, RECEIPT_BODY_SHA),
    AMTX_CASE_ID: (
        "05_数据与运行支撑/项目地图/V1.2并行分派/research/wave17/amtx_managed_case.json",
        "4edcb7ad85bbf5d9927e9cc067561c7f424b5924f47a03472de7ee15e6fe62b3",
        "d0563007e6f1acee3629f7f1dc04339947fa68891c190c08c7901bc29a5a70ce",
    ),
}
ANALYSIS_BLOCKERS = (
    "MISSING_HISTORICAL_PROJECT_INTAKE",
    "MISSING_ANALYSIS_PERMISSION",
    "MISSING_STRICT_HISTORICAL_ELIGIBILITY",
    "MISSING_AUTHORIZED_EXECUTABLE_QUOTE",
    "MISSING_CONTEMPORANEOUS_FUNDS_AND_POSITIONS",
    "MISSING_CONTEMPORANEOUS_PRICE_LIMIT",
)


def checked_bytes(ref):
    path = (admitted.PROJECT / ref["path"]).resolve()
    require(path.is_relative_to(admitted.PROJECT), "RESEARCH_ARTIFACT_PATH_INVALID")
    data = path.read_bytes()
    require(sha256(data).hexdigest() == ref["sha256"], "RESEARCH_ARTIFACT_HASH_MISMATCH")
    return data


def project_packet_hash(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def verify_registration(case_id, card_id, target_id):
    require(case_id in CASE_BINDINGS, "RESEARCH_CASE_UNKNOWN")
    case_path, case_sha, _ = CASE_BINDINGS[case_id]
    case = json.loads(checked_bytes({"path": case_path, "sha256": case_sha}))
    require(case.get("case_id", CASE_ID) == case_id, "RESEARCH_CASE_BINDING_MISMATCH")
    card, original = case["card"], case["originating_02_research_target"]
    require(card_id == card["card_id"] == project_packet_hash({k: v for k, v in card.items() if k != "card_id"}),
            "RESEARCH_CARD_BINDING_MISMATCH")
    require(target_id == original["target_id"], "RESEARCH_TARGET_BINDING_MISMATCH")
    require(card["publisher"] == "01" and card["purpose"] == "bounded_public_historical_research"
            and card["decision"] == "research_observation_only" and card["execution_eligible"] is False
            and all(card[key] is None for key in ("valid_until", "buy_price_cap", "executable_quote_usd", "order_target"))
            and case["contemporaneous_project_ingestion"] is None and case["verified_analysis_dependencies"] == {}
            and case["license"]["permitted_scope"] == "existing_local_historical_research",
            "RESEARCH_ANNOTATION_SCOPE_INVALID")
    for artifact in case.get("bound_artifacts", ()):
        checked_bytes(artifact)
    envelope = json.loads(checked_bytes(original["target_file"]))
    target = envelope["target"]
    require(target_id == envelope["target_id"] == project_packet_hash(target)
            and target["publisher"] == "02" and target["scope"] == "historical_research_only"
            and original["batch_id"] == target["batch_id"]
            and instant(card["decision_at"]) == instant(original["original_decision_at"]) == instant(target["decision_at"])
            and instant(card["decision_at"]) < instant(case["research_material_archived_at"]),
            "RESEARCH_TARGET_BINDING_MISMATCH")
    selected = [item for item in target["positions"] if item["security_id"] == card["licensed_score_security_id"]]
    require(len(selected) == 1 and selected[0]["rank"] == original["rank"]
            and selected[0]["score"] == original["score"] and selected[0]["target_weight"] == original["original_weight"],
            "RESEARCH_SCORE_SECURITY_BINDING_MISMATCH")
    scores = json.loads(checked_bytes(original["score_receipts"]))
    score_rows = [item for item in scores if item["batch_id"] == target["batch_id"]]
    require(len(score_rows) == 1 and score_rows[0]["bindings"] == target["bindings"]
            and instant(score_rows[0]["decision_at"]) == instant(card["decision_at"]),
            "RESEARCH_SCORE_RECEIPT_BINDING_MISMATCH")
    checked_bytes(case["license"])
    visible = []
    for row in case["archival_evidence"]:
        evidence = row["data"]
        checked_bytes(evidence)
        available, effective, archived = (instant(evidence[key]) for key in
                                          ("available_at", "effective_at", "ingested_at"))
        published = evidence["published_at"]
        require((published is None or instant(published) <= available)
                and available <= archived == instant(case["research_material_archived_at"]),
                "RESEARCH_SOURCE_CLOCK_CONFLICT")
        if max(available, effective) <= instant(card["decision_at"]):
            visible.append(row["id"])
    require(visible == card["evidence_ids"], "RESEARCH_SOURCE_CLOCK_MISMATCH")
    body = {
        "schema": "v12-01-02-research-receipt/1", "receipt_id": document(["02", card_id, target_id, case_sha])[1],
        "case_id": case_id, "consumer": "02", "status": "RESEARCH_EVIDENCE_ACCEPTED",
        "scope": "historical_research_only", "research_attachment": "frozen_02_target_at_same_security_and_decision",
        "card_id": card_id, "case_hash": case_sha, "symbol": card["symbol"], "security_id": card["instrument_id"],
        "score_security_id": card["licensed_score_security_id"], "decision_at": card["decision_at"],
        "original_02_target_id": target_id, "original_02_batch_id": original["batch_id"],
        "original_02_rank": original["rank"], "source_archived_at": case["research_material_archived_at"],
        "historical_project_ingestion_at": None,
        "analysis_eligibility": {
            "status": "NO_ANALYSIS_TARGET",
            "reasons": [*ANALYSIS_BLOCKERS, *case.get("case_analysis_blockers", ())],
        },
        "decision_effect": "none", "score_effect": "none", "target_effect": "none", "training_use": "none",
        "analysis_target": None, "order_target": None, "order_authorization": False,
    }
    if "public_evidence_status" in case:
        body["public_evidence_status"] = case["public_evidence_status"]
    return body


def verify_receipt(receipt):
    # This seal authenticates the exact research binding without reopening evidence on read.
    body = {key: value for key, value in receipt.items() if key != "received_at"}
    binding = CASE_BINDINGS.get(receipt.get("case_id"))
    require(binding is not None and document(body)[1] == binding[2]
            and timestamp(receipt["received_at"]) == receipt["received_at"]
            and instant(receipt["source_archived_at"]) <= instant(receipt["received_at"]),
            "RESEARCH_RECEIPT_BINDING_INVALID")
    return receipt
