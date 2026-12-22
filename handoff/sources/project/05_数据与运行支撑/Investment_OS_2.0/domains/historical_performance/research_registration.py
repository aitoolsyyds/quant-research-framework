"""Register the reviewed historical 01 annotation against the original 02 research record."""
from email.utils import parsedate_to_datetime
from hashlib import sha256
import json

from domains.control.storage import read_project_file
from . import admitted
from performance import document, instant, require, timestamp


CASE_ID = "mara-mom12m-202105"
CASE = "05_数据与运行支撑/项目地图/V1.2并行分派/research/wave14/mara_case.json"
CASE_SHA = "ce973f1e0783aa1e60e2b839bf9a7756579459391a31d936025ffa99d73d9f7e"
KIND = "01_research_annotation"
RECEIPT_BODY_SHA = "69968fede75c84d1191d09f7d9e87b88083cf24c82cc319a0fdbe2469d9594dd"
AMTX_CASE_ID = "amtx-russell-reconstitution-short-term-202106"
AMTX_FINAL_CASE_ID = "amtx-russell-final-membership-supplement-202106-v2"
BRPA_CASE_ID = "brpa-charter-extension-202104"
CASE_BINDINGS = {
    CASE_ID: (CASE, CASE_SHA, RECEIPT_BODY_SHA),
    AMTX_CASE_ID: (
        "05_数据与运行支撑/项目地图/V1.2并行分派/research/wave17/amtx_managed_case.json",
        "4edcb7ad85bbf5d9927e9cc067561c7f424b5924f47a03472de7ee15e6fe62b3",
        "d0563007e6f1acee3629f7f1dc04339947fa68891c190c08c7901bc29a5a70ce",
    ),
    AMTX_FINAL_CASE_ID: (
        "05_数据与运行支撑/项目地图/V1.2并行分派/research/wave27/amtx_final_membership_registration.json",
        "db3ecac08440525f40bd32001575dada342fb1c14a48b5f675e182d53e8a08b0",
        "81424550688cae2dfae9d314d082b3a403df3739a45fb2607c11dca5130a2659",
    ),
    BRPA_CASE_ID: (
        "05_数据与运行支撑/项目地图/V1.2并行分派/selection/brpa_research_receipt_exact_candidate/BRPA_RESEARCH_CASE.json",
        "99455cf6ea84790db799147e2eec448261c11431570941650c689d8a0d41e7ad",
        "6c00ced11de9cc68aa87886b18b60dae739247c3a39b75f7efd3a70d24c57af5",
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
    data = read_project_file(ref["path"], "RESEARCH_ARTIFACT_PATH_INVALID")
    require(sha256(data).hexdigest() == ref["sha256"], "RESEARCH_ARTIFACT_HASH_MISMATCH")
    return data


def project_packet_hash(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def verify_amtx_final(case, case_sha, card_id, target_id):
    parent_ref = case["parent"]
    require(case["schema"] == "V1.2.01.amtx_research_supplement.v1" and case["case_id"] == AMTX_FINAL_CASE_ID
            and parent_ref["case_id"] == AMTX_CASE_ID and target_id == parent_ref["original_02_target_id"],
            "RESEARCH_SUPPLEMENT_PARENT_BINDING_MISMATCH")
    parent = verify_registration(AMTX_CASE_ID, parent_ref["card_id"], target_id)
    require(all(parent[key] == value for key, value in parent_ref.items()), "RESEARCH_SUPPLEMENT_PARENT_BINDING_MISMATCH")

    card = case["card"]
    wave26 = json.loads(checked_bytes(case["wave26_verified_supplement"]))
    version_fields = {"research_version", "supplements_case_id", "registration_prepared_at"}
    require(card_id == card["card_id"] == project_packet_hash({k: v for k, v in card.items() if k != "card_id"})
            and {k: v for k, v in card.items() if k not in version_fields | {"card_id"}}
            == {k: v for k, v in wave26["card"].items() if k != "card_id"}
            and card["research_version"] == 2 and card["supplements_case_id"] == AMTX_CASE_ID
            and card["parent_card_id"] == parent["card_id"] and card["decision_at"] == parent["decision_at"]
            and card["licensed_score_security_id"] == parent["score_security_id"]
            and card["decision"] == "research_observation_only" and card["execution_eligible"] is False
            and card["registration_prepared_at"] == case["prepared_at"]
            and all(card[k] is None for k in ("valid_until", "buy_price_cap", "executable_quote_usd", "order_target")),
            "RESEARCH_CARD_BINDING_MISMATCH")

    pdf = case["pdf"]
    archive = case["expected_final_membership"]
    headers = json.loads(checked_bytes(case["archive_headers"]))
    capture = json.loads(checked_bytes(case["capture_receipt"]))["ftse_final_web_archive.pdf"]
    public = wave26["source_evidence"]
    require(checked_bytes(pdf).startswith(b"%PDF-")
            and archive["index"] == "Russell 3000" and archive["symbol"] == parent["symbol"] == "AMTX"
            and archive["origin_url"] == "https://content.ftserussell.com/sites/default/files/ru3000_membershiplist_20210628.pdf"
            and headers["status"] == capture["http_status"] == 200 and capture["saved"] is True
            and headers["resolved_url"] == capture["resolved_url"] == public["full_archive_url"]
            and headers["resolved_url"].endswith("id_/" + archive["origin_url"])
            and pdf["sha256"] == headers["content_sha256"] == capture["sha256"]
            == public["membership_pdf_sha256"] == card["source_final_membership_sha256"]
            and public["membership_row"] == "AEMETIS AMTX" and public["final_russell_3000_membership"] is True
            and card["final_issuer_index_membership_at_cutoff"] is True
            and public["historical_project_received_at"] is None and public["passive_flow_at_decision"] is None,
            "RESEARCH_SUPPLEMENT_FINAL_SOURCE_MISMATCH")
    available = instant(archive["archive_at_utc"])
    effective = instant(archive["effective_at_utc"])
    archived = instant(archive["project_archived_at"])
    prepared = instant(case["prepared_at"])
    require(available == parsedate_to_datetime(headers["memento_datetime"]) == instant(public["available_by_external_archive_at"])
            and effective == instant(public["effective_at"])
            and archived == instant(capture["observed_at"]) == instant(public["actual_project_archival_at"])
            and available < effective <= instant(parent["decision_at"]) < archived
            <= instant(headers["observed_at"]) <= instant(card["evidence_recorded_at"]) <= prepared,
            "RESEARCH_SUPPLEMENT_SOURCE_CLOCK_MISMATCH")
    old_reasons = parent["analysis_eligibility"]["reasons"]
    filled = "MISSING_FINAL_ISSUER_INDEX_EVENT"
    require(old_reasons.count(filled) == 1 and "MISSING_ATTRIBUTABLE_FLOW_EVIDENCE" in old_reasons,
            "RESEARCH_SUPPLEMENT_PARENT_BLOCKERS_MISMATCH")
    return {
        **parent,
        "receipt_id": document(["02", card_id, target_id, case_sha])[1],
        "case_id": AMTX_FINAL_CASE_ID, "card_id": card_id, "case_hash": case_sha,
        "source_archived_at": timestamp(archive["project_archived_at"]),
        "supplement_prepared_at": timestamp(case["prepared_at"]),
        "research_version": 2, "supplements_case_id": AMTX_CASE_ID,
        "supplements_card_id": parent["card_id"], "supplements_receipt_id": parent["receipt_id"],
        "analysis_eligibility": {"status": "NO_ANALYSIS_TARGET", "reasons": [reason for reason in old_reasons if reason != filled]},
        "public_evidence_status": {**parent["public_evidence_status"], "final_issuer_index_membership_at_cutoff": True},
        "final_index_evidence": {
            "index": archive["index"], "symbol": archive["symbol"], "pdf_sha256": pdf["sha256"],
            "external_archive_at": timestamp(archive["archive_at_utc"]), "effective_at": timestamp(archive["effective_at_utc"]),
            "project_archived_at": timestamp(archive["project_archived_at"]), "archive_url": headers["resolved_url"],
            "historical_project_received_at": None, "attributable_flow": None,
        },
    }


def brpa_score_identity(case, card):
    identity = case["identity"]
    original_card = json.loads(checked_bytes(identity["native_card"]))["card"]
    report = json.loads(checked_bytes(identity["historical_replay"]))
    reviewed = report["original_01"]
    proof, = reviewed["public_evidence"]
    score = report["original_02_factor_target"]
    require(case["schema"] == "V1.2.01.brpa_exact_research_annotation.v1"
            and case["case_id"] == BRPA_CASE_ID
            and case["license"]["executable_market_data_entitlement"] is None
            and case["license"]["production_use"] is None
            and card == original_card == reviewed["card"]
            and "licensed_score_security_id" not in card
            and card["instrument_id"] == proof["permanent_security_id"] == "SEC-CIK:0001719406:COMMON"
            and card["symbol"] == proof["symbol"] == "BRPA"
            and identity["same_security"] == reviewed["score_id"] == proof["security_id"]
            == score["seat"]["security_id"] == "SHARADAR:121393"
            and identity["cusip"] == proof["old_cusip"] == "089482103"
            and identity["listing_mic"] == proof["listing_mic"] == "XNAS"
            and instant(case["research_material_archived_at"]) == instant(reviewed["later_archive_clock"])
            and case["originating_02_research_target"]["target_id"] == score["target_id"],
            "BRPA_EXACT_01_02_COMMON_SECURITY_BINDING_MISMATCH")
    return identity["same_security"]


def verify_registration(case_id, card_id, target_id):
    require(case_id in CASE_BINDINGS, "RESEARCH_CASE_UNKNOWN")
    case_path, case_sha, _ = CASE_BINDINGS[case_id]
    case = json.loads(checked_bytes({"path": case_path, "sha256": case_sha}))
    if case_id == AMTX_FINAL_CASE_ID:
        return verify_amtx_final(case, case_sha, card_id, target_id)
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
    score_security_id = brpa_score_identity(case, card) if case_id == BRPA_CASE_ID else card["licensed_score_security_id"]
    selected = [item for item in target["positions"] if item["security_id"] == score_security_id]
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
        "score_security_id": score_security_id, "decision_at": card["decision_at"],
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
    if receipt.get("case_id") == AMTX_FINAL_CASE_ID:
        require(instant(receipt["supplement_prepared_at"]) <= instant(receipt["received_at"]),
                "RESEARCH_RECEIPT_BINDING_INVALID")
    return receipt


def verify_supplement_parent(supplement, parent):
    require(parent is not None, "RESEARCH_SUPPLEMENT_PARENT_NOT_RECEIVED")
    verified = verify_receipt(parent)
    require(verified["receipt_id"] == supplement["supplements_receipt_id"]
            and verified["case_id"] == supplement["supplements_case_id"]
            and verified["card_id"] == supplement["supplements_card_id"]
            and verified["original_02_target_id"] == supplement["original_02_target_id"]
            and instant(verified["received_at"]) < instant(supplement["received_at"]),
            "RESEARCH_SUPPLEMENT_PARENT_BINDING_MISMATCH")
