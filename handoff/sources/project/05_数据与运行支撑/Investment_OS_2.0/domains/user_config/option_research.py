"""Admit a sealed cash-option packet only with reviewed source and native user authority."""
from hashlib import sha256
import json
from pathlib import Path

from . import replay
from historical_cash_option import ASSET, MATCHING, MODEL


KEY = "cash_option"
SCOPE = "managed_cash_option_historical_paper_only"
CATALOG = Path(__file__).with_name("option_research_packets.json")
CATALOG_SHA256 = "2138f87db25bced3ca3e3c7b1acb98756fb6d689f2f710a63342fec15fd4404b"
SOURCE_CLASS = "verified_historical_project_archive"
SOURCES = ("contract", "target", "quote", "settlement", "posting")
TARGET_RECORD = "managed_cash_option_target"
require, document, utc = replay.require, replay.document, replay.engine.utc


def unique_fields(items):
    result = dict(items)
    require(len(items) == len(result), "OPTION_DUPLICATE_JSON_FIELD")
    return result


def parsed(raw):
    value = json.loads(raw, object_pairs_hook=unique_fields)
    require(isinstance(value, dict), "OPTION_JSON_OBJECT_REQUIRED")
    return value


def identified(value):
    return isinstance(value, str) and bool(value.strip())


def sealed(ref, purpose):
    require(isinstance(ref, dict) and identified(ref.get("path")) and identified(ref.get("sha256")),
            "OPTION_SEALED_EVIDENCE_REF_MISSING", evidence_kind=purpose)
    path = (replay.PROJECT / ref["path"]).resolve()
    require(path.is_relative_to(replay.PROJECT), "OPTION_EVIDENCE_OUTSIDE_PROJECT", evidence_kind=purpose)
    require(path.is_file(), "OPTION_SEALED_EVIDENCE_MISSING", evidence_kind=purpose)
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "OPTION_SEALED_EVIDENCE_CHANGED", evidence_kind=purpose)
    return raw


def registry_row(digest, archived_source_gaps=None):
    raw = CATALOG.read_bytes()
    require(sha256(raw).hexdigest() == CATALOG_SHA256, "OPTION_APPROVAL_CATALOG_HASH_MISMATCH")
    catalog = parsed(raw)
    require(catalog["schema"] == "03.managed_cash_option_registry.v1", "OPTION_APPROVAL_CATALOG_INVALID")
    row = catalog["packets"].get(digest)
    require(row is not None, "OPTION_HISTORICAL_PACKET_NOT_APPROVED", packet_sha256=digest,
            archived_source_gaps=archived_source_gaps or {},
            required=["approved_catalog_entry", "native_user_strategy_approval", "active_cash_option_risk_policy",
                      "reviewed_02_target_and_historical_project_receipt", "quote_availability_and_project_receipt",
                      "official_set_publication_and_project_receipt", "documented_cash_posting_cut"])
    require(row["packet"]["sha256"] == digest, "OPTION_APPROVAL_PACKET_ID_MISMATCH")
    return row


def native_text(event, role, content_type):
    message = event.get("payload", {})
    require(event.get("type") == "response_item" and message.get("type") == "message"
            and message.get("role") == role, "OPTION_NATIVE_APPROVAL_MESSAGE_REQUIRED")
    return "\n".join(item["text"] for item in message.get("content", []) if item.get("type") == content_type)


def authority(row, when, *, scope=SCOPE, label="现金结算期权"):
    review = parsed(sealed(row.get("review"), "controller_review"))
    approval = parsed(sealed(row.get("approval"), "strategy_approval"))
    terms = approval["terms"]
    archive = parsed(sealed(approval.get("native_chat"), "native_user_approval"))
    presentation, decision = archive["presentation"], archive["decision"]
    canonical_terms, token = document(terms)
    shown = native_text(presentation, "assistant", "output_text").splitlines()
    require(archive.get("source_class") == SOURCE_CLASS and identified(archive.get("session_id"))
            and f"{label}历史模拟审批 {token}" in shown and canonical_terms in shown
            and native_text(decision, "user", "input_text").strip() == f"批准{label}历史模拟 {token}",
            "OPTION_EXACT_NATIVE_USER_APPROVAL_REQUIRED")
    require(review.get("source_class") == SOURCE_CLASS and review.get("decision") == "accepted_for_managed_replay"
            and identified(review.get("review_id")) and review.get("scope") == scope
            and review.get("packet_sha256") == row["packet"]["sha256"]
            and review.get("evidence_sha256") == row["evidence"]["sha256"], "OPTION_CONTROLLER_REVIEW_REQUIRED")
    require(terms.get("scope") == scope and terms.get("live_order_authority") is False
            and terms.get("packet_sha256") == row["packet"]["sha256"]
            and terms.get("evidence_sha256") == row["evidence"]["sha256"]
            and terms.get("review_sha256") == row["review"]["sha256"],
            "OPTION_APPROVAL_SCOPE_OR_SOURCE_BINDING_INVALID")
    require(utc(review["reviewed_at"]) <= utc(presentation["timestamp"]) < utc(decision["timestamp"])
            <= utc(terms["effective_at"]) <= utc(when) < utc(terms["expires_at"]),
            "OPTION_APPROVAL_NOT_EFFECTIVE")
    return review, terms, archive["session_id"]


def source_records(bundle, *, schema="03.managed_cash_option_evidence.v1", kinds=SOURCES):
    require(bundle.get("schema") == schema
            and bundle.get("source_class") == SOURCE_CLASS, "OPTION_REVIEWED_HISTORICAL_EVIDENCE_REQUIRED")
    records = {}
    for kind in kinds:
        entry = bundle.get(kind, {})
        source = parsed(sealed(entry.get("source"), kind))
        intake = parsed(sealed(entry.get("intake"), kind + "_project_intake"))
        require(intake.get("kind") == "historical_project_intake" and intake.get("source_class") == SOURCE_CLASS
                and intake.get("evidence_kind") == kind and intake.get("source_sha256") == entry["source"]["sha256"]
                and identified(intake.get("receipt_id")) and identified(intake.get("received_at")),
                "OPTION_HISTORICAL_PROJECT_INTAKE_REQUIRED", evidence_kind=kind)
        records[kind] = source
        records[kind + "_received_at"] = utc(intake["received_at"]).isoformat()
    return records


def historical_cut(packet):
    evidence = packet["option_evidence"]
    return max(utc(evidence[kind + "_received_at"]) for kind in SOURCES)


def archived_source_gaps(packet):
    """Report the fields absent from the existing research summaries without using them for admission."""
    cases = packet.get("cases")
    if not isinstance(cases, dict):
        return {}
    gaps = {}
    for case in cases.values():
        if not isinstance(case, dict) or case.get("settlement_type") != "cash_standard_am_set":
            continue
        quote, settlement = case.get("quote") or {}, case.get("cash_settlement_reference") or {}
        gaps[case["instrument_id"]] = [
            name for name, witness in (
                ("quote_source_first_available_at", quote.get("source_first_available_at")),
                ("quote_historical_project_received_at", quote.get("historical_project_received_at_utc")),
                ("official_set_first_published_at", settlement.get("historical_publication_at_utc")),
                ("official_set_historical_project_received_at", settlement.get("historical_project_ingested_at_utc")),
                ("cash_posting_checkpoint_with_receipt", case.get("cash_posting_receipt")),
            ) if not witness
        ]
    return gaps


def approved_packet(raw, digest, when):
    packet = parsed(raw)
    config = packet.get("config", {})
    require(isinstance(config, dict), "OPTION_PACKET_CONFIG_REQUIRED")
    require(config.get("settlement_type") != "physical_etf_shares", "PHYSICAL_OPTION_CANNOT_CASH_SETTLE")
    row = registry_row(digest, archived_source_gaps(packet))
    require(sealed(row["packet"], "packet") == raw, "OPTION_APPROVED_PACKET_CHANGED")
    require(packet.get("schema") == "03.managed_cash_option_packet.v1"
            and set(packet) == {"schema", "config", "evidence_sha256"}
            and set(config) == {"scope", "asset_class", "model_basis", "currency", "strategy_id", "account_id",
                                "matching", "entry_fee_per_contract_usd"}
            and config["scope"] == replay.engine.SCOPE and config["asset_class"] == ASSET
            and config["model_basis"] == MODEL and config["currency"] == "USD"
            and config["account_id"] == replay.ACCOUNT and identified(config["strategy_id"])
            and config["matching"] == MATCHING and packet["evidence_sha256"] == row["evidence"]["sha256"],
            "OPTION_PACKET_IDENTITY_OR_EVIDENCE_BINDING_INVALID")
    fee = replay.engine.decimal(config["entry_fee_per_contract_usd"])
    require(fee == replay.engine.dollars(fee), "OPTION_FEE_MUST_BE_USD_CENTS")
    review, terms, session = authority(row, when)
    records = source_records(parsed(sealed(row["evidence"], "evidence_manifest")))
    require(config["strategy_id"] == terms["historical_experiment_id"], "OPTION_APPROVED_STRATEGY_MISMATCH")
    evidence = {**packet, "option_evidence": records}
    from historical_cash_option import payload

    payload(evidence)
    require(utc(records["contract"]["source_available_at"]) <= utc(records["contract_received_at"])
            <= utc(records["target"]["target"]["decision_at"]), "OPTION_CONTRACT_WAS_NOT_KNOWN_AT_DECISION")
    require(utc(records["posting"]["source_available_at"]) <= utc(records["posting_received_at"]),
            "OPTION_POSTING_SOURCE_WAS_NOT_AVAILABLE_AT_RECEIPT")
    cutoff = max(historical_cut(evidence), utc(records["posting"]["modeled_posting_at"]))
    require(cutoff < utc(review["reviewed_at"]), "OPTION_REVIEW_PRECEDES_COMPLETE_HISTORICAL_WINDOW")
    provenance = {"scope": replay.engine.SCOPE, "purpose": SCOPE, "policy_scope": KEY,
                  "source_class": SOURCE_CLASS, "packet_sha256": digest,
                  "historical_experiment_id": config["strategy_id"], "approved_policy_id": terms["policy_id"],
                  "approved_policy_sha256": terms["policy_sha256"], "approved_capital_limit": terms["capital_limit_usd"],
                  "native_approval_session": session, "controller_review_id": review["review_id"],
                  "target_id": records["target"]["target_id"], "sealed": row}
    return evidence, provenance


def bind_policy(policy, provenance, capital):
    require(policy["config_id"] == provenance["approved_policy_id"]
            and document(policy)[1] == provenance["approved_policy_sha256"], "OPTION_APPROVED_POLICY_VERSION_MISMATCH")
    require(capital <= replay.engine.decimal(provenance["approved_capital_limit"]), "OPTION_APPROVED_CAPITAL_EXCEEDED")
    quantity = replay.engine.decimal(policy["max_order_qty"])
    require(quantity == quantity.to_integral_value(), "OPTION_POLICY_ORDER_LIMIT_REQUIRES_WHOLE_CONTRACTS")


def recheck_authority(provenance, when):
    row = registry_row(provenance["packet_sha256"])
    require(row == provenance["sealed"], "OPTION_APPROVAL_VERSION_CHANGED")
    _, current = approved_packet(sealed(row["packet"], "packet"), provenance["packet_sha256"], when)
    require(current == provenance, "OPTION_APPROVAL_VERSION_CHANGED")
