"""Admit one independently reviewed physical-expiry replay through the managed 03 book."""

from hashlib import sha256
from pathlib import Path

from . import replay
from .option_research import SOURCE_CLASS, authority, bind_policy, identified, parsed, require, sealed, source_records, utc
from historical_physical_option import ASSET, MATCHING, MODEL, payload


KEY = "physical_option"
SCOPE = "managed_physical_option_historical_paper_only"
LABEL = "实物结算期权"
CATALOG = Path(__file__).with_name("physical_research_packets.json")
CATALOG_SHA256 = "f25ec3fabd62d975734ab3cd5443858e89e19057161ad04fcba77d7dd4a6dd12"
COMMON_SOURCES = ("contract", "target", "quote", "disposition")
DELIVERY_SOURCES = ("share_delivery", "cash_delivery", "underlying_mark")


def registry_row(digest):
    raw = CATALOG.read_bytes()
    require(sha256(raw).hexdigest() == CATALOG_SHA256, "PHYSICAL_OPTION_APPROVAL_CATALOG_HASH_MISMATCH")
    catalog = parsed(raw)
    require(catalog["schema"] == "03.managed_physical_option_registry.v1",
            "PHYSICAL_OPTION_APPROVAL_CATALOG_INVALID")
    row = catalog["packets"].get(digest)
    require(row is not None, "PHYSICAL_OPTION_HISTORICAL_PACKET_NOT_APPROVED", packet_sha256=digest,
            required=["reviewed_contract_and_02_target", "quote_and_historical_project_receipts",
                      "same_account_terminal_disposition", "both_settled_delivery_legs_and_mark_if_exercised",
                      "native_user_strategy_approval", "active_physical_option_risk_policy"])
    require(row["packet"]["sha256"] == digest, "PHYSICAL_OPTION_APPROVAL_PACKET_ID_MISMATCH")
    return row


def approved_packet(raw, digest, when):
    packet = parsed(raw)
    row = registry_row(digest)
    require(sealed(row["packet"], "physical_option_packet") == raw, "PHYSICAL_OPTION_APPROVED_PACKET_CHANGED")
    config = packet["config"]
    require(packet.get("schema") == "03.managed_physical_option_packet.v1"
            and packet.keys() == {"schema", "config", "evidence_sha256"}
            and config.keys() == {"scope", "asset_class", "model_basis", "currency", "strategy_id", "account_id",
                                  "matching", "entry_fee_per_contract_usd", "evidence_account_id"}
            and config["scope"] == replay.engine.SCOPE and config["asset_class"] == ASSET
            and config["model_basis"] == MODEL and config["currency"] == "USD"
            and config["account_id"] == replay.ACCOUNT and identified(config["strategy_id"])
            and identified(config["evidence_account_id"]) and config["matching"] == MATCHING
            and packet["evidence_sha256"] == row["evidence"]["sha256"],
            "PHYSICAL_OPTION_PACKET_IDENTITY_OR_EVIDENCE_BINDING_INVALID")
    fee = replay.engine.decimal(config["entry_fee_per_contract_usd"])
    require(fee == replay.engine.dollars(fee), "PHYSICAL_OPTION_FEE_MUST_BE_USD_CENTS")
    review, terms, session = authority(row, when, scope=SCOPE, label=LABEL)
    require(config["strategy_id"] == terms["historical_experiment_id"]
            and config["evidence_account_id"] == terms["evidence_account_id"],
            "PHYSICAL_OPTION_APPROVED_STRATEGY_OR_ACCOUNT_MISMATCH")
    manifest = parsed(sealed(row["evidence"], "physical_option_evidence"))
    schema = "03.managed_physical_option_evidence.v1"
    header = {"schema", "source_class"}
    actual_kinds = set(manifest) - header
    require(actual_kinds in (set(COMMON_SOURCES), set(COMMON_SOURCES + DELIVERY_SOURCES)),
            "PHYSICAL_OPTION_EVIDENCE_SET_INCOMPLETE")
    kinds = COMMON_SOURCES + DELIVERY_SOURCES if len(actual_kinds) > len(COMMON_SOURCES) else COMMON_SOURCES
    records = source_records(manifest, schema=schema, kinds=kinds)
    # Physical confirmations use the same project receipt contract as cash evidence.
    require(manifest["source_class"] == SOURCE_CLASS, "PHYSICAL_OPTION_PROJECT_ARCHIVE_REQUIRED")
    evidence = {**packet, "option_evidence": records}
    _, _, _, _, _, _, terminal_at = payload(evidence)
    require(terminal_at < utc(review["reviewed_at"]), "PHYSICAL_OPTION_REVIEW_PRECEDES_TERMINAL_EVENT")
    provenance = {"scope": replay.engine.SCOPE, "purpose": SCOPE, "policy_scope": KEY,
                  "source_class": SOURCE_CLASS, "packet_sha256": digest,
                  "historical_experiment_id": config["strategy_id"], "approved_policy_id": terms["policy_id"],
                  "approved_policy_sha256": terms["policy_sha256"], "approved_capital_limit": terms["capital_limit_usd"],
                  "native_approval_session": session, "controller_review_id": review["review_id"],
                  "target_id": records["target"]["target_id"], "sealed": row}
    return evidence, provenance


def recheck_authority(provenance, when):
    row = registry_row(provenance["packet_sha256"])
    require(row == provenance["sealed"], "PHYSICAL_OPTION_APPROVAL_VERSION_CHANGED")
    _, current = approved_packet(sealed(row["packet"], "physical_option_packet"), provenance["packet_sha256"], when)
    require(current == provenance, "PHYSICAL_OPTION_APPROVAL_VERSION_CHANGED")
