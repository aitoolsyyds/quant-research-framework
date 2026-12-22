"""Receive an approved local historical annotation in 02 and report the separate analysis gate."""
import argparse
from decimal import Decimal, DecimalException
import json
from pathlib import Path
import sys

from build_case import CASE_FILE, HERE, PROJECT, RESEARCH, digest, file_sha, p1

sys.path.insert(0, str(RESEARCH.parent / "portal"))
from history import PortalHistory
from performance import instant

CASE_SHA = "ce973f1e0783aa1e60e2b839bf9a7756579459391a31d936025ffa99d73d9f7e"
CONSUMER = "02"
KIND = "01_research_annotation"
REQUIRED_CONTEXT = {
    "historical_project_ingestion": "MISSING_HISTORICAL_PROJECT_INTAKE",
    "research_target_permission": "MISSING_ANALYSIS_PERMISSION",
    "security_eligibility": "MISSING_STRICT_HISTORICAL_ELIGIBILITY",
    "market_quote": "MISSING_AUTHORIZED_EXECUTABLE_QUOTE",
    "funded_snapshot": "MISSING_CONTEMPORANEOUS_FUNDS_AND_POSITIONS",
    "price_limit": "MISSING_CONTEMPORANEOUS_PRICE_LIMIT",
}


def verified_bundle(path=CASE_FILE):
    p1.require(file_sha(path) == CASE_SHA, "UNAPPROVED_RESEARCH_CASE_HASH")
    bundle = json.loads(path.read_bytes())
    card = bundle["card"]
    original = bundle["originating_02_research_target"]
    target_source = original["target_file"]
    target_path = PROJECT / target_source["path"]
    target = json.loads(target_path.read_bytes())
    p1.require(
        card["card_id"] == digest({key: value for key, value in card.items() if key != "card_id"})
        and card["publisher"] == "01" and card["purpose"] == "bounded_public_historical_research"
        and card["decision"] == "research_observation_only"
        and all(card[key] is None for key in ("valid_until", "buy_price_cap", "executable_quote_usd", "order_target"))
        and card["execution_eligible"] is False
        and bundle["license"]["permitted_scope"] == "existing_local_historical_research"
        and file_sha(target_path) == target_source["sha256"]
        and target["target_id"] == original["target_id"] == digest(target["target"])
        and instant(card["decision_at"]) == instant(original["original_decision_at"]) == instant(target["target"]["decision_at"])
        and len([r for r in target["target"]["positions"] if r["security_id"] == card["licensed_score_security_id"]
                 and r["rank"] == original["rank"] and r["score"] == original["score"]]) == 1,
        "CASE_ORIGINAL_02_BINDING_MISMATCH",
    )
    for entry in [bundle["license"], *[row["data"] for row in bundle["archival_evidence"]]]:
        p1.require(file_sha(PROJECT / entry["path"]) == entry["sha256"], "RESEARCH_SOURCE_CONTENT_MISMATCH")
    visible = []
    for row in bundle["archival_evidence"]:
        try:
            visible.append(p1.evidence_at([row], card["decision_at"], "historical_research"))
        except p1.Rejection as exc:
            if str(exc) != "EVIDENCE_UNAVAILABLE":
                raise
    p1.require(visible == card["evidence_ids"] and instant(card["decision_at"]) <
               instant(bundle["research_material_archived_at"]), "RESEARCH_HISTORICAL_CLOCK_MISMATCH")
    return bundle


def assess_analysis_dependencies(card, trusted_context):
    """Check only upstream-authenticated context. A ready result does not create an order."""
    missing = [code for key, code in REQUIRED_CONTEXT.items() if not trusted_context.get(key)]
    if missing:
        return missing
    cutoff = instant(card["decision_at"])
    try:
        ingestion, permission, eligibility, market, funds, price_limit = (
            trusted_context[k] for k in REQUIRED_CONTEXT
        )
        security, currency = (card[k] for k in ("instrument_id", "currency"))
        ticks = [market[key] for key in ("event_unix_ns", "provider_receive_unix_ns", "project_receive_unix_ns")]
        epoch = instant("1970-01-01T00:00:00Z")
        delta = cutoff - epoch
        decision_ns = ((delta.days * 86400 + delta.seconds) * 10**9 + delta.microseconds * 1000)
        snapshot_ordered = instant(funds["snapshot_at"]) <= instant(funds["recorded_at"]) <= cutoff
        effective = instant(permission["recorded_at"]) <= instant(permission["effective_at"]) <= cutoff
        bid, ask, cap = (Decimal(v) for v in (market["bid"], market["ask"], price_limit["buy_cap"]))
        budget, cash, reserved, fee = [Decimal(funds[key]) for key in
                                       ("budget", "settled_cash", "already_reserved", "fee_reserve")]
        max_age_ns = permission["quote_max_age_ns"]
        predicates = (
            (ingestion["card_id"] == card["card_id"]
             and instant(ingestion["received_at"]) <= cutoff, "HISTORICAL_PROJECT_INTAKE_NOT_AVAILABLE"),
            (permission["scope"] == "analytical_target_only" and permission["approved"] is True
             and permission["instrument_id"] == security
             and effective and cutoff < instant(permission["expires_at"]), "ANALYSIS_PERMISSION_INVALID"),
            (eligibility["instrument_id"] == security and eligibility["listing_mic"] == card["listing_mic"]
             and eligibility["eligible"] is True and instant(eligibility["recorded_at"]) <= cutoff
             and instant(eligibility["valid_from"]) <= cutoff < instant(eligibility["valid_until"]),
             "STRICT_HISTORICAL_ELIGIBILITY_INVALID"),
            (market["instrument_id"] == security and market["currency"] == currency
             and market["venue_mic"] in permission["allowed_quote_venues"] and market["entitlement_verified"] is True
             and market["state"] == "firm_two_sided" and market["bid_size"] > 0 and market["ask_size"] > 0
             and all(type(t) is int for t in ticks) and 0 < ticks[0] <= ticks[1] <= ticks[2] <= decision_ns
             and type(max_age_ns) is int and 0 <= decision_ns-ticks[0] <= max_age_ns
             and Decimal(0) < bid < ask, "MARKET_QUOTE_INADMISSIBLE_AT_DECISION"),
            (funds["account_id"] == permission["account_id"] and funds["policy_id"] == permission["policy_id"]
             and funds["currency"] == currency and snapshot_ordered and funds["positions_verified"] is True
             and funds["risk_limits_satisfied"] is True
             and min(budget, cash-reserved) >= ask+fee and reserved >= 0 and fee >= 0,
             "FUNDS_OR_POSITIONS_INADMISSIBLE_AT_DECISION"),
            (price_limit["instrument_id"] == security and price_limit["currency"] == currency
             and instant(price_limit["recorded_at"]) <= cutoff < instant(price_limit["expires_at"]) and ask <= cap,
             "PRICE_ABOVE_OR_OUTSIDE_APPROVED_LIMIT"),
        )
        return [code for valid, code in predicates if not valid]
    except (ValueError, TypeError, KeyError, DecimalException):
        return ["INVALID_ANALYSIS_BINDINGS"]


class ResearchReceipts(PortalHistory):
    def receive(self):
        bundle = verified_bundle()
        card = bundle["card"]
        original = bundle["originating_02_research_target"]
        blockers = assess_analysis_dependencies(card, bundle["verified_analysis_dependencies"])
        receipt_id = digest([CONSUMER, card["card_id"], original["target_id"], CASE_SHA])
        observation = {
            "schema": "v12-01-02-research-receipt/1", "receipt_id": receipt_id,
            "consumer": CONSUMER, "status": "RESEARCH_EVIDENCE_ACCEPTED", "scope": "historical_research_only",
            "research_attachment": "frozen_02_target_at_same_security_and_decision",
            "card_id": card["card_id"], "case_hash": CASE_SHA, "security_id": card["instrument_id"],
            "score_security_id": card["licensed_score_security_id"], "decision_at": card["decision_at"],
            "original_02_target_id": original["target_id"], "original_02_batch_id": original["batch_id"],
            "source_archived_at": bundle["research_material_archived_at"],
            "historical_project_ingestion_at": bundle["contemporaneous_project_ingestion"],
            "analysis_eligibility": {"status": "NO_ANALYSIS_TARGET" if blockers else "ANALYSIS_DEPENDENCIES_READY",
                                     "reasons": blockers},
            "decision_effect": "none", "score_effect": "none", "target_effect": "none", "training_use": "none",
            "analysis_target": None, "order_target": None, "order_authorization": False,
        }
        with self.transaction(write=True) as db:
            previous = self.read_record(db, KIND, receipt_id, required=False)
            if previous:
                p1.require(observation == {k: v for k, v in previous.items() if k != "received_at"},
                           "RESEARCH_RECEIPT_BINDING_CONFLICT")
                return previous
            now = self.now()
            p1.require(instant(now) >= instant(observation["source_archived_at"]), "RECEIPT_PRECEDES_LOCAL_ARCHIVE")
            return self.put(db, KIND, receipt_id, CONSUMER, {**observation, "received_at": now})

    def known(self, receipt_id, asof):
        if not self.path.is_file():
            return None
        with self.transaction() as db:
            receipt = self.read_record(db, KIND, receipt_id, required=False)
        if receipt and instant(receipt["received_at"]) <= instant(asof):
            return receipt
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("receive", "known"))
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--receipt-id")
    parser.add_argument("--known-as-of")
    args = parser.parse_args()
    path = args.db.resolve()
    if not path.is_relative_to(HERE) or path == HERE:
        parser.error("Choose an isolated SQLite file inside wave14")
    if args.mode == "known" and (not args.receipt_id or not args.known_as_of):
        parser.error("known requires --receipt-id and --known-as-of")
    store = ResearchReceipts(path)
    value = store.receive() if args.mode == "receive" else store.known(args.receipt_id, args.known_as_of)
    print(json.dumps(value, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
