"""Candidate 02 interface for a separately admitted, historically received 01 card."""
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re


# Review-owned pins. A submitted card/hash/CLI argument cannot add an admission.
HISTORICAL_ADMISSIONS = {}
QUALIFICATION = "01_qualified_historical_analysis"
TARGET_SCOPE = "historical_judgment_analysis_only"
SECURITY = re.compile(r"SHARADAR:[1-9][0-9]*")
DIGEST = re.compile(r"[a-f0-9]{64}")
UTC = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(?:Z|\+00:00)", re.ASCII)
MICROSECOND_UTC = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)")
NUMBER = re.compile(r"(?:0|[1-9][0-9]*)(?:\.\d{1,12})?")


def ensure(valid, reason):
    if not valid:
        raise ValueError(reason)


def object_hash(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True, order=True)
class UtcInstant:
    second: datetime
    nanosecond: int

    def isoformat(self):
        microsecond, remainder = divmod(self.nanosecond, 1000)
        if not remainder:
            return self.second.replace(microsecond=microsecond).isoformat()
        utc_second = self.second.replace(tzinfo=None).isoformat()
        return f"{utc_second}.{self.nanosecond:09d}+00:00"


def clock(value):
    match = UTC.fullmatch(value) if isinstance(value, str) else None
    ensure(match is not None, "UTC_CLOCK_REQUIRED")
    second, fraction = match.groups()
    try:
        base = datetime.fromisoformat(second + "+00:00")
    except ValueError as error:
        raise ValueError("UTC_CLOCK_INVALID") from error
    return UtcInstant(base, int((fraction or "").ljust(9, "0")))


def microsecond_clock(value):
    """Keep the existing managed publisher clock until its protocol supports nanoseconds."""
    ensure(isinstance(value, str) and MICROSECOND_UTC.fullmatch(value), "UTC_CLOCK_REQUIRED")
    try:
        return datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError("UTC_CLOCK_INVALID") from error


def decimal(value, reason, *, zero=False):
    ensure(isinstance(value, str) and len(value) <= 30 and NUMBER.fullmatch(value), reason)
    result = Decimal(value)
    ensure(zero or result > 0, reason)
    return result


def artifact(root, ref):
    path = (root / ref["path"]).resolve()
    ensure(path.is_relative_to(root.resolve()), "ARTIFACT_OUTSIDE_PROJECT")
    raw = path.read_bytes()
    ensure(sha256(raw).hexdigest() == ref["sha256"], "ARTIFACT_HASH_MISMATCH")
    return json.loads(raw)


def verify_card(card):
    ensure(isinstance(card, dict), "INVALID_CARD_ENVELOPE")
    body = {k: v for k, v in card.items() if k != "card_id"}
    ensure(card.get("card_id") == object_hash(body), "BAD_CARD_HASH")
    ensure(card.get("publisher") == "01" and card.get("purpose") == QUALIFICATION
           and card.get("decision") == "candidate" and card.get("analysis_eligible") is True
           and card.get("order_authorization") is False, "ANNOTATION_OR_UNQUALIFIED_CARD")
    ensure(card.get("path") in ("value", "short_term"), "UNKNOWN_RESEARCH_PATH")
    security = card.get("security_id")
    instrument = card.get("instrument_id")
    ensure(isinstance(security, str) and SECURITY.fullmatch(security)
           and isinstance(instrument, str) and bool(instrument.strip())
           and card.get("security_class") == "common_stock"
           and card.get("listing_mic") == "XNAS" and card.get("currency") == "USD",
           "PERMANENT_COMMON_SECURITY_REQUIRED")


def observed_by(row, cutoff, reason):
    observed, distributed, received = (clock(row[key]) for key in
                                       ("observed_at", "available_at", "project_received_at"))
    ensure(observed <= distributed <= received <= cutoff, reason)
    return observed, received


def intersects(row, card, keys):
    return all(row[key] == card[key] for key in keys)


def latest_visible_card(journal, card, decision):
    read_clock = microsecond_clock if isinstance(decision, datetime) else clock
    family = ("series_id", "security_id", "strategy_id", "path")
    ensure(intersects(journal, card, family) and read_clock(journal["complete_through"]) >= decision,
           "CARD_JOURNAL_SCOPE_OR_COVERAGE")
    previous = None
    previous_clock = None
    seen = set()
    active = None
    scheduled = []
    for version, event in enumerate(journal["events"], 1):
        event_id = event["card_id"]
        ensure(isinstance(event_id, str) and DIGEST.fullmatch(event_id) and event_id not in seen
               and type(event["version"]) is int and event["version"] == version
               and event["supersedes_card_id"] == previous and event["state"] in ("candidate", "withdrawn"),
               "BROKEN_CARD_VERSION_CHAIN")
        effective, published, received = (read_clock(event[key]) for key in
                                           ("effective_at", "available_at", "project_received_at"))
        ensure(published <= received and (previous_clock is None
               or effective >= previous_clock[0] and received >= previous_clock[1]), "CARD_VERSION_CLOCK_CONFLICT")
        previous, previous_clock = event_id, (effective, received)
        seen.add(event_id)
        if max(effective, received) <= decision:
            active = event
        elif received <= decision < effective:
            scheduled.append(effective)
    ensure(active is not None and active["state"] == "candidate" and active["card_id"] == card["card_id"]
           and type(card["version"]) is int and active["version"] == card["version"]
           and active["supersedes_card_id"] == card["supersedes_card_id"]
           and read_clock(active["effective_at"]) == read_clock(card["effective_at"])
           and read_clock(active["project_received_at"]) == read_clock(card["project_received_at"]),
           "CARD_NOT_CURRENT_AT_DECISION")
    return min(scheduled, default=read_clock(card["valid_until"]))


def validated_inputs(card, admission, quote):
    decision = clock(card["decision_at"])
    ensure(clock(card["effective_at"]) <= decision and clock(card["project_received_at"]) <= decision,
           "CARD_RECEIVED_AFTER_DECISION")
    supersession_cutoff = latest_visible_card(admission["card_journal"], card, decision)
    keys = ("security_id", "security_class", "listing_mic", "currency")
    identity, eligibility = admission["identity"], admission["eligibility"]
    ensure(intersects(identity, card, (*keys, "instrument_id")) and identity["source_record_id"]
           and clock(identity["effective_from"]) <= decision < clock(identity["effective_until"]),
           "SECURITY_IDENTITY_MISMATCH")
    observed_by(identity, decision, "IDENTITY_NOT_KNOWN_BY_DECISION")
    ensure(intersects(eligibility, card, ("security_id", "strategy_id"))
           and eligibility["eligible"] is True and eligibility["source_record_id"]
           and clock(eligibility["effective_from"]) <= decision < clock(eligibility["effective_until"]),
           "HISTORICAL_ELIGIBILITY_UNPROVED")
    observed_by(eligibility, decision, "ELIGIBILITY_NOT_KNOWN_BY_DECISION")
    approval = admission["approval"]
    ensure(intersects(approval, card, ("security_id", "strategy_id", "currency"))
           and approval["scope"] == TARGET_SCOPE and approval["source_record_id"]
           and approval["order_authorization"] is False
           and clock(approval["effective_from"]) <= decision < clock(approval["effective_until"]),
           "ANALYSIS_PERMISSION_UNPROVED")
    observed_by(approval, decision, "ANALYSIS_PERMISSION_NOT_KNOWN_BY_DECISION")

    cap = decimal(card["buy_price_cap"], "INVALID_BUY_LIMIT")
    limit = admission["limit"]
    ensure(intersects(limit, card, ("security_id", "strategy_id", "currency"))
           and limit["card_id"] == card["card_id"] and limit["source_record_id"]
           and decimal(limit["buy_price_cap"], "INVALID_APPROVED_LIMIT") == cap,
           "LIMIT_APPROVAL_MISMATCH")
    observed_by(limit, decision, "LIMIT_NOT_KNOWN_BY_DECISION")
    funds = admission["funds_and_positions"]
    ensure(intersects(funds, card, ("security_id", "strategy_id", "currency"))
           and funds["account_id"] == approval["account_id"] and funds["source_record_id"]
           and clock(funds["snapshot_as_of"]) == decision, "HISTORICAL_ACCOUNT_SNAPSHOT_UNPROVED")
    observed_by(funds, decision, "HISTORICAL_ACCOUNT_SNAPSHOT_LATE")
    decimal(funds["nav"], "INVALID_HISTORICAL_NAV")
    decimal(funds["cash"], "INVALID_HISTORICAL_CASH", zero=True)
    decimal(funds["held_shares"], "INVALID_HISTORICAL_HOLDING", zero=True)

    ensure(intersects(quote, card, (*keys, "instrument_id")) and quote["kind"] == "executable_offer"
           and quote["price_basis"] == "unadjusted_per_share" and quote["source_record_id"]
           and quote["source_license_scope"] == "existing_local_historical_analysis"
           and quote["quote_id"] == card["quote_id"], "INELIGIBLE_QUOTE_REFERENCE")
    quote_at, _ = observed_by(quote, decision, "QUOTE_NOT_KNOWN_BY_DECISION")
    ensure(quote_at < clock(quote["valid_until"]) and decision < clock(quote["valid_until"]),
           "STALE_QUOTE_REFERENCE")
    price = decimal(quote["ask"], "INVALID_REFERENCE_ASK")
    decimal(quote["ask_size"], "INVALID_REFERENCE_ASK_SIZE")
    ensure(price <= cap, "REFERENCE_ASK_ABOVE_BUY_LIMIT")
    return decision, supersession_cutoff


def build_candidate(card, admission_id, root, replay):
    verify_card(card)
    ensure(admission_id in HISTORICAL_ADMISSIONS, "NO_REGISTERED_HISTORICAL_ADMISSION")
    admission_ref = HISTORICAL_ADMISSIONS[admission_id]
    admission = artifact(root, admission_ref)
    ensure(admission["schema"] == "V1.2.02.historical_judgment_admission.v1"
           and admission["admission_id"] == admission_id and admission["card_id"] == card["card_id"],
           "HISTORICAL_ADMISSION_BINDING_MISMATCH")
    quote_ref = admission["quote_ref"]
    ensure(quote_ref["sha256"] == card["quote_sha256"], "QUOTE_HASH_BINDING_MISMATCH")
    quote = artifact(root, quote_ref)
    decision, supersession_cutoff = validated_inputs(card, admission, quote)
    matches = [(row, envelope) for row, envelope in replay() if row["batch_id"] == admission["batch_id"]]
    ensure(len(matches) == 1, "ORIGINAL_SCORE_REPLAY_NOT_COVERED")
    intake, envelope = matches[0]
    ensure(envelope["status"] == "TARGET", "ORIGINAL_SCORE_REPLAY_NO_TARGET")
    base = envelope["target"]
    ensure(envelope["target_id"] == admission["root_target_id"] == object_hash(base)
           and base["publisher"] == "02" and base["scope"] == "historical_research_only"
           and intersects(base, card, ("strategy_id", "currency"))
           and intake["bindings"] == base["bindings"] and intake["batch_id"] == base["batch_id"]
           and clock(base["decision_at"]) == clock(intake["decision_at"]) == decision,
           "ORIGINAL_TARGET_SCORE_OR_CLOCK_MISMATCH")
    opening = clock(base["earliest_execution_at"])
    ensure(opening == clock(intake["earliest_execution_at"]), "ORIGINAL_TARGET_SESSION_MISMATCH")
    end = min(clock(card["valid_until"]), supersession_cutoff, clock(admission["approval"]["effective_until"]),
              clock(admission["identity"]["effective_until"]), clock(admission["eligibility"]["effective_until"]),
              clock(base["expires_at"]))
    ensure(decision < opening < end, "CARD_OR_PERMISSION_EXPIRES_BEFORE_OPEN")
    rows = [row for row in base["positions"] if row["security_id"] == card["security_id"]]
    ensure(len(rows) == 1, "SECURITY_NOT_IN_ORIGINAL_SELECTED_SLOTS")
    target = {
        "schema_version": "V1.2.02.historical_judgment_target.v1",
        "publisher": "02", "scope": TARGET_SCOPE, "target_kind": "POSITION_WEIGHT_CANDIDATE",
        "root_target_id": envelope["target_id"], "original_score_bindings": base["bindings"],
        "batch_id": base["batch_id"], "strategy_id": base["strategy_id"], "currency": base["currency"],
        "position": rows[0], "listing_mic": card["listing_mic"], "instrument_id": card["instrument_id"],
        "admission_id": admission_id, "admission_sha256": admission_ref["sha256"],
        "card_id": card["card_id"], "card_version": card["version"], "decision_at": decision.isoformat(),
        "earliest_review_at": base["earliest_execution_at"], "expires_at": end.isoformat(),
        "buy_price_cap": card["buy_price_cap"], "reference_quote_id": quote["quote_id"],
        "reference_quote_sha256": quote_ref["sha256"], "decision_reference_ask": quote["ask"],
        "execution_eligibility": False, "order_authorization": False,
        "requires_new_pre_execution_card_and_market_check": True,
    }
    return {"status": "ANALYSIS_TARGET", "target_id": object_hash(target), "target": target}


def request(card_path, admission_id, root, replay):
    try:
        result = build_candidate(json.loads(Path(card_path).read_bytes())["card"], admission_id, root, replay)
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {"status": "REJECTED", "reason": str(error)}, 2
    return result, 0
