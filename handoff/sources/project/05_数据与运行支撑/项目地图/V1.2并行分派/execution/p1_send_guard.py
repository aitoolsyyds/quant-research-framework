"""The sealed P1 evidence authority for the managed synthetic opening profile."""
from hashlib import sha256
import json
from pathlib import Path

from paper_ledger import amount, encoded, hash_body, instant, require

PROFILE = "P1_GUARDED_OPEN_V1"
PASSED = "P1_OPENING_RECHECK_PASSED"
CATALOG = Path(__file__).with_name("p1_open_evidence.json")
CATALOG_SHA = "213df33c75c9ab442886c47e63cfe97bfcfca2dd8a9a0a99a461622f86bb3aab"
MARKET_SHA = "45d66f15bc6457165b1fbcbb94afe7df9297c3d94be2cdc5af8e86cda0a6463f"


def sealed_catalog():
    raw = CATALOG.read_bytes()
    require(sha256(raw).hexdigest() == CATALOG_SHA, "P1_OPENING_EVIDENCE_CATALOG_CHANGED")
    catalog = json.loads(raw)
    require(catalog["scope"] == "synthetic_only" and catalog["schema"] == "03.p1.pre_send_evidence.v1",
            "P1_OPENING_EVIDENCE_WRONG_SCOPE")
    return catalog


def authorize(document, fixture_sha, context):
    require(document == sealed_catalog()["target"] and fixture_sha == MARKET_SHA and context == "day1",
            "P1_PROFILE_TARGET_NOT_APPROVED")


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS opening_evidence(
        target_id TEXT NOT NULL REFERENCES execution_intent(id),
        evidence_id TEXT NOT NULL, revision INTEGER NOT NULL, received_at TEXT NOT NULL,
        body TEXT NOT NULL, digest TEXT NOT NULL,
        PRIMARY KEY(target_id, evidence_id), UNIQUE(target_id, revision)
    )""")


def catalog_row(catalog, evidence_id):
    record = catalog["records"].get(evidence_id)
    if record is None:
        return None
    changes = record["evidence_changes"]
    evidence = {name: {**base, **changes.get(name, {})} for name, base in catalog["base_evidence"].items()}
    return {"revision": record["revision"], "received_at": record["received_at"], "evidence": evidence}


def record_evidence(db, target, target_id, evidence_id):
    require(target.get("execution_profile") == PROFILE, "P1_MANAGED_PROFILE_REQUIRED")
    catalog = sealed_catalog()
    require(catalog["target"]["target_id"] == target_id and catalog["target"]["target"] == target,
            "P1_PROFILE_TARGET_NOT_APPROVED")
    row = catalog_row(catalog, evidence_id)
    require(row is not None, "P1_OPENING_EVIDENCE_UNKNOWN")
    at = instant(row["received_at"])
    content = (row["revision"], at, encoded(row), hash_body(row))
    old = db.execute("""SELECT revision,received_at,body,digest FROM opening_evidence
                       WHERE target_id=? AND evidence_id=?""", (target_id, evidence_id)).fetchone()
    if old is None:
        db.execute("INSERT INTO opening_evidence VALUES (?,?,?,?,?,?)", (target_id, evidence_id, *content))
    else:
        require(tuple(old) == content, "P1_OPENING_EVIDENCE_BINDING_CHANGED")
    return {"status": "RECORDED" if old is None else "REPLAYED", "evidence_id": evidence_id,
            "target_id": target_id, "received_at": at, "evidence_sha256": content[-1]}


def latest(db, target, when):
    catalog = sealed_catalog()
    target_id = hash_body(target)
    require(catalog["target"]["target_id"] == target_id and catalog["target"]["target"] == target,
            "P1_PROFILE_TARGET_NOT_APPROVED")
    rows = db.execute("""SELECT evidence_id,revision,received_at,body,digest FROM opening_evidence
                       WHERE target_id=? ORDER BY received_at DESC,revision DESC""", (target_id,))
    visible = None
    for evidence_id, revision, received_at, text, digest in rows:
        approved = catalog_row(catalog, evidence_id)
        require(approved is not None and (revision, received_at, text, digest) ==
                (approved["revision"], approved["received_at"], encoded(approved), hash_body(approved)),
                "P1_OPENING_EVIDENCE_BINDING_CHANGED")
        if visible is None and received_at <= when:
            visible = evidence_id, approved, digest
    require(visible is not None, "P1_CURRENT_OPENING_EVIDENCE_MISSING")
    return visible


def recheck(db, target, context, state, when):
    evidence_id, row, digest = latest(db, target, when)
    evidence = row["evidence"]
    card, quote, risk, funds = (evidence[name] for name in ("card", "quote", "risk", "funds"))
    context_matches = (quote["instrument_id"] == funds["instrument_id"] == target["instrument_id"]
                       and funds["account_id"] == risk["account_id"] == target["account_id"]
                       and funds["currency"] == risk["currency"] == quote["currency"] == target["currency"] == "USD"
                       and risk["strategy_id"] == target["strategy_id"])
    require(context_matches, "P1_OPENING_EVIDENCE_SCOPE_MISMATCH")
    reserved = amount(state["reserved_cash"], 2)
    details = {"evidence_id": evidence_id, "evidence_sha256": digest, "received_at": row["received_at"],
               "checked_at": when, "card_id": card["id"], "quote_id": quote["id"], "risk_id": risk["id"],
               "funds_id": funds["id"], "available_cash": funds["available_cash"], "required_cash": state["reserved_cash"]}
    status, reason = "SEND_CLAIMED", PASSED
    if (card["state"] != "active" or card["id"] != target["card_id"] or card["buy_price_cap"] != target["buy_price_cap"]
            or not instant(card["effective_at"]) <= when < min(instant(card["valid_until"]), target["expires_at"])):
        status, reason = "WITHDRAWN_BEFORE_SEND", "P1_LATEST_CARD_NOT_VALID_FOR_TARGET"
    elif (instant(quote["observed_at"]) != when or quote["price_use"] != "raw_execution"
          or quote["session_date"] != when[:10] or amount(quote["available_qty"], 6) <= 0):
        status, reason = "MARKET_HALTED", "P1_CURRENT_OPEN_QUOTE_UNAVAILABLE"
    elif amount(quote["open_price"], 2) > amount(card["buy_price_cap"], 2):
        status, reason = "PRICE_OUT_OF_BOUNDS", "P1_CURRENT_QUOTE_ABOVE_CARD_CAP"
    elif (quote["id"] != context["quote_id"] or quote["open_price"] != context["open_price"]
          or amount(quote["available_qty"], 6) < sum(amount(qty, 6) for qty, _ in context["slices"])):
        status, reason = "MARKET_HALTED", "P1_QUOTE_NO_LONGER_MATCHES_FROZEN_SIMULATION"
    elif (risk["status"] != "effective" or instant(risk["effective_at"]) > when or risk["max_positions"] < 1
          or amount(state["unfilled_quantity"], 6) > amount(risk["max_order_qty"], 6)
          or reserved > amount(risk["budget"], 2)):
        status, reason = "RISK_RECHECK_REJECT", "P1_CURRENT_RISK_LIMIT"
    elif (instant(funds["as_of"]) != when or funds["position_id"] != target["position_id"]
          or funds["cash"] != state["cash"] or funds["quantity"] != state["quantity"]
          or not reserved <= amount(funds["available_cash"], 2) <= amount(funds["cash"], 2)):
        status, reason = "RISK_RECHECK_REJECT", "P1_CURRENT_FUNDS_OR_POSITION_UNAVAILABLE"
    return status, {**details, "reason": reason}
