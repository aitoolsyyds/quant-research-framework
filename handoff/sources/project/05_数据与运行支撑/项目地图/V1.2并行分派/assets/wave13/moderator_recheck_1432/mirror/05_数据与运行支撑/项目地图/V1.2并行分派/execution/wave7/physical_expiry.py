"""Fail-closed post-expiry SPY call audit with isolated synthetic recovery."""
import argparse
from contextlib import closing
import csv
from datetime import datetime, timezone
from decimal import Decimal
import gzip
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PRIOR = HERE.parents[1] / "research/wave4/moderator_recheck"
sys.path.insert(0, str(PRIOR.parent))
from option_replay import encoded, hash_body, require, snapshot

PINS = {
    PRIOR / "option_research.sqlite3": "66cdb5f15120a56fa8e76d4c676ebc3735a9d69d5d1014ffcc8b3bcb48d4ce11",
    PRIOR / "evidence.json": "02b869d13dbcdfdbd40f4c4d82db22aa3d3407c53e8ab85c9d32f9a3096f7e3f",
    PRIOR / "verification.json": "ef7c2e1ce166295f399d952b69017229b540034a0fe1dc2690cb29bdb2539ce7",
    PRIOR / "spy_expiry.json": "6cbb396d68ff67ea79b3961d14ad479f50d4a9dff93e2a2e82847934c8b0362c",
    HERE / "public_terms.json": "cdd8f1a4cfa44b6edf03b446de52655394500e1c60fa5e8d66f127a1ee9064cb",
    HERE / "synthetic_evidence.json": "662134a5f8576f9eeaa0ac8c72f56d3ac05f223dde0cb44f9a3d16a72adec0d4",
}
HISTORICAL, EXERCISE, CONTRARY = "historical-reference", "synthetic-exercise", "synthetic-contrary"
CASES = (HISTORICAL, EXERCISE, CONTRARY)
PUBLIC_KINDS = {"risk_check", "delivery_inquiry"}
PROOF_KINDS = {"exercise_confirmed", "do_not_exercise", "funding_confirmed", "deliver_shares"}
EVIDENCE_GAPS = (
    "carrying_account_position", "effective_exercise_or_contrary_outcome", "broker_funding_or_collateral",
    "clearing_delivery_confirmations", "series_specific_exceptions_and_occ_expiry_price",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS physical_cases (id TEXT PRIMARY KEY, config TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS physical_events (
    case_id TEXT NOT NULL REFERENCES physical_cases(id),
    seq INTEGER NOT NULL,
    request_id TEXT NOT NULL,
    proof_id TEXT,
    request TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY(case_id, seq), UNIQUE(case_id, request_id), UNIQUE(case_id, proof_id)
);
CREATE TABLE IF NOT EXISTS physical_replay_aliases (
    case_id TEXT NOT NULL, request_id TEXT NOT NULL, event_seq INTEGER NOT NULL, request TEXT NOT NULL,
    PRIMARY KEY(case_id,request_id),
    FOREIGN KEY(case_id,event_seq) REFERENCES physical_events(case_id,seq)
);
"""


def bound(path, expected=None):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == (expected or PINS[path]), "SOURCE_HASH_MISMATCH:" + path.name)
    return raw


def instant(text):
    require(isinstance(text, str) and text.endswith("Z"), "CLOCK_UTC_REQUIRED")
    value = datetime.fromisoformat(text)
    require(value.utcoffset() == timezone.utc.utcoffset(None)
            and value.isoformat().replace("+00:00", "Z") == text, "CLOCK_UTC_REQUIRED")
    return value


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": PINS[path]}


def config_for(case):
    public = json.loads(bound(HERE / "public_terms.json"))
    verification = json.loads(bound(PRIOR / "verification.json"))
    evidence = json.loads(bound(PRIOR / "evidence.json"))
    expiry_receipt = json.loads(bound(PRIOR / "spy_expiry.json"))["event"]
    bound(PRIOR / "option_research.sqlite3")
    parent = snapshot(PRIOR / "option_research.sqlite3", "spy")
    bound(PRIOR / "option_research.sqlite3")
    original, terms = parent["events"][-1], parent["terms"]
    require(verification["status"] == "PASS_BOUNDED_OPTION_REPLAY"
            and original == expiry_receipt and terms == evidence["cases"]["spy"]
            and original["detail"]["lifecycle_status"] == "PHYSICAL_EXPIRY_UNRESOLVED"
            and original["contracts_expired_outcome_unresolved"] == 1 and original["contracts_open"] == 0
            and original["settlement_receivable_cents"] == 0 and original["nav_cents"] is None
            and all(value is None for value in original["native_evidence"].values()), "PARENT_SCOPE_MISMATCH")
    require((terms["instrument_id"], terms["underlying_id"], terms["right"], terms["style"], terms["settlement_type"],
             terms["deliverable_shares_per_contract"], terms["strike"], terms["expiration"])
            == tuple(public[key] for key in ("series", "underlier_id", "right", "style", "settlement_type",
                                            "standard_shares_per_contract", "strike_usd", "expiry")),
            "PUBLIC_TERMS_SERIES_MISMATCH")
    ref_close = terms["expiry_underlier_reference"]
    require(ref_close["occ_designated_expiration_exercise_price"] is None
            and datetime.fromisoformat(ref_close["regular_close_at"]) == instant(public["reference_close_at_utc"]),
            "CLOSE_REFERENCE_MISMATCH")
    calendar = public["business_day_source"]
    raw = bound(PROJECT / calendar["path"], calendar["sha256"])
    dates = [row["session_date"] for row in csv.DictReader(StringIO(gzip.decompress(raw).decode()))
             if row["session_date"] > public["expiry"]]
    require(dates[:2] == public["business_days_after_expiry"]
            and dates[1] == public["simulated_value_date_if_expiry_exercise"], "HISTORICAL_T2_CALENDAR_MISMATCH")
    cash_due = int(Decimal(terms["strike"]) * terms["deliverable_shares_per_contract"] * 100)
    intrinsic = int(max(Decimal(ref_close["raw_underlying_close_usd"]) - Decimal(terms["strike"]), 0)
                    * terms["deliverable_shares_per_contract"] * 100)
    case_ref = hash_body({"case": case, "origin": original["ledger_id"], "series": terms["instrument_id"]})
    return {
        "case": case, "case_ref": case_ref, "source_expiry_ledger_id": original["ledger_id"],
        "mode": "historical_reference_no_account_evidence" if case == HISTORICAL else "synthetic_recovery_only",
        "public_terms": public, "account_native_evidence": dict(original["native_evidence"]),
        "currency": "USD", "starting_cash_cents": original["available_cash_cents"],
        "premium_cents": parent["events"][1]["detail"]["premium_cents"], "call_strike_total_cents": cash_due,
        "raw_close_usd": ref_close["raw_underlying_close_usd"], "reference_only_intrinsic_cents": intrinsic,
        "source_quote": terms["quote"], "source_valuation_basis": "reference_close_knowledge_time_unverified",
        "locked_inputs": [ref(path) for path in PINS if path.name != "synthetic_evidence.json" or case != HISTORICAL],
    }


def connect(path, readonly):
    mode = "ro" if readonly else "rwc"
    db = sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True, timeout=15)
    db.row_factory = sqlite3.Row
    if not readonly:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
    return db


def opening(config):
    return {
        "status": "PHYSICAL_EXPIRY_UNRESOLVED", "cash_cents": config["starting_cash_cents"],
        "shares": 0, "reserved_cash_cents": 0, "unresolved_contracts": 1,
        "settlement_receivable_cents": 0, "funding_ref": None, "outcome_ref": None, "delivery_ref": None,
        "nav_cents": None,
    }


def risk(config, state):
    remaining = config["call_strike_total_cents"]
    return {
        "hypothetical_exercise_cash_cents": remaining,
        "simulated_cash_shortfall_cents": max(0, remaining - state["cash_cents"])
        if state["unresolved_contracts"] else 0,
        "reference_only_intrinsic_cents": config["reference_only_intrinsic_cents"],
        "blocked_account_evidence": list(EVIDENCE_GAPS) if config["case"] == HISTORICAL else [],
        "exposure_requires_review": bool(state["unresolved_contracts"]),
        "cash_only_settlement_allowed": False, "live_or_broker_order_authorized": False,
        "settled_share_mark_available": False,
    }


def event(db, config, last, request, new_state, detail):
    seq = last["seq"] + 1 if last else 0
    previous_ledger_id = last["ledger_id"] if last else None
    row = {"case": config["case"], "case_ref": config["case_ref"], "source_expiry_ledger_id": config["source_expiry_ledger_id"],
           "config_sha256": hash_body(config), "seq": seq, "previous_ledger_id": previous_ledger_id,
           "at": request["at"], "kind": request["kind"], "request_sha256": hash_body(request),
           "state": new_state, "risk": risk(config, new_state), "detail": detail}
    row["ledger_id"] = hash_body(row)
    db.execute("INSERT INTO physical_events VALUES (?,?,?,?,?,?)",
               (config["case"], seq, request["event_id"], request.get("proof_id"), encoded(request), encoded(row)))
    return {"status": "INSERTED", "event": row}


def init(path, case):
    config = config_for(case)
    with closing(connect(path, False)) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("SELECT config FROM physical_cases WHERE id=?", (case,)).fetchone()
        if existing:
            require(existing["config"] == encoded(config), "CASE_CONTENT_CONFLICT")
            first = db.execute("SELECT body FROM physical_events WHERE case_id=? AND seq=0", (case,)).fetchone()
            return {"status": "REPLAYED", "event": json.loads(first["body"])}
        db.execute("INSERT INTO physical_cases VALUES (?,?)", (case, encoded(config)))
        return event(db, config, None, {"event_id": "init", "kind": "bind_expiry",
                                        "at": config["public_terms"]["reference_close_at_utc"]},
                     opening(config), {"mode": config["mode"], "new_account_event": False,
                                       "reason": "historical_expiry_reference_available_for_research_only"})


def clock_and_proof(config, kind, request):
    require(config["case"] != HISTORICAL, "ACCOUNT_PRIMARY_EVIDENCE_MISSING")
    fixture = json.loads(bound(HERE / "synthetic_evidence.json"))
    proof = fixture["records"].get(request["proof_id"])
    require(proof is not None and proof["case"] == config["case"] and proof["kind"] == kind
            and proof["series"] == config["public_terms"]["series"] and proof["currency"] == config["currency"],
            "FIXTURE_PRIMARY_EVIDENCE_MISMATCH")
    require(instant(proof["occurred_at"]) <= instant(proof["available_at"]) <= instant(request["at"]),
            "EVIDENCE_NOT_YET_AVAILABLE")
    return proof


def apply(config, state, request):
    kind = request["kind"]
    updated = dict(state)
    if kind == "risk_check":
        return updated, {"result": "REVIEW_ONLY_NO_MOVEMENT"}
    if kind == "delivery_inquiry":
        require(request["case_ref"] == config["case_ref"], "QUERY_ORIGINAL_CASE_MISMATCH")
        return updated, {"result": "LOCAL_RECONCILIATION_ONLY", "broker_lookup_observed": False}
    require(state["unresolved_contracts"] == 1, "CASE_ALREADY_TERMINAL")
    proof = clock_and_proof(config, kind, request)
    pid = request["proof_id"]
    due = config["call_strike_total_cents"]
    if kind in {"exercise_confirmed", "do_not_exercise"}:
        require(state["outcome_ref"] is None and proof["position_side"] == "long" and proof["contracts"] == 1,
                "POSITION_OR_OUTCOME_CONFLICT")
        updated["outcome_ref"] = pid
        if kind == "exercise_confirmed":
            updated["status"] = "EXERCISE_CONFIRMED_AWAITING_FUNDING"
        else:
            require(state["funding_ref"] is None, "CONTRARY_FUNDING_CONFLICT")
            updated.update(status="SYNTHETIC_NOT_EXERCISED", unresolved_contracts=0, nav_cents=state["cash_cents"])
    elif kind == "funding_confirmed":
        require(state["funding_ref"] is None and state["outcome_ref"] is not None
                and state["status"] == "EXERCISE_CONFIRMED_AWAITING_FUNDING"
                and type(proof["cleared_cash_credit_cents"]) is int and proof["cleared_cash_credit_cents"] > 0,
                "EXERCISE_OR_FUNDING_CONFLICT")
        updated["cash_cents"] += proof["cleared_cash_credit_cents"]
        require(updated["cash_cents"] >= due, "SYNTHETIC_FUNDING_INSUFFICIENT")
        updated.update(status="SYNTHETIC_AWAITING_DELIVERY", reserved_cash_cents=due, funding_ref=pid)
    else:
        terms = config["public_terms"]
        require(state["status"] == "SYNTHETIC_AWAITING_DELIVERY" and state["reserved_cash_cents"] == due,
                "UNCONFIRMED_EXERCISE_OR_FUNDING")
        require(proof["exercise_ref"] == state["outcome_ref"] and proof["funding_ref"] == state["funding_ref"]
                and proof["contracts"] == 1 and proof["security_id"] == terms["underlier_id"]
                and proof["shares"] == terms["standard_shares_per_contract"] and proof["strike_cash_debit_cents"] == due
                and proof["value_date"] == terms["simulated_value_date_if_expiry_exercise"]
                == instant(proof["occurred_at"]).date().isoformat(), "SYNTHETIC_DELIVERY_TERMS_MISMATCH")
        updated.update(status="SYNTHETIC_PHYSICAL_DELIVERY_POSTED", unresolved_contracts=0, delivery_ref=pid,
                       cash_cents=state["cash_cents"] - due, shares=proof["shares"], reserved_cash_cents=0)
    require(updated["cash_cents"] >= updated["reserved_cash_cents"] >= 0
            and updated["settlement_receivable_cents"] == 0, "PHYSICAL_CASH_CONSERVATION_FAILURE")
    return updated, {"evidence_id": pid, "proof_sha256": hash_body(proof), "evidence_scope": "synthetic_only",
                     "cash_delta_cents": updated["cash_cents"] - state["cash_cents"],
                     "share_delta": updated["shares"] - state["shares"]}


def advance(db, case, request):
    config_row = db.execute("SELECT config FROM physical_cases WHERE id=?", (case,)).fetchone()
    require(config_row is not None, "CASE_UNKNOWN")
    config = json.loads(config_row["config"])
    kind, uid = request["kind"], request["event_id"]
    require(isinstance(uid, str) and uid.strip() and uid != "init", "EVENT_ID_INVALID")
    require(kind not in {"cash_delivery", "post_intrinsic_cash"}, "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH")
    require(kind != "assignment_confirmed", "LONG_CALL_CANNOT_ACCEPT_SHORT_ASSIGNMENT")
    require(kind in PUBLIC_KINDS | PROOF_KINDS, "UNSUPPORTED_EVENT")
    fields = {"event_id", "kind", "at"}
    if kind in PROOF_KINDS:
        fields.add("proof_id")
    if kind == "delivery_inquiry":
        fields.add("case_ref")
    require(set(request) == fields, "EVENT_REQUEST_FIELDS_MISMATCH")
    when = instant(request["at"])
    existing = db.execute("SELECT request,body FROM physical_events WHERE case_id=? AND request_id=?",
                          (case, uid)).fetchone()
    if existing is None:
        existing = db.execute("""SELECT a.request,e.body FROM physical_replay_aliases a JOIN physical_events e
                              ON e.case_id=a.case_id AND e.seq=a.event_seq WHERE a.case_id=? AND a.request_id=?""",
                              (case, uid)).fetchone()
    if existing is not None:
        require(existing["request"] == encoded(request), "EVENT_KEY_PAYLOAD_CONFLICT")
        return {"status": "REPLAYED", "event": json.loads(existing["body"])}
    if "proof_id" in request:
        proof = db.execute("SELECT seq,request,body FROM physical_events WHERE case_id=? AND proof_id=?",
                           (case, request["proof_id"])).fetchone()
        if proof:
            prior = json.loads(proof["request"])
            require(prior["kind"] == kind and when >= instant(prior["at"]), "EVIDENCE_ID_PAYLOAD_CONFLICT")
            db.execute("INSERT INTO physical_replay_aliases VALUES (?,?,?,?)", (case, uid, proof["seq"], encoded(request)))
            return {"status": "REPLAYED", "event": json.loads(proof["body"])}
    row = db.execute("SELECT body FROM physical_events WHERE case_id=? ORDER BY seq DESC LIMIT 1", (case,)).fetchone()
    previous = json.loads(row["body"])
    require(when >= instant(previous["at"]), "POSTING_OR_KNOWLEDGE_TIME_REGRESSION")
    updated, detail = apply(config, previous["state"], request)
    return event(db, config, previous, request, updated, detail)


def history(db, case):
    config = db.execute("SELECT config FROM physical_cases WHERE id=?", (case,)).fetchone()
    require(config is not None, "CASE_UNKNOWN")
    config = json.loads(config["config"])
    rows = []
    for record in db.execute("SELECT request,body FROM physical_events WHERE case_id=? ORDER BY seq", (case,)):
        row = json.loads(record["body"])
        require(row["config_sha256"] == hash_body(config) and row["seq"] == len(rows)
                and row["request_sha256"] == hash_body(json.loads(record["request"]))
                and row["ledger_id"] == hash_body({key: value for key, value in row.items() if key != "ledger_id"})
                and row["previous_ledger_id"] == (rows[-1]["ledger_id"] if rows else None), "PHYSICAL_LEDGER_CHAIN_MISMATCH")
        rows.append(row)
    return {"config": config, "events": rows, "latest": rows[-1]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("case", choices=CASES)
    subs = parser.add_subparsers(dest="action", required=True)
    subs.add_parser("init")
    subs.add_parser("history")
    subs.add_parser("advance").add_argument("--event", type=Path, required=True)
    args = parser.parse_args()
    path = args.db.resolve()
    require(path.is_relative_to(HERE), "OUTPUT_MUST_BE_IN_WAVE7")
    try:
        if args.action == "init":
            result = init(path, args.case)
        else:
            read_only = args.action == "history"
            require(path.is_file(), "PHYSICAL_BOOK_NOT_INITIALIZED")
            with closing(connect(path, read_only)) as db, db:
                db.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
                result = history(db, args.case) if read_only else advance(db, args.case, json.loads(args.event.read_bytes()))
    except (KeyError, OSError, TypeError, ValueError, ArithmeticError, sqlite3.Error) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
