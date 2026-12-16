"""Read-only attribution of a single-strategy target leg to research and/or score inputs.

Control and target journals are supplied by the host in one read transaction.
The host pins the archived proposal, target receipt, batch status index, research
references and 03 admission inputs independently. No pins authorize execution.
"""
import json
from decimal import Decimal

from domains.control import contracts
from domains.control.contracts import _require, _time, digest
from domains.execution.admission import _fields, _pin, admit_order
from domains.quant import service


def _receipt(db, packet, receipt, decision, check):
    saved = db.execute("SELECT packet_sha256,body,body_sha256 FROM main.quant_targets WHERE intent_key=?",
                       (packet["intent_key"],)).fetchone()
    _require(saved is not None, "MISSING_TARGET_RECEIPT")
    stored = json.loads(saved[1])
    _require(saved[0] == packet["sha256"] == receipt["target_sha256"]
             and saved[2] == digest(stored) == digest(dict(packet=packet, receipt=receipt))
             and packet["intent_key"] == receipt["intent_key"]
             and receipt["status"] == "received_for_risk_review" and receipt["execution_eligible"] is False,
             "TARGET_RECEIPT_CONFLICT")
    _require(decision <= _time(receipt["received_at"]) <= check, "TARGET_RECEIPT_TIME")


def research_receipts(db, inputs, refs, host, at, read_at):
    """Read the research receipts that belong to this run and were valid at its cutoff."""
    plan, original = inputs["plan"], inputs["research"]
    if plan["route"] == "quant":
        _require(original is None and refs == {}, "UNEXPECTED_RESEARCH")
        return {}
    _require(type(refs) is dict and refs and len(set(refs.values())) == len(refs), "RESEARCH_COVERAGE")
    archived = service.research_snapshot(db, portfolio_id=plan["portfolio_id"], references=refs,
             as_of=plan["as_of"], read_at=read_at, source_ref=original["source_ref"], **host)
    _require(digest(archived) == digest(original), "RESEARCH_SOURCE_CONFLICT")
    current = archived if _time(at) == _time(plan["as_of"]) else service.research_snapshot(
        db, portfolio_id=plan["portfolio_id"], references=refs,
        as_of=at, read_at=read_at, source_ref=original["source_ref"], **host)
    _require(digest(current["cards"]) == digest(archived["cards"]), "RESEARCH_REVISION")
    for card in current["cards"]:
        terms = host["review_terms"](card["judgment_id"], card["judgment_version"], card["decision_at"])
        _require(terms["mode"] == plan["mode"] and terms["portfolio_id"] == plan["portfolio_id"]
                 and terms["currency"] == plan["currency"] and _time(at) < _time(terms["valid_until"]),
                 "RESEARCH_TERMS_SCOPE")
    receipts = {k: contracts._read(contracts._lookup(db, "receive", v)) for k, v in refs.items()}
    _require(all(r["run_id"] == plan["run_id"] for r in receipts.values()), "RESEARCH_RUN_CONFLICT")
    return receipts


def _research(db, inputs, refs, host, at, read_at):
    receipts = research_receipts(db, inputs, refs, host, at, read_at)
    return {k: digest(r) for k, r in receipts.items()}


def _scores(inputs, batches, check):
    originals = inputs["batches"]
    _require(type(batches) is dict and len(originals) == len(batches)
             and {r["batch_id"] for r in originals} == batches.keys(), "SCORE_COVERAGE")
    for row in originals:
        evidence = batches[row["batch_id"]]
        _fields(evidence, "sha256 withdrawn_at", exact=True)
        _require(evidence["sha256"] == digest(row), "SCORE_SOURCE_CONFLICT")
        _require(check < _time(row["valid_until"]) and
                 (evidence["withdrawn_at"] is None or check < _time(evidence["withdrawn_at"])),
                 "SCORE_WITHDRAWN_OR_EXPIRED")


def _position(snapshot, account, strategy):
    _require(account["strategy_ids"] == [strategy] and not account["pending"] and not snapshot["pending"],
             "SEPARATE_NETTING_REVIEW")
    current = account["positions"]
    positions = {p["instrument_id"]: (p["qty"], p["restricted_qty"]) for p in current}
    original = {p["instrument_id"]: (p["quantity"], p["restricted_qty"]) for p in snapshot["positions"]}
    _require(len(positions) == len(current) and all(p["strategy_id"] == strategy for p in current)
             and digest(positions) == digest(original)
             and all(digest(account[k]) == digest(snapshot[k]) for k in
                     ("cash_cents", "unsettled_cents", "frozen_cents")), "PRETRADE_POSITION_CHANGED")


def verify_origin(db, proposal, receipt, admission, references, batches, *, trusted, host, read_at):
    """Rebuild 01 → 02 → 03 up to admission, including rechecks at review time."""
    _require(db.in_transaction, "SNAPSHOT_TRANSACTION_REQUIRED")
    for key, value in (("proposal", proposal), ("receipt", receipt), ("admission", admission),
                       ("references", references), ("batches", batches)):
        _pin(trusted, key, value)
    inputs, at = proposal["inputs"], admission["as_of"]
    plan = inputs["plan"]
    decision, check = _time(plan["as_of"]), _time(at)
    _require(decision <= check <= _time(read_at), "ORIGIN_CUTOFF")
    receipts = _research(db, inputs, references, host, at, read_at)
    _scores(inputs, batches, check)
    result = service.propose(**proposal)
    packet = result["packet"]
    _require(packet is not None and packet["execution_eligible"] is False, "NO_TARGET")
    _receipt(db, packet, receipt, decision, check)
    accepted = admit_order(**admission)
    request, order = packet["request"], accepted["order"]
    report = admission["reports"][order["report_ref"]]
    _position(proposal["snapshot"], admission["account"], order["strategy_id"])
    _require(all(request[k] == order[k] for k in ("account_id", "strategy_id", "config_id",
                                                 "position_id", "mode", "currency"))
             and request["decision_id"] == order["run_id"] and order["target_id"] == packet["sha256"]
             and accepted["route"] == request["route"]
             and order["account_version"] == proposal["snapshot"]["version"], "ORDER_ORIGIN_CONFLICT")
    _require(_time(order["decision_at"]) == decision == _time(report["published_at"]) == _time(report["received_at"])
             and _time(order["earliest_execution_at"]) >= _time(request["earliest_execution_at"])
             and _time(order["valid_until"]) <= _time(request["valid_until"])
             and _time(report["valid_until"]) <= _time(request["valid_until"]), "ORDER_ORIGIN_CLOCK")
    instrument = order["instrument_id"]
    matches = [(leg, q) for leg, q in zip(request["legs"], packet["quantities"], strict=True)
               if leg["instrument_id"] == instrument == q["instrument_id"]]
    _require(len(matches) == 1, "NO_UNIQUE_LEG")
    leg, quantities = matches[0]
    delta = quantities["target_qty"] - quantities["old_qty"]
    _require(delta
             and ("BUY" if delta > 0 else "SELL") == order["side"]
             and order["qty"] <= report["max_qty"] <= abs(delta), "TARGET_DELTA_CONFLICT")
    _require(Decimal(leg["price"]) * 100 == order["price_cents"], "REFERENCE_PRICE_CONFLICT")
    if order["side"] == "BUY" and leg["buy_price_cap"] is not None:
        _require(report["price_cents"] <= Decimal(leg["buy_price_cap"]) * 100, "CAP_CONFLICT")
    _require(all(leg[k] == accepted[k] for k in ("judgment_ref", "score_ref")), "LEG_EVIDENCE_CONFLICT")
    if leg["judgment_ref"] is not None:
        card, = [c for c in inputs["research"]["cards"] if c["instrument_id"] == instrument]
        _require(card["judgment_id"] == order["judgment_id"]
                 and card["judgment_version"] == order["judgment_version"]
                 and card["card_digest"] == leg["judgment_ref"], "JUDGMENT_IDENTITY")
    return dict(feature="D00-12", route=accepted["route"], run_id=order["run_id"],
                instrument_id=instrument, order_id=order["order_id"], target_id=packet["sha256"],
                target_delta=delta, checked_at=at, source_receipts=receipts, receipt_sha256=digest(receipt),
                ranking_sha256=digest(result["ranking"]), allocation_sha256=digest(result["allocation"]),
                judgment_ref=leg["judgment_ref"], score_ref=leg["score_ref"], batch_ids=sorted(batches),
                admission_sha256=digest(accepted), report_sha256=accepted["report_sha256"],
                inputs_sha256=digest(trusted), scope="single_strategy_admission",
                business="unverified", execution_eligible=False)
