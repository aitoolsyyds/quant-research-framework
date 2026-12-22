"""Historical research and opportunity records from the adopted 01 and 02 journals.

Only the offline host resolves source records. A research decision, first publication,
actual receipt and the portfolio decision are distinct events. No current quote is used.
"""
from copy import deepcopy
from decimal import Decimal
import json

from domains.acceptance.origin import research_receipts
from domains.control.contracts import _require, _time, digest
from domains.investment import judgment


def _packet(db, receipt, plan):
    saved = db.execute("SELECT packet_sha256,body,body_sha256 FROM main.quant_targets WHERE intent_key=?",
                       (receipt["intent_key"],)).fetchone()
    _require(saved is not None, "MISSING_TARGET_RECEIPT")
    body = json.loads(saved[1])
    packet = body["packet"]
    request = packet["request"]
    _require(saved[2] == digest(body) and digest(body["receipt"]) == digest(receipt)
             and receipt["status"] == "received_for_risk_review" and receipt["execution_eligible"] is False
             and receipt["intent_key"] == packet["intent_key"] and packet["execution_eligible"] is False
             and saved[0] == receipt["target_sha256"] == packet["sha256"]
             == digest({k: v for k, v in packet.items() if k != "sha256"}), "TARGET_RECEIPT_CONFLICT")
    _require(request["decision_id"] == plan["run_id"]
             and all(request[k] == plan[k] for k in ("strategy_id", "account_id", "config_id",
                                                     "route", "currency", "mode"))
             and _time(request["decision_at"]) == _time(plan["as_of"]) == _time(receipt["received_at"])
             < _time(request["valid_until"]), "RESEARCH_TARGET_SCOPE")
    return request


def _record(db, plan, card, received):
    key, version = card["judgment_id"], card["judgment_version"]
    original = judgment.current(db, key, at=plan["as_of"])
    _require(original and original["state"] == "candidate" and original["version"] == version
             and digest({k: v for k, v in original.items() if k != "state"}) == card["card_digest"]
             and all(card[k] == plan[k] for k in ("account_id", "strategy_id", "currency", "path"))
             and _time(card["decision_at"]) <= _time(card["first_visible_at"])
             <= _time(received["recorded_at"]) <= _time(plan["as_of"]) < _time(card["valid_until"]),
             "RESEARCH_CARD_SCOPE")
    row = {k: deepcopy(card[k]) for k in ("path", "decision", "decision_at", "instrument_id",
           "first_visible_at", "policy_version", "rule_version", "buy_price_cap", "evidence_ids",
           "counter_evidence", "invalidation_rule", "valid_until")}
    row.update(record_id=digest([plan["strategy_id"], key, version]), card_id=key, version=version,
               origin_strategy_id=plan["strategy_id"], horizon=plan.get("horizon"), route=plan["route"],
               reason=original["card"]["reason"], source_ref=received["source_ref"],
               source_sha256=card["card_digest"], receipt_id=received["receipt_id"],
               receipt_sha256=digest(received), available_at=received["recorded_at"],
               label=f"{card['instrument_id']} · 研究判断第 {version} 版（仅供回看）")
    return row


def _opportunity(row, request, receipt, leg):
    score = leg["score_ref"]
    _require(leg["judgment_ref"] == row["source_sha256"]
             and (score is not None) == (row["route"] == "joint")
             and leg["buy_price_cap"] == row["buy_price_cap"], "RESEARCH_LEG_CONFLICT")
    cap = row["buy_price_cap"]
    _require(cap is not None, "RESEARCH_CAP_MISSING")
    below = Decimal(leg["price"]) <= Decimal(cap)
    result = dict(deepcopy(row), price=leg["price"], target_id=receipt["target_sha256"],
                  available_at=receipt["received_at"], research_received_at=row["available_at"],
                  valid_until=min(row["valid_until"], request["valid_until"], key=_time),
                  price_condition="未超过当时上限" if below else "超过当时上限")
    if score is not None:
        result["score_sha256"] = score
    return result


def research_pages(db, sources, *, binding, host, now, expected_sha256):
    """Used before offline account verification. Missing sources stay missing on pure quant runs."""
    _require(db.in_transaction and db.execute("PRAGMA query_only").fetchone()[0] == 1,
             "READ_ONLY_TRANSACTION_REQUIRED")
    _require(digest(sources) == expected_sha256, "RESEARCH_INPUT_CHANGED")
    records, opportunities = [], []
    for sid, source in sorted(sources.items()):
        inputs = source["proposal"]["inputs"]
        plan, refs = inputs["plan"], source["references"]
        _require(sid == plan["strategy_id"] and binding["strategy_id"] in ("combined", sid)
                 and all(plan[k] == binding[k] for k in ("run_id", "account_id", "config_id", "mode", "currency"))
                 and _time(plan["as_of"]) == _time(binding["started_at"]) <= _time(now), "RESEARCH_RUN_SCOPE")
        if plan["route"] == "quant":
            _require(inputs["research"] is None and refs == {}, "UNEXPECTED_RESEARCH")
            continue
        _require(plan["route"] in ("research", "joint") and isinstance(host, dict)
                 and all(callable(host.get(k)) for k in ("resolve", "review_terms")), "RESEARCH_HOST_REQUIRED")
        _require(digest(inputs["research"]) == plan["research_sha256"], "RESEARCH_INPUT_CHANGED")
        received = research_receipts(db, inputs, refs, host, plan["as_of"], now)
        request = _packet(db, source["receipt"], plan)
        cards = {}
        for card in inputs["research"]["cards"]:
            row = _record(db, plan, card, received[card["judgment_id"]])
            _require(row["instrument_id"] not in cards, "DUPLICATE_RESEARCH_INSTRUMENT")
            cards[row["instrument_id"]] = row
            records.append(row)
        for leg in request["legs"]:
            if leg["judgment_ref"] is None:
                _require(leg["action"] != "set_target", "MISSING_JUDGMENT_REF")
                continue
            row = cards.get(leg["instrument_id"])
            _require(row is not None and row["source_sha256"] == leg["judgment_ref"], "RESEARCH_LEG_CONFLICT")
            if leg["action"] == "set_target":
                opportunities.append(_opportunity(row, request, source["receipt"], leg))
    return dict(research=records, opportunities=opportunities) if records else {}
