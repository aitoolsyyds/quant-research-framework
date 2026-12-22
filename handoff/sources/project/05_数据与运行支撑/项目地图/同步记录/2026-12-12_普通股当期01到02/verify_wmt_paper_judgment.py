"""Run the approved WMT replay through distinct research publisher and receiver commands."""

import argparse
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
import fcntl
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from verify_value_handoff import HERE, WMT_IEX, document, instant, read, ref, require


SCOPE = "wmt_paper_research_replay"
SECURITY = "SHARADAR:199233"
APPROVAL = HERE / "WMT_PAPER_RESEARCH_APPROVAL.json"
PROPOSAL = HERE / "WMT_VALUE_PROPOSAL.json"
SCORES = HERE / "VALUE_HANDOFF_RESULT.json"
CARD = HERE / "WMT_01_APPROVED_REPLAY_CARD.json"
INTAKE = HERE / "WMT_02_REVIEW_INTAKE.json"
SOURCES = {"proposal_sha256": PROPOSAL, "market_receipt_sha256": WMT_IEX, "score_receipt_sha256": SCORES}


def current_time():
    return datetime.now(timezone.utc).isoformat()


def price_result(ask, limit):
    require(ask.is_finite() and ask > 0 and limit.is_finite() and limit > 0, "INVALID_PRICE")
    return "PRICE_ABOVE_LIMIT" if ask > limit else "PRICE_WITHIN_LIMIT"


def accepted_inputs():
    grant = read(APPROVAL)
    require(grant["schema"] == "WMT.paper_value_research_approval.v1" and grant["scope"] == SCOPE
            and (grant["symbol"], grant["security_id"], grant["currency"]) == ("WMT", SECURITY, "USD")
            and grant["yield_floor_pct"] == "3.00" and grant["buy_limit_usd"] == "54.35"
            and grant["order_authorization"] is False and instant(grant["recorded_at_utc"]) <= instant(current_time()),
            "WMT_REPLAY_APPROVAL_INVALID")
    for field, file in SOURCES.items():
        require(ref(file)["sha256"] == grant[field], "WMT_REPLAY_SOURCE_CHANGED")
    data, original = read(PROPOSAL), read(WMT_IEX)
    quote = original["quote"]
    require(original["status"] == "verified_fresh_iex_quote" and original["feed"] == "iex"
            and original["symbol"] == quote["symbol"] == "WMT" and original["authenticated"] is True
            and original["subscribed"] is True and quote["exchange"] == "V" and quote["conditions"] == ["R"]
            and quote["ask_size_round_lots"] > 0 and 0 < quote["bid_price"] <= quote["ask_price"]
            and 0 <= quote["age_seconds"] <= 2
            and instant(quote["market_time"]) <= instant(quote["received_at_utc"])
            <= instant(grant["recorded_at_utc"]), "WMT_REPLAY_QUOTE_INVALID")
    limit = (Decimal(data["ttm_fcf_per_share_usd"]) / (Decimal(grant["yield_floor_pct"]) / 100)).quantize(
        Decimal("0.01"), rounding=ROUND_DOWN)
    require(str(limit) == grant["buy_limit_usd"] == data["proposed_buy_limit_usd"]
            and Decimal(str(quote["ask_price"])) == Decimal(data["ask_usd"]), "WMT_VALUE_POLICY_MISMATCH")
    return grant, data, quote, limit


def persist_once(path, id_field, time_field, facts):
    if path.is_file():
        saved = read(path)
        body = {k: v for k, v in saved.items() if k not in (id_field, time_field)}
        require(body == facts and saved[id_field] == document({k: v for k, v in saved.items() if k != id_field})[1],
                "WMT_REPLAY_SAVED_RECORD_CONFLICT")
        return saved
    body = {**facts, time_field: current_time()}
    record = {**body, id_field: document(body)[1]}
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as temp:
        json.dump(record, temp, ensure_ascii=False, indent=2)
        temp.write("\n")
        temp.flush()
        temporary = Path(temp.name)
    temporary.replace(path)
    require(read(path) == record, "WMT_REPLAY_RECORD_READBACK_FAILED")
    return record


def publish_card():
    grant, data, quote, limit = accepted_inputs()
    ask = Decimal(str(quote["ask_price"]))
    verdict = price_result(ask, limit)
    require(verdict == "PRICE_ABOVE_LIMIT", "WMT_APPROVED_REPLAY_CASE_CHANGED")
    return persist_once(CARD, "card_id", "published_at_utc", {
        "schema": "01.wmt_paper_value_judgment.v1", "publisher": "01", "scope": SCOPE,
        "symbol": "WMT", "security_id": SECURITY, "currency": "USD",
        "decision": "watch", "reason": verdict, "approval_sha256": ref(APPROVAL)["sha256"],
        "quote_sha256": grant["market_receipt_sha256"], "quote_venue": "IEX", "ask_usd": str(ask),
        "quote_market_at": quote["market_time"], "quote_received_at": quote["received_at_utc"],
        "valuation_sha256": grant["proposal_sha256"], "ttm_fcf_usd": data["ttm_fcf_usd"],
        "yield_floor_pct": grant["yield_floor_pct"], "buy_limit_usd": str(limit),
        "allowed_use": "replay_observation_only", "order_authorization": False,
    })


def accept_card(card, received):
    grant, _, quote, limit = accepted_inputs()
    content = {k: v for k, v in card.items() if k != "card_id"}
    require(card["card_id"] == document(content)[1] and card["schema"] == "01.wmt_paper_value_judgment.v1"
            and (card["publisher"], card["scope"], card["symbol"], card["security_id"]) == ("01", SCOPE, "WMT", SECURITY)
            and card["allowed_use"] == "replay_observation_only" and card["order_authorization"] is False
            and card["approval_sha256"] == ref(APPROVAL)["sha256"]
            and card["quote_sha256"] == grant["market_receipt_sha256"]
            and card["valuation_sha256"] == grant["proposal_sha256"], "WMT_02_CARD_BINDING_INVALID")
    require(instant(grant["recorded_at_utc"]) <= instant(card["published_at_utc"]) <= instant(received),
            "WMT_02_CARD_NOT_YET_PUBLISHED")
    require(Decimal(card["buy_limit_usd"]) == limit and card["yield_floor_pct"] == grant["yield_floor_pct"]
            and Decimal(card["ask_usd"]) == Decimal(str(quote["ask_price"]))
            and card["quote_market_at"] == quote["market_time"]
            and card["quote_received_at"] == quote["received_at_utc"], "WMT_02_PRICE_OR_RULE_CHANGED")
    verdict = price_result(Decimal(card["ask_usd"]), limit)
    require(verdict == card["reason"] == "PRICE_ABOVE_LIMIT" and card["decision"] == "watch", "WMT_02_DECISION_CONFLICT")
    scores = read(SCORES)["02"]
    require(scores["status"] == "NATIVE_02_SCORE_RECEIVER_ACCEPTED" and SECURITY in scores["scores"]
            and instant(scores["metadata"]["signal_available_at"]) <= instant(received), "WMT_02_SCORE_UNAVAILABLE")
    return {"schema": "02.wmt_paper_research_intake.v1", "publisher": "02", "scope": SCOPE,
            "intake_status": "ACCEPTED_WATCH", "decision_card_id": card["card_id"],
            "decision_card_sha256": ref(CARD)["sha256"], "approval_sha256": ref(APPROVAL)["sha256"],
            "status": "NO_TARGET", "reason": verdict, "security_id": SECURITY, "symbol": "WMT",
            "score_status": "valid_research_score", "score_batch_id": scores["metadata"]["batch_id"],
            "score_rank_in_research_pool": scores["ranked"].index(SECURITY) + 1,
            "ask_usd": card["ask_usd"], "buy_limit_usd": str(limit), "target_quantity": 0,
            "target_weight_pct": "0.00", "cash_weight_pct": "100.00", "positions": [],
            "orders": [], "order_authorization": False, "handoff_to_03": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("publish-01", "receive-02"))
    args = parser.parse_args()
    with (HERE / ".wmt-paper-review.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.step == "publish-01":
            result = publish_card()
        else:
            facts = accept_card(read(CARD), current_time())
            result = persist_once(INTAKE, "receipt_id", "received_at_utc", facts)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
