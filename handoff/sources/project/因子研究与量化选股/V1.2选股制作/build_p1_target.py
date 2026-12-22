"""Build an opening-only P1 position target from a verified 01 card and score batch."""
import argparse
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

from receive_p1_scores import CONTRACT, receive
from jsonschema import FormatChecker


def hash_body(body):
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(Path(path).read_bytes())


def build(card, manifest, batch_id, pack):
    body = dict(card)
    card_id = body.pop("card_id", None)
    require(card_id == hash_body(body), "BAD_CARD_HASH")
    require(card["publisher"] == "01" and card["purpose"] == "synthetic_only"
            and card["test_policy"] == "P1_DISCLOSURE_01"
            and card["path"] in ("value", "short_term"), "UNSUPPORTED_CARD_SCOPE")
    decision = card["decision_at"]
    require(decision.endswith("Z") and FormatChecker().conforms(decision, "date-time"),
            "BAD_DECISION_TIME")
    intake, code = receive(pack, manifest, batch_id, decision)
    require(code == 0, intake.get("reason", "BATCH_REJECTED"))
    if card["decision"] != "candidate" or intake["status"] == "ACCEPTED_EMPTY":
        return {"status": "NO_TARGET", "card_id": card_id,
                "reason": "NO_ELIGIBLE_CANDIDATE", "scope": "synthetic_only"}
    require(card["path"] == "value", "P1_SHORT_TERM_POLICY_PENDING")
    records = read(pack / "fixture.json")["records"]
    config = next(r for r in records["config"] if r["id"] == "CONFIG-01")
    position = next(r for r in records["position"] if r["id"] == "POS-FLAT")
    session = next(r["data"] for r in records["session"] if r["id"] == "OPEN-SESSION")
    config_data, position_data = config["data"], position["data"]
    cap = Decimal(card["buy_price_cap"])
    require(card["currency"] == config_data["currency"] == position_data["currency"] == "USD"
            and config_data["account_id"] == position_data["account_id"]
            and card["instrument_id"] == position_data["instrument_id"], "TARGET_BINDING_MISMATCH")
    require(config_data["status"] == "effective" and config_data["effective_at"] <= decision
            and position_data["as_of"] <= decision < session["open_at"] < card["valid_until"],
            "INVALID_DECISION_WINDOW")
    if card["instrument_id"] not in intake["ranked"][:config_data["max_positions"]]:
        return {"status": "NO_TARGET", "card_id": card_id,
                "reason": "BELOW_P1_RANK_CUTOFF", "scope": "synthetic_only"}
    fee_cap = Decimal("1.00")
    cash = Decimal(position_data["cash"])
    budget = min(cash, Decimal(config_data["budget"]))
    quantity = max(Decimal(0),
                   min(Decimal(config_data["max_order_qty"]), (budget - fee_cap) // cap))
    if not quantity:
        return {"status": "NO_TARGET", "card_id": card_id,
                "reason": "INSUFFICIENT_BUYING_POWER", "scope": "synthetic_only"}
    target = {
        "publisher": "02", "scope": "synthetic_only", "manifest_sha256": manifest,
        "card_id": card_id, "batch_id": batch_id, "instrument_id": card["instrument_id"],
        "strategy_id": config_data["strategy_id"], "account_id": config_data["account_id"],
        "target_quantity": f"{quantity:.6f}", "position_id": position["id"], "config_id": config["id"],
        "decision_at": decision, "earliest_execution_at": session["open_at"],
        "expires_at": min(card["valid_until"], session["close_at"]), "currency": "USD",
        "buy_price_cap": card["buy_price_cap"], "fee_cap": f"{fee_cap:.2f}",
    }
    return {"status": "TARGET", "target_id": hash_body(target), "target": target}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--card", type=Path, required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--batch", default="SCORES-A")
    parser.add_argument("--pack", type=Path, default=CONTRACT)
    args = parser.parse_args()
    print(json.dumps(build(read(args.card)["card"], args.manifest_sha256, args.batch, args.pack),
                     ensure_ascii=False, indent=2))
