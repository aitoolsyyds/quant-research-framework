"""02 handoff check for historical research annotations. Produces a no-target receipt."""
import argparse
import json
from pathlib import Path

from real_handoff import SCOPE, judge, p1, utc, verify_hash


def receive(envelope, snapshot, expected, *, as_of, previous=None, previous_id=None):
    card = envelope["card"]
    verify_hash(card, "card_id", expected)
    p1.require(card["purpose"] == SCOPE and card["publisher"] == "01"
               and card["execution_eligible"] is False and card["buy_price_cap"] is None,
               "UNSUPPORTED_CARD_SCOPE")
    p1.require(utc(card["decision_at"]) <= utc(as_of), "JUDGMENT_NOT_AVAILABLE")
    rebuilt = judge(snapshot, card["snapshot_sha256"], card["path"], previous, previous_id)
    p1.require(envelope == rebuilt, "JUDGMENT_BINDING_MISMATCH")
    change = envelope["change"]
    return {
        "consumer": "02", "schema": "v12-research-annotation-receipt/1",
        "status": "ANNOTATION_ACCEPTED", "card_id": expected, "as_of": as_of,
        "instrument_id": card["instrument_id"], "path": card["path"],
        "research_decision": card["decision"], "research_change": change,
        "research_invalidation_at": change["effective_at"] if change and
        change["action"] == "withdraw" else None,
        "target_status": "NO_TARGET", "reason": "RESEARCH_ONLY_UNAPPROVED_POLICY",
        "score_rows": [],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("card", type=Path)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--expected-card-id", required=True)
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--previous-id")
    args = parser.parse_args()
    previous = p1.read(args.previous)["card"] if args.previous else None
    try:
        receipt = receive(p1.read(args.card), p1.read(args.snapshot), args.expected_card_id,
                          as_of=args.as_of, previous=previous, previous_id=args.previous_id)
    except (ValueError, OSError, KeyError) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(receipt, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
