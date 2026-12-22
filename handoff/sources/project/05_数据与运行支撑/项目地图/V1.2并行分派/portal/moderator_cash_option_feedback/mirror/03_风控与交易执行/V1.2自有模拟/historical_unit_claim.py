"""Sealed MCACU no-redemption gross unit-right valuation for historical research."""
import argparse
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sys

from paper_ledger import hash_body, require

MODEL = "frozen_slot_unit_pro_rata_claim"
REGISTRY = Path(__file__).with_name("historical_unit_claim_registry.json")


def checked_run(run_id, config):
    rule = json.loads(REGISTRY.read_bytes())
    require(config.get("model_basis") == MODEL and rule["run_id"] == run_id
            and rule["config_sha256"] == hash_body(config), "UNIT_CLAIM_PACKET_NOT_REGISTERED")
    return rule


def checked_packet(packet):
    rule = checked_run(hash_body(packet), packet["config"])
    require(rule["seat_sha256"] == hash_body(packet["seat"])
            and rule["proof_sha256"] == hash_body(packet["proof"]), "UNIT_CLAIM_PACKET_NOT_REGISTERED")
    return rule


def unit_claim_events(packet):
    from historical_portfolio import SCOPE, UNIT, ZERO, decimal, fills_for, utc, valuation

    cfg, seat, proof = (packet[k] for k in ("config", "seat", "proof"))
    security = seat["security_id"]
    entry, horizon = seat["entry_at"], seat["exit_at"]
    successor_id = proof["successor_security_id"]
    claim = f"conditional_unit_claim:{successor_id}"
    require(cfg["scope"] == SCOPE and cfg["currency"] == "USD" and cfg["fee_bps"] == 10
            and cfg["starting_cash"] == seat["starting_slot_usd"] and cfg["seat_sha256"] == hash_body(seat)
            and cfg["proof_sha256"] == hash_body(proof) and security == proof["original_security_id"]
            and seat["frozen_label_status"] == "missing_quote"
            and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
            and seat["entry_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
            and seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
            and proof["hold_assumption"] == "common_not_redeemed"
            and proof["rights_allocation_assumption"] == "gross_ratio_before_account_rounding"
            and proof["fractional_delivery_at"] is None and proof["cash_available_at"] is None
            and proof["historical_project_receipt_at"] is None,
            "UNIT_CLAIM_RESEARCH_BOUNDARY")
    require(utc(entry) < utc(proof["public_terms_and_completion_known_by"]) < utc(horizon)
            and entry[:10] < proof["legal_effective_date"] <= proof["public_terms_and_completion_known_by"][:10]
            and proof["market_suspension_session"] < horizon[:10], "UNIT_CLAIM_CLOCK_UNSUPPORTED")
    op, mark, qty = map(decimal, (seat["entry_open"], proof["successor_open_usd"], seat["modeled_quantity"]))
    common, right = map(decimal, (proof["common_per_unit"], proof["right_shares_per_unit"]))
    require(qty > ZERO and qty % UNIT == ZERO and op > ZERO and mark > ZERO
            and common == Decimal("1") and right == Decimal(".1")
            and proof["warrant_per_unit"] == "0",
            "UNIT_CLAIM_COMPONENTS_UNSUPPORTED")
    cash = decimal(cfg["starting_cash"])
    fees, held, events = ZERO, {}, []

    def append(kind, when, marks, marks_ref, **extra):
        row = dict(kind=kind, as_of=when, marks_ref=marks_ref, event_upper_seq=len(events),
                   previous_ledger_id=events[-1]["ledger_id"] if events else None,
                   cash=str(cash), fees_to_date=str(fees), marks={name: str(value) for name, value in marks.items()},
                   positions={name: str(value) for name, value in held.items()},
                   nav_exact=str(valuation(held, marks, cash)), **extra)
        events.append(dict(row, ledger_id=hash_body(row)))

    with localcontext() as context:
        context.prec = 48
        append("initial_cash", entry, {}, None)
        _, _, notional, fees, _ = fills_for({security:qty}, {security:op}, Decimal("0.001"))[0]
        cash -= notional + fees
        require(cash >= ZERO and (notional, fees, cash) == tuple(decimal(seat[k]) for k in
                ("buy_notional","buy_fee","residual_cash_after_buy")), "UNIT_CLAIM_FROZEN_BUY_MISMATCH")
        held[security] = qty
        append("rebalance", entry, {security:op}, proof["entry_ref"], price_grid={security:str(op)},
               fills=[dict(security_id=security, side="buy", quantity=str(qty),
                           notional=str(notional), fee=str(fees))])
        held.pop(security)
        held[claim] = qty * (common + right)
        append("unit_claim_valuation", horizon, {claim:mark}, proof["successor_quote_ref"],
               unit_claim=dict(old_security_id=security, successor_security_id=successor_id, instrument_id=claim,
                               original_quantity=str(qty), common_equivalent=str(qty * common),
                               right_equivalent=str(qty * right), legal_effective_date=proof["legal_effective_date"],
                               fractional_delivery_at=None, actual_cash_at=None, successor_sellable_at=None,
                               proof_sha256=cfg["proof_sha256"]))
    return events


def main():
    from historical_portfolio import load_book, persist

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("replay", "read"))
    parser.add_argument("--packet", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    try:
        packet = json.loads(args.packet.read_bytes())
        checked_packet(packet)
        book = persist(args.db, packet) if args.operation == "replay" else load_book(args.db, hash_body(packet))
    except (ValueError, KeyError, TypeError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(json.dumps(book, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

