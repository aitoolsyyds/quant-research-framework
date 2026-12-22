"""One sealed historical ordinary exit using the native 03 accounting vocabulary."""
import argparse
from decimal import Decimal, ROUND_DOWN, localcontext
import json
from pathlib import Path
import sys

from paper_ledger import hash_body, require

MODEL = "frozen_slot_pre_merger_ordinary_exit"
REGISTRY = Path(__file__).with_name("historical_slot_exit_registry.json")


def admitted_run(run_id, config):
    row = json.loads(REGISTRY.read_bytes())
    require(row["run_id"] == run_id and row["config_sha256"] == hash_body(config)
            and config.get("model_basis") == MODEL, "FROZEN_SLOT_EXIT_NOT_REGISTERED")
    return row


def admitted_packet(packet):
    row = admitted_run(hash_body(packet), packet["config"])
    require(hash_body(packet["seat"]) == row["seat_sha256"]
            and hash_body(packet["evidence"]) == row["evidence_sha256"], "FROZEN_SLOT_EXIT_NOT_REGISTERED")
    return row


def slot_events(packet):
    from historical_portfolio import SCOPE, UNIT, ZERO, decimal, fills_for, utc, valuation

    config, seat, proof = (packet[name] for name in ("config", "seat", "evidence"))
    name = seat["security_id"]
    left, right = [seat[key] for key in ("entry_at", "exit_at")]
    begin, end = utc(left), utc(right)
    require(begin < end < utc(proof["last_day_halt_confirmed_at"])
            and right[:10] < proof["legal_effective_date"]
            and name == proof["security_id"] == "SHARADAR:196081",
            "FROZEN_SLOT_OPEN_EXIT_NOT_BEFORE_ACTION")
    require(config["scope"] == SCOPE and config["currency"] == "USD"
            and config["matching"] == "modeled_complete_fill_at_observed_open"
            and config["pricing"] == "vendor_split_normalized" and config["fee_bps"] == 10
            and seat["outcome"] == "UNKNOWN_SLOT" and seat["frozen_label_status"] == "action_unresolved"
            and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
            and seat["entry_proof"] == seat["exit_proof"] == "POSITIVE_FROZEN_DAILY_OPEN",
            "FROZEN_SLOT_OPEN_EXIT_POLICY")
    prices = [decimal(seat[key]) for key in ("entry_open", "exit_open")]
    notional_budget = decimal(seat["starting_slot_usd"])
    quantity = decimal(seat["modeled_quantity"])
    require(config["starting_cash"] == seat["starting_slot_usd"] and quantity > ZERO
            and quantity % UNIT == ZERO and config["evidence_sha256"] == hash_body(proof)
            and config["seat_sha256"] == hash_body(seat), "FROZEN_SLOT_OPEN_EXIT_BINDING")
    cash, fees, held, events = notional_budget, ZERO, {}, []

    def append(kind, when, marks, source, **fields):
        row = dict(event_upper_seq=len(events), kind=kind, as_of=when, marks_ref=source,
                   previous_ledger_id=events[-1]["ledger_id"] if events else None,
                   cash=str(cash), fees_to_date=str(fees),
                   positions={key: str(value) for key, value in held.items()},
                   marks={key: str(value) for key, value in marks.items()},
                   nav_exact=str(valuation(held, marks, cash)), **fields)
        events.append({**row, "ledger_id": hash_body(row)})

    def trade(change, price):
        nonlocal cash, fees
        _, _, value, cost, side = fills_for({name: change}, {name: price}, Decimal("0.001"))[0]
        cash += (value if side == "sell" else -value) - cost
        fees += cost
        require(cash >= ZERO, "FROZEN_SLOT_OPEN_EXIT_CASH_NEGATIVE")
        if side == "buy":
            held[name] = change
        else:
            require(held.pop(name) == -change, "FROZEN_SLOT_OPEN_EXIT_WRONG_HOLDING")
        return dict(security_id=name, side=side, quantity=str(abs(change)), notional=str(value), fee=str(cost))

    with localcontext() as context:
        context.prec = 48
        require(all(price > 0 for price in prices) and quantity <=
                (notional_budget / prices[0]).quantize(UNIT, rounding=ROUND_DOWN), "FROZEN_SLOT_OPEN_EXIT_SIZE")
        append("initial_cash", left, {}, None)
        buy = trade(quantity, prices[0])
        require(tuple(map(Decimal, [buy["notional"], buy["fee"], str(cash)]))
                == tuple(decimal(seat[key]) for key in ("buy_notional", "buy_fee", "residual_cash_after_buy")),
                "FROZEN_SLOT_OPEN_EXIT_FROZEN_BUY_CHANGED")
        append("rebalance", left, {name: prices[0]}, proof["open_refs"][left],
               price_grid={name: str(prices[0])}, fills=[buy])
        append("settle", right, {name: prices[1]}, proof["open_refs"][right], cash_distributions={name: "0"})
        sale = trade(-quantity, prices[1])
        append("liquidate", right, {}, proof["open_refs"][right], price_grid={name: str(prices[1])},
               fills=[sale], opening_exit_evidence_sha256=config["evidence_sha256"])
    return events


def main():
    from historical_portfolio import persist, load_book

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("replay", "read"))
    parser.add_argument("--packet", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    try:
        packet = json.loads(args.packet.read_bytes())
        admitted_packet(packet)
        book = persist(args.db, packet) if args.mode == "replay" else load_book(args.db, hash_body(packet))
    except (ValueError, KeyError, TypeError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(json.dumps(book, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

