"""03 historical long SPY call: confirm no exercise or reconcile physical delivery."""
from datetime import datetime
from decimal import Decimal
import re

from historical_cash_option import ASSET, NEW_YORK, checked_opening
from historical_portfolio import PHYSICAL_OPTION_MODEL as MODEL, SCOPE, decimal, dollars, hash_body, utc
from historical_risk import require


MATCHING = "modeled_buy_at_received_ask_then_confirm_spy_expiry"
TERMINAL = {"option_confirmed_no_exercise", "option_physical_delivery"}
SPY_ID = "SHARADAR:118691"
MULTIPLIER = 100


def received(evidence, kind, available, cutoff):
    receipt = utc(evidence[kind + "_received_at"])
    require(utc(available) <= receipt <= cutoff, "PHYSICAL_OPTION_EVIDENCE_NOT_AVAILABLE", evidence_kind=kind)
    return receipt


def payload(packet):
    config, evidence = packet["config"], packet["option_evidence"]
    contract, disposition = (evidence[key] for key in ("contract", "disposition"))
    name = contract["instrument_id"]
    series = re.fullmatch(r"OSI:SPY   ([0-9]{6})C([0-9]{8})", name)
    cutoff = utc(contract["exercise_cutoff_at"])
    expires = cutoff.astimezone(NEW_YORK).date()
    require(config["asset_class"] == ASSET and config["model_basis"] == MODEL and config["scope"] == SCOPE
            and config["currency"] == "USD" and config["matching"] == MATCHING
            and series is not None and contract["underlying_id"] == SPY_ID and contract["currency"] == "USD"
            and contract["style"] == "American" and contract["right"] == "call"
            and contract["settlement_type"] == "physical_etf_shares" and contract["standard_unadjusted"] is True
            and type(contract["premium_multiplier_usd"]) is int and contract["premium_multiplier_usd"] == MULTIPLIER
            and type(contract["deliverable_shares"]) is int and contract["deliverable_shares"] == MULTIPLIER
            and contract["expiration"] == expires.isoformat()
            and datetime.strptime(series[1], "%y%m%d").date() == expires
            and Decimal(series[2]) / 1000 == decimal(contract["strike"]) > 0,
            "PHYSICAL_OPTION_CONTRACT_OUTSIDE_STANDARD_SPY_CALL")
    target, bid, ask = checked_opening(config, evidence, contract["last_trade_at"])
    require(name == target["instrument_id"] and utc(contract["last_trade_at"]) <= cutoff
            and utc(contract["last_trade_at"]).astimezone(NEW_YORK).date() == expires,
            "PHYSICAL_OPTION_CONTRACT_OR_EXPIRY_CLOCK_MISMATCH")
    received(evidence, "contract", contract["source_available_at"], utc(target["decision_at"]))
    count = target["quantity"]
    terminal_at = utc(disposition["modeled_terminal_at"])
    account = config["evidence_account_id"]
    event_at = utc(disposition["confirmed_at"])
    require(disposition["account_id"] == account and disposition["instrument_id"] == name
            and disposition["status"] == "confirmed_terminal"
            and type(disposition["contracts"]) is int and disposition["contracts"] == count
            and isinstance(disposition["reference"], str) and bool(disposition["reference"].strip())
            and cutoff <= event_at <= utc(disposition["source_available_at"]) <= terminal_at,
            "PHYSICAL_OPTION_DISPOSITION_BINDING_MISMATCH")
    received(evidence, "disposition", disposition["source_available_at"], terminal_at)

    mode = disposition["decision"]
    require(mode in {"exercise", "do_not_exercise"}, "PHYSICAL_OPTION_DISPOSITION_UNRESOLVED")
    legs = ("share_delivery", "cash_delivery", "underlying_mark")
    if mode == "do_not_exercise":
        require(all(key not in evidence for key in legs), "PHYSICAL_OPTION_NO_EXERCISE_HAS_DELIVERY")
        return target, bid, ask, 0, Decimal("0.00"), Decimal("0.00"), terminal_at
    require(all(key in evidence for key in legs), "PHYSICAL_OPTION_DELIVERY_BOTH_LEGS_AND_MARK_REQUIRED")
    shares, cash, mark = (evidence[key] for key in legs)
    quantity = MULTIPLIER * count
    debit = dollars(decimal(contract["strike"]) * quantity)
    settlement = shares["settlement_id"]
    require(isinstance(settlement, str) and bool(settlement.strip()) and cash["settlement_id"] == settlement
            and shares["security_id"] == SPY_ID and type(shares["quantity"]) is int and shares["quantity"] == quantity
            and shares["direction"] == "credit" and cash["currency"] == "USD" and cash["direction"] == "debit"
            and decimal(cash["amount_usd"]) == debit,
            "PHYSICAL_OPTION_DELIVERY_AMOUNTS_OR_DIRECTIONS_MISMATCH")
    for kind, leg in zip(legs[:2], (shares, cash), strict=True):
        booked = utc(leg["settled_at"])
        require(leg["account_id"] == account and leg["instrument_id"] == name
                and leg["disposition_reference"] == disposition["reference"] and leg["status"] == "settled"
                and event_at <= booked <= utc(leg["source_available_at"])
                and booked.astimezone(NEW_YORK).date().isoformat() == shares["value_date"] == cash["value_date"],
                "PHYSICAL_OPTION_DELIVERY_BINDING_MISMATCH", evidence_kind=kind)
        received(evidence, kind, leg["source_available_at"], terminal_at)
    price = decimal(mark["price_usd"])
    require(mark["security_id"] == SPY_ID and mark["price_unit"] == "USD_per_fund_share" and price > 0
            and price == dollars(price) and utc(mark["observed_at"]) >= max(utc(leg["settled_at"]) for leg in (shares, cash))
            and utc(mark["observed_at"]) <= utc(mark["source_available_at"]),
            "PHYSICAL_OPTION_UNDERLYING_MARK_MISMATCH")
    received(evidence, "underlying_mark", mark["source_available_at"], terminal_at)
    return target, bid, ask, quantity, debit, price, terminal_at


def option_events(packet):
    target, bid, ask, shares, debit, price, terminal_at = payload(packet)
    config, evidence = packet["config"], packet["option_evidence"]
    name = target["instrument_id"]
    count = target["quantity"]
    starting = decimal(config["starting_cash"])
    premium = dollars(ask * MULTIPLIER * count)
    fees = dollars(decimal(config["entry_fee_per_contract_usd"]) * count)
    cash = starting - premium - fees
    require(cash >= debit, "PHYSICAL_OPTION_DELIVERY_REQUIRES_AVAILABLE_CASH", required=str(debit), remaining=str(cash))
    events = []

    def append(kind, at, balance, held, marks, ref, fee, *, fills=(), detail=None):
        value = dollars(balance + sum(Decimal(held[key]) * Decimal(marks[key]) for key in held))
        snapshot = {"kind": kind, "as_of": utc(at).isoformat(), "event_upper_seq": len(events),
                    "previous_ledger_id": events[-1]["ledger_id"] if events else None,
                    "cash": str(balance), "positions": held, "marks": marks, "marks_ref": ref,
                    "cash_receivables": {}, "cash_receivables_total": "0.00", "fees_to_date": str(fee),
                    "nav_exact": str(value), "fills": list(fills), "option_detail": detail}
        events.append({**snapshot, "ledger_id": hash_body(snapshot)})

    target_id = evidence["target"]["target_id"]
    append("initial_cash", target["decision_at"], starting, {}, {}, target_id, Decimal("0.00"))
    point_cost = ask * MULTIPLIER
    quote = evidence["quote"]
    fill = {"security_id": name, "side": "buy", "quantity": str(count), "price": str(point_cost),
            "premium_usd_per_point": str(ask), "multiplier": MULTIPLIER, "notional": str(premium), "fee": str(fees)}
    held = {name: str(count)}
    quote_ref = hash_body(quote)
    append("option_open", quote["execution_at"], cash, held, {name: str(point_cost)}, quote_ref, fees,
           fills=(fill,), detail={"target_id": target_id, "quote_received_at": evidence["quote_received_at"]})
    append("option_mark", quote["execution_at"], cash, held, {name: str((bid + ask) / 2 * MULTIPLIER)},
           quote_ref, fees)
    disposition = evidence["disposition"]
    detail = {"decision": disposition["decision"], "disposition_ref": hash_body(disposition),
              "share_delivery_ref": hash_body(evidence["share_delivery"]) if shares else None,
              "cash_delivery_ref": hash_body(evidence["cash_delivery"]) if shares else None,
              "share_quantity": shares, "exercise_debit_usd": str(debit)}
    append("option_physical_delivery" if shares else "option_confirmed_no_exercise", terminal_at.isoformat(),
           cash - debit, {SPY_ID: str(shares)} if shares else {}, {SPY_ID: str(price)} if shares else {},
           hash_body(evidence["underlying_mark"]) if shares else detail["disposition_ref"], fees, detail=detail)
    return events
