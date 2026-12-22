"""03 accounting for one approved long SPX AM/SET expiry replay."""
from datetime import datetime
from decimal import Decimal
import re
from zoneinfo import ZoneInfo

from historical_portfolio import CASH_OPTION_MODEL, SCOPE, decimal, dollars, hash_body, utc
from historical_risk import require

MODEL = CASH_OPTION_MODEL
ASSET = "OPTION"
TARGET_SCHEMA = "V1.2.02.managed_historical_option_target.v1"
MATCHING = "modeled_buy_at_received_ask_then_expire_at_official_set"
TERMINAL = {"option_expire_worthless", "option_cash_posting"}
NEW_YORK = ZoneInfo("America/New_York")


def checked_opening(config, evidence, last_trade_at):
    """Bind an original option target to a received, executable ask."""
    envelope, quote = (evidence[key] for key in ("target", "quote"))
    target = envelope["target"]
    count = target["quantity"]
    require(type(count) is int and count > 0, "OPTION_REQUIRES_POSITIVE_WHOLE_CONTRACTS")
    require(set(envelope) == {"status", "target_id", "target"} and envelope["status"] == "TARGET"
            and envelope["target_id"] == hash_body(target) and target["publisher"] == "02"
            and target["schema_version"] == TARGET_SCHEMA and target["scope"] == SCOPE
            and target["mode"] == "local_historical_replay" and target["asset_class"] == ASSET
            and target["account_id"] == config["account_id"] and target["currency"] == "USD"
            and target["strategy_id"] == config["strategy_id"] and target["side"] == "buy_to_open"
            and target["instrument_id"] == quote["instrument_id"],
            "OPTION_02_TARGET_OR_STRATEGY_BINDING_INVALID")
    decision, execution = map(utc, (target["decision_at"], quote["execution_at"]))
    require(decision <= utc(evidence["target_received_at"]) < execution
            and decision < utc(target["earliest_execution_at"]) <= execution < utc(target["expires_at"])
            and execution < utc(last_trade_at), "OPTION_02_TARGET_CLOCK_INVALID")
    require(utc(quote["observed_at"]) <= utc(quote["source_available_at"]) <= utc(evidence["quote_received_at"])
            <= execution < utc(quote["valid_until"]), "OPTION_QUOTE_CLOCK_INVALID")
    bid, ask = decimal(quote["bid"]), decimal(quote["ask"])
    require(quote["price_unit"] == "USD_per_point" and 0 <= bid <= ask and ask > 0
            and all(price == dollars(price) for price in (bid, ask))
            and type(quote["bid_size_contracts"]) is int and quote["bid_size_contracts"] >= 0
            and type(quote["ask_size_contracts"]) is int and quote["ask_size_contracts"] >= 0,
            "OPTION_QUOTE_PRICE_OR_SIZE_INVALID")
    require(count <= quote["ask_size_contracts"], "OPTION_DISPLAYED_ASK_SIZE_EXCEEDED",
            requested=count, available=quote["ask_size_contracts"])
    require(ask <= decimal(target["max_premium_per_point"]), "OPTION_PREMIUM_LIMIT_EXCEEDED")
    return target, bid, ask


def payload(packet):
    config, evidence = packet["config"], packet["option_evidence"]
    terms, quote, settlement, posting = (evidence[key] for key in ("contract", "quote", "settlement", "posting"))
    envelope = evidence["target"]
    target = envelope["target"]
    require(config["model_basis"] == MODEL and config["asset_class"] == ASSET and config["scope"] == SCOPE
            and config["currency"] == "USD" and config["matching"] == MATCHING, "OPTION_MODEL_SCOPE_INVALID")
    require(terms["settlement_type"] != "physical_etf_shares", "PHYSICAL_OPTION_CANNOT_CASH_SETTLE")
    series = re.fullmatch(r"OSI:SPX   ([0-9]{6})([CP])([0-9]{8})", terms["instrument_id"])
    require(series and terms["style"] == "European" and terms["settlement_type"] == "cash_standard_am_set"
            and terms["currency"] == "USD" and type(terms["premium_multiplier_usd"]) is int
            and terms["premium_multiplier_usd"] == 100, "OPTION_CONTRACT_OUTSIDE_APPROVED_MODEL")
    expiry, right, strike = series.groups()
    reference_cut = utc(terms["settlement_reference_at"])
    expiry_day = reference_cut.astimezone(NEW_YORK).date()
    strike = Decimal(strike) / 1000
    name = terms["instrument_id"]
    require(expiry_day == datetime.strptime(expiry, "%y%m%d").date()
            and terms["expiration"] == expiry_day.isoformat()
            and terms["right"] == {"C": "call", "P": "put"}[right] and decimal(terms["strike"]) == strike
            and all(row["instrument_id"] == name for row in (target, quote, settlement, posting)),
            "OPTION_CONTRACT_IDENTITY_MISMATCH")

    target, bid, ask = checked_opening(config, evidence, terms["last_trade_at"])
    require(utc(terms["last_trade_at"]) < reference_cut, "OPTION_02_TARGET_CLOCK_INVALID")

    require(settlement["publisher"] == "Cboe" and settlement["symbol"] == "SET"
            and settlement["price_type"] == "official_special_opening_quotation"
            and settlement["business_date"] == terms["expiration"]
            and utc(settlement["reference_at"]) == reference_cut and decimal(settlement["value"]) > 0,
            "OPTION_OFFICIAL_SETTLEMENT_IDENTITY_INVALID")
    accrual, booked = map(utc, (settlement["recognize_at"], posting["modeled_posting_at"]))
    require(reference_cut <= utc(settlement["source_available_at"]) <= utc(evidence["settlement_received_at"])
            <= accrual < booked, "OPTION_SETTLEMENT_AVAILABILITY_OR_POSTING_CLOCK_INVALID")
    posting_day = booked.astimezone(NEW_YORK).date()
    require(posting["basis"] == "documented_cash_value_schedule"
            and posting["cash_value_date"] == settlement["cash_value_date"] == posting_day.isoformat()
            and utc(evidence["posting_received_at"]) <= booked and posting_day > expiry_day,
            "OPTION_CASH_VALUE_DATE_OR_RECEIPT_INVALID")

    return terms, target, quote, settlement, posting, bid, ask, strike


def option_events(packet):
    terms, target, quote, settlement, posting, bid, ask, strike = payload(packet)
    config = packet["config"]
    count, multiplier = target["quantity"], terms["premium_multiplier_usd"]
    name = terms["instrument_id"]
    starting_cash = decimal(config["starting_cash"])
    fee = decimal(config["entry_fee_per_contract_usd"]) * count
    premium = dollars(ask * multiplier * count)
    cash = starting_cash - premium - fee
    require(cash >= 0, "OPTION_PREMIUM_AND_FEES_EXCEED_CASH", required=str(premium + fee),
            starting_cash=str(starting_cash))

    evidence = packet["option_evidence"]
    events = []

    def append(kind, at, balance, fees, *, mark=None, due=None, ref, fills=(), detail=None):
        receivables = {name: str(due)} if due else {}
        nav = balance + (mark * count if mark is not None else 0) + (due or 0)
        snapshot = {"kind": kind, "as_of": utc(at).isoformat(),
                    "event_upper_seq": len(events), "previous_ledger_id": events[-1]["ledger_id"] if events else None,
                    "cash": str(balance), "positions": {name: str(count)} if mark is not None else {},
                    "marks": {name: str(mark)} if mark is not None else {}, "marks_ref": ref,
                    "cash_receivables": receivables, "cash_receivables_total": str(due or Decimal("0.00")),
                    "fees_to_date": str(fees), "nav_exact": str(nav), "fills": list(fills), "option_detail": detail}
        events.append({**snapshot, "ledger_id": hash_body(snapshot)})

    target_id = evidence["target"]["target_id"]
    quote_ref = hash_body(quote)
    append("initial_cash", target["decision_at"], starting_cash, Decimal("0.00"), ref=target_id)
    fill = {"security_id": name, "side": "buy", "quantity": str(count), "price": str(ask * multiplier),
            "premium_usd_per_point": str(ask), "multiplier": multiplier, "notional": str(premium), "fee": str(fee)}
    quote_clock = {"observed_at": quote["observed_at"], "source_available_at": quote["source_available_at"],
                   "historical_project_received_at": evidence["quote_received_at"]}
    append("option_open", quote["execution_at"], cash, fee, mark=premium / count, fills=(fill,), ref=quote_ref,
           detail={**quote_clock, "size_contracts": quote["ask_size_contracts"], "target_id": target_id})
    # Cent-precision quote points and the fixed multiplier give an exact USD contract mark.
    midpoint = (bid + ask) / 2 * multiplier
    append("option_mark", quote["execution_at"], cash, fee, mark=midpoint, ref=quote_ref, detail=quote_clock.copy())
    spread = decimal(settlement["value"]) - strike
    due = dollars(max(Decimal(0), spread if terms["right"] == "call" else -spread) * multiplier * count)
    append("option_receivable" if due else "option_expire_worthless", settlement["recognize_at"], cash, fee,
           due=due, ref=hash_body(settlement),
           detail={"reference_at": settlement["reference_at"], "asset_value": settlement["value"],
                   "source_available_at": settlement["source_available_at"],
                   "historical_project_received_at": evidence["settlement_received_at"],
                   "cash_value_date": settlement["cash_value_date"]})
    if due:
        append("option_cash_posting", posting["modeled_posting_at"], cash + due, fee, ref=hash_body(posting),
               detail={"receivable_ledger_id": events[-1]["ledger_id"], "cash_credit_usd": str(due),
                       "historical_project_received_at": evidence["posting_received_at"],
                       "actual_broker_cash_posting_at": None})
    return events
