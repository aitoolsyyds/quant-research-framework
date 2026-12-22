"""Research-only replay for a frozen ordinary-stock slot and all-cash merger."""
from decimal import Decimal, localcontext
import re

from historical_portfolio import ID_PATTERN, SCOPE, UNIT, ZERO, decimal, fills_for, utc, valuation
from paper_ledger import hash_body, require


def merger_events(packet):
    config, seat, proof = (packet[key] for key in ("config", "seat", "evidence"))
    security = seat["security_id"]
    begin, end = seat["entry_at"], seat["exit_at"]
    known = proof["completion_evidence_available_by"]
    dates = tuple(utc(value) for value in (seat["decision_at"], begin, known, end))
    require(config.get("scope") == SCOPE and config.get("currency") == "USD"
            and config["matching"] == "modeled_complete_fill_at_observed_open"
            and config.get("fee_bps") == 10 and config.get("price_basis") == "vendor_split_normalized"
            and config.get("max_positions") == 1 and set(packet) == {"config", "seat", "evidence"}
            and ID_PATTERN.fullmatch(security) and seat["frozen_label_status"] == "action_unresolved"
            and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
            and seat["outcome"] == "UNKNOWN_SLOT", "CASH_MERGER_SEAT_POLICY")
    require(config["seat_sha256"] == hash_body(seat) and config["evidence_sha256"] == hash_body(proof)
            and proof["security_id"] == security and proof["ticker"] == seat["membership_ticker"]
            and re.fullmatch(r"[0-9A-Z]{9}", proof["old_cusip"])
            and proof["route"] == "automatic_cash_only_ordinary_non_appraisal"
            and proof["successor_security_id"] is None and proof["broker_cash_available_at"] is None
            and proof["event_shares_per_normalized_unit"] == "1", "CASH_MERGER_EVIDENCE_FAILURE")
    require(dates[0] < dates[1] < dates[2] < dates[3]
            and begin[:10] < proof["legal_effective_date"] <= known[:10],
            "CASH_MERGER_CLOCK_FAILURE")
    entry_price = decimal(seat["entry_open"])
    quantity = decimal(seat["modeled_quantity"])
    consideration = decimal(proof["usd_per_share"])
    require(quantity > ZERO and quantity % UNIT == ZERO and entry_price > ZERO and consideration > ZERO,
            "CASH_MERGER_UNIT_FAILURE")
    cash, fees, held = decimal(seat["starting_slot_usd"]), ZERO, {}
    require(config["starting_cash"] == seat["starting_slot_usd"] and cash > ZERO,
            "CASH_MERGER_CAPITAL_FAILURE")
    events, due = [], {}

    def append(kind, at, marks, ref, **extra):
        event = dict(event_upper_seq=len(events), kind=kind, as_of=at,
                     previous_ledger_id=events[-1]["ledger_id"] if events else None,
                     cash=str(cash), fees_to_date=str(fees),
                     marks_ref=ref, positions={key: str(value) for key, value in held.items()},
                     marks={key: str(value) for key, value in marks.items()},
                     cash_receivables=due.copy(), cash_receivables_total=str(total_receivable),
                     nav_exact=str(valuation(held, marks, cash) + total_receivable), **extra)
        events.append({**event, "ledger_id": hash_body(event)})

    evidence_id = config["evidence_sha256"]
    with localcontext() as context:
        context.prec = 48
        total_receivable = ZERO
        append("initial_cash", begin, {}, None)
        marks = {security: entry_price}
        _, _, buy, fees, _ = fills_for({security: quantity}, marks, Decimal("0.001"))[0]
        cash -= buy + fees
        require(cash >= 0 and (buy, fees, cash) == tuple(decimal(seat[key]) for key in
                ("buy_notional", "buy_fee", "residual_cash_after_buy")) and quantity * entry_price <= cash + buy + fees,
                "CASH_MERGER_FROZEN_FILL_MISMATCH")
        larger = quantity + UNIT
        if larger * entry_price <= cash + buy + fees:
            _, _, larger_buy, larger_fee, _ = fills_for({security: larger}, marks, Decimal("0.001"))[0]
            require(larger_buy + larger_fee > cash + buy + fees, "CASH_MERGER_FROZEN_QUANTITY_MISMATCH")
        held[security] = quantity
        fill = dict(security_id=security, side="buy", quantity=str(quantity), notional=str(buy), fee=str(fees))
        append("rebalance", begin, marks, proof["entry_evidence_sha256"], price_grid={security: str(entry_price)},
               fills=[fill], seat_sha256=config["seat_sha256"])
        held.pop(security)
        total_receivable = quantity * consideration
        due[evidence_id] = str(total_receivable)
        append("cash_merger_receivable", known, {}, evidence_id,
               merger_posting=dict(security_id=security, old_cusip=proof["old_cusip"],
                                   evidence_sha256=evidence_id,
                                   legal_effective_date=proof["legal_effective_date"],
                                   retired_units=str(quantity), gross_usd_per_share=str(consideration),
                                   receivable_change=str(total_receivable), cash_credit="0",
                                   actual_payment_at=None, successor_security_id=None))
        append("receivable_valuation", end, {}, evidence_id)
    return events
