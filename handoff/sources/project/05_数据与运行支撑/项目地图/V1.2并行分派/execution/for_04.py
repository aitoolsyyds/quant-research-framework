"""Reconcile the exported 03 book and normalize confirmed valuations for 04."""
import argparse
from collections import deque
from decimal import Decimal
import json
from pathlib import Path

from continuous_paper import ACTIVE, END_STATES, SOURCE, hash_body, read, require


def minor_units(raw, unit=100):
    value = Decimal(raw) * unit
    require(value.is_finite() and value == value.to_integral_value(), "NON_INTEGRAL_LEDGER_AMOUNT")
    return int(value)


def reconcile(book):
    """Independently replay fills in integer cents and whole shares."""
    cash = minor_units(book["initial"]["cash"])
    require(book["source"] == SOURCE and book["scope"] == "synthetic_only" and book["currency"] == "USD"
            and minor_units(book["initial"]["quantity"], 1) == 0 and book["events"], "OPENING_BOOK_UNSUPPORTED")
    seen, lots, discrepancies = set(), deque(), []
    fees = shares = realized = prior_seq = 0
    prior_at, previous_close, open_target = book["initial"]["as_of"], None, None
    period_fees, period_realized, period_filled = 0, 0, 0
    opening_cash, opening_shares, terminal = cash, shares, []

    def check(tag, actual, expected, seq):
        if actual != expected:
            discrepancies.append({"seq": seq, "field": tag, "actual": actual, "expected": expected})

    for event in book["events"]:
        ledger = event["ledger"]
        seq, fill = event["seq"], event["fill"]
        require(seq > prior_seq and ledger["as_of"] >= prior_at, "RECONCILIATION_ORDER_REGRESSION")
        marking = event["kind"] == "mark-open"
        mark_prior = terminal[-1] if marking and terminal and terminal[-1]["event_upper_seq"] == prior_seq else None
        prior_seq, prior_at = seq, ledger["as_of"]
        check("ledger_id", ledger["ledger_id"],
              hash_body({key: value for key, value in ledger.items() if key != "ledger_id"}), seq)
        check("event_upper_seq", ledger["event_upper_seq"], seq, seq)
        check("account_id", ledger["account_id"], book["account_id"], seq)
        check("currency", ledger["currency"], book["currency"], seq)
        if event["kind"] == "submit":
            opening_cash, opening_shares = cash, shares
            period_fees = period_realized = period_filled = 0
            open_target = ledger["target_id"]
        check("target_id", ledger["target_id"], open_target, seq)
        prior_close = mark_prior["previous_ledger_id"] if mark_prior is not None else previous_close
        check("previous_ledger_id", ledger["previous_ledger_id"], prior_close, seq)
        if marking:
            check("mark_open_prior", mark_prior is not None and mark_prior["status"] == "NO_CHANGE"
                  and mark_prior["target_id"] == ledger["target_id"] and mark_prior["mark_price"] is None, True, seq)
            check("mark_open_valuation", ledger["status"] == "NO_CHANGE" and ledger["side"] == "NONE"
                  and shares > 0 and ledger["order_quantity"] == "0.000000"
                  and ledger["filled_quantity"] == ledger["unfilled_quantity"] == "0.000000"
                  and ledger["fees"] == "0.00" and ledger["mark_price"] is not None
                  and minor_units(ledger["mark_price"]) > 0
                  and ledger["as_of"] == ledger["mark_as_of"] == ledger["session_open_at"], True, seq)
            if mark_prior is not None:
                for field in ("quote_id", "session_open_at", "market_fixture_sha256", "market_context_id",
                              "decision_at", "config_id", "quantity", "cash", "cumulative_fees"):
                    check("mark_open_" + field, ledger[field], mark_prior[field], seq)
        check("opening_cash_cents", minor_units(ledger["opening_cash"]), opening_cash, seq)
        check("opening_quantity", minor_units(ledger["opening_quantity"], 1), opening_shares, seq)
        check("match_has_fill", fill is not None, event["kind"] == "match", seq)
        if fill:
            key = fill["fill_id"]
            check("duplicate_fill", key in seen, False, seq)
            check("fill_currency", fill["currency"], book["currency"], seq)
            check("fill_instrument", fill["instrument_id"], ledger["instrument_id"], seq)
            check("fill_side", fill["side"], ledger["side"], seq)
            check("fill_available_at", fill["available_at"], ledger["as_of"], seq)
            check("fill_occurred_at", fill["occurred_at"], ledger["session_open_at"], seq)
            if key not in seen:
                units = minor_units(fill["quantity"], 1)
                price, fee = minor_units(fill["price"]), minor_units(fill["fee"])
                check("fill_price_cents", price, minor_units(ledger["mark_price"]), seq)
                if fill["side"] == "BUY":
                    shares += units
                    cash -= units * price + fee
                    lots.append((units, price))
                elif fill["side"] == "SELL":
                    shares -= units
                    cash += units * price - fee
                    remaining, cost = units, 0
                    while remaining and lots:
                        lot_units, lot_price = lots.popleft()
                        used = min(remaining, lot_units)
                        remaining -= used
                        cost += used * lot_price
                        if used < lot_units:
                            lots.appendleft((lot_units - used, lot_price))
                    check("unmatched_sold_quantity", remaining, 0, seq)
                    period_realized += units * price - cost
                    realized += units * price - cost
                else:
                    check("valid_side", False, True, seq)
                seen.add(key)
                fees += fee
                period_fees += fee
                period_filled += units
        order_quantity = minor_units(ledger["order_quantity"], 1)
        check("filled_quantity", minor_units(ledger["filled_quantity"], 1), period_filled, seq)
        check("unfilled_quantity", minor_units(ledger["unfilled_quantity"], 1), order_quantity - period_filled, seq)
        check("cash_cents", minor_units(ledger["cash"]), cash, seq)
        check("quantity", minor_units(ledger["quantity"], 1), shares, seq)
        check("period_fees_cents", minor_units(ledger["fees"]), period_fees, seq)
        check("cumulative_fees_cents", minor_units(ledger["cumulative_fees"]), fees, seq)
        check("fifo_cost_cents", minor_units(ledger["position_cost_gross"]),
              sum(units * price for units, price in lots), seq)
        check("fifo_lots", [(minor_units(lot["quantity"], 1), minor_units(lot["price"]))
                            for lot in ledger["lots"]], list(lots), seq)
        check("realized_pnl_gross_cents", minor_units(ledger["realized_pnl_gross"]), period_realized, seq)
        check("cumulative_realized_pnl_gross_cents",
              minor_units(ledger["cumulative_realized_pnl_gross"]), realized, seq)
        reserved_cash = minor_units(ledger["reserved_cash"])
        reserved_sell = minor_units(ledger["reserved_sell_quantity"], 1)
        check("available_cash_cents", minor_units(ledger["available_cash"]), cash - reserved_cash, seq)
        check("available_quantity", minor_units(ledger["available_quantity"], 1), shares - reserved_sell, seq)
        check("nonnegative_availability", cash >= reserved_cash >= 0 and shares >= reserved_sell >= 0, True, seq)
        expected_reserve = order_quantity - period_filled if ledger["status"] in ACTIVE else 0
        check("reserved_quantity", minor_units(ledger["reserved_quantity"], 1), expected_reserve, seq)
        check("reserved_sell_quantity", reserved_sell, expected_reserve if ledger["side"] == "SELL" else 0, seq)
        if ledger["mark_price"] is not None:
            check("net_asset_value_cents", minor_units(ledger["net_asset_value"]),
                  cash + shares * minor_units(ledger["mark_price"]), seq)
        if ledger["status"] in END_STATES:
            check("closed_reserved_cash_cents", reserved_cash, 0, seq)
            if mark_prior is not None:
                terminal[-1] = ledger
            else:
                terminal.append(ledger)
            previous_close = ledger["ledger_id"]
    check("confirmed_through_seq", book["confirmed_through_seq"], terminal[-1]["event_upper_seq"] if terminal else 0,
          prior_seq)
    check("periods_match_events", book["periods"] == terminal, True, prior_seq)
    check("latest_matches_events", book["latest"] == book["events"][-1]["ledger"], True, prior_seq)
    return {"status": "MATCH" if not discrepancies else "DIFFERENCES", "event_count": len(book["events"]),
            "unique_fills": len(seen), "differences": discrepancies}


def for_performance(book):
    audit = reconcile(book)
    require(audit["status"] == "MATCH", "LEDGER_NOT_RECONCILED")
    require(book["periods"], "NO_CONFIRMED_PERIODS")
    first = book["initial"]
    valuations = [{
        "as_of": first["as_of"], "available_at": first["as_of"], "event_upper_seq": 0,
        "cash": first["cash"], "fees_to_date": "0.00", "positions": [],
    }]
    for ledger in book["periods"]:
        positions = []
        if Decimal(ledger["quantity"]):
            require(ledger["mark_price"] is not None, "UNPRICED_CONFIRMED_POSITION")
            positions.append({
                "instrument_id": ledger["instrument_id"], "quantity": ledger["quantity"],
                "mark": {"ref": ledger["quote_id"], "price": ledger["mark_price"],
                         "as_of": ledger["mark_as_of"], "available_at": ledger["mark_as_of"]},
            })
        valuations.append({
            "as_of": ledger["as_of"], "available_at": ledger["as_of"],
            "event_upper_seq": ledger["event_upper_seq"], "ledger_id": ledger["ledger_id"],
            "cash": ledger["cash"], "fees_to_date": ledger["cumulative_fees"], "positions": positions,
        })
    return {
        "schema": "04-continuous-v1", "publisher": "03", "scope": book["scope"],
        "account_id": book["account_id"], "currency": book["currency"], "return_basis": "net_total_return",
        "valuation_basis": "synthetic_raw_open", "cash_flow_policy": "no_external_cash_flows",
        "cost_policy": "fixture_fee_deducted_once_from_cash",
        "execution_assumptions": "whole_share_long_only_single_strategy_opening_limit_and_sliced_liquidity",
        "source_ledger_id": book["periods"][-1]["ledger_id"], "source_ledger_sha256": hash_body(book),
        "valuations": valuations,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("reconcile", "export"))
    parser.add_argument("--ledger", required=True, type=Path)
    args = parser.parse_args()
    book = read(args.ledger)
    output = reconcile(book) if args.action == "reconcile" else for_performance(book)
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 2 if output.get("status") == "DIFFERENCES" else 0


if __name__ == "__main__":
    raise SystemExit(main())
