"""Reconcile the restricted 03 merger event before reporting it in 04."""
from decimal import Decimal, ROUND_HALF_UP, localcontext


def verify_merger(book, require):
    initial, buy, right, final = book["events"]
    require([row["kind"] for row in (initial, buy, right, final)] ==
            ["initial_cash", "rebalance", "cash_merger_receivable", "receivable_valuation"],
            "CASH_MERGER_SEQUENCE_MISMATCH")
    fill, = buy["fills"]
    posting = right["merger_posting"]
    security = fill["security_id"]
    evidence = book["config"]["evidence_sha256"]
    require(fill["side"] == "buy" and posting["security_id"] == security
            and posting["evidence_sha256"] == evidence and posting["retired_units"] == fill["quantity"]
            and posting["actual_payment_at"] is None and Decimal(posting["cash_credit"]) == 0
            and posting["successor_security_id"] is None
            and initial["as_of"] == buy["as_of"] < right["as_of"] < final["as_of"]
            and buy["as_of"][:10] < posting["legal_effective_date"] <= right["as_of"][:10],
            "CASH_MERGER_POSTING_MISMATCH")
    with localcontext() as context:
        context.prec = 48
        beginning = Decimal(book["config"]["starting_cash"])
        shares, price = Decimal(fill["quantity"]), Decimal(buy["price_grid"][security])
        cost = (shares * price).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        fee = (cost / 1000).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        due = shares * Decimal(posting["gross_usd_per_share"])
        balances = (
            (initial, beginning, Decimal(0), {}, {}, Decimal(0), beginning),
            (buy, beginning - cost - fee, fee, {security: shares}, {}, Decimal(0),
             beginning - cost - fee + shares * price),
            (right, beginning - cost - fee, fee, {}, {evidence: due}, due, beginning - cost - fee + due),
            (final, beginning - cost - fee, fee, {}, {evidence: due}, due, beginning - cost - fee + due),
        )
        require(shares > 0 and due > 0 and beginning >= cost + fee
                and Decimal(fill["notional"]) == cost and Decimal(fill["fee"]) == fee
                and Decimal(posting["receivable_change"]) == due, "CASH_MERGER_ARITHMETIC_MISMATCH")
        for row, cash, fees, held, claims, total, nav in balances:
            require((Decimal(row["cash"]), Decimal(row["fees_to_date"]),
                     {key: Decimal(value) for key, value in row["positions"].items()},
                     {key: Decimal(value) for key, value in row["cash_receivables"].items()},
                     Decimal(row["cash_receivables_total"]), Decimal(row["nav_exact"]))
                    == (cash, fees, held, claims, total, nav), "CASH_MERGER_BALANCE_MISMATCH")
        require(Decimal(buy["marks"][security]) == price and not any(row["marks"] for row in (initial, right, final)),
                "CASH_MERGER_FICTITIOUS_MARK")
    return 1
