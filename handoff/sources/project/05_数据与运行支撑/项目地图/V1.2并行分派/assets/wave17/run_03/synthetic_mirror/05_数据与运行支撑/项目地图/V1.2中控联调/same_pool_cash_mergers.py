"""Bind five disclosed cash merger entitlements to frozen economic label windows."""
from datetime import date
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path

from audit_same_pool_gaps import HERE, audit, parquet, require, file_sha


# These dates describe effectiveness, which can follow the vendor's last trade date.
TERMS = (
    ("202104", 191286, "TPCO", "2021-05-24", "17.25",
     "https://www.sec.gov/Archives/edgar/data/1593195/000095010321007779/dp151625_sc13e3a-3.htm"),
    ("202104", 194679, "GFN", "2021-05-25", "19.00",
     "https://www.sec.gov/Archives/edgar/data/1342287/000134228721000039/gfn-20210525.htm"),
    ("202104", 199017, "AEGN", "2021-05-17", "30.00",
     "https://www.sec.gov/Archives/edgar/data/353020/000094787121000571/ss275206_8k.htm"),
    ("202105", 194533, "HWCC", "2021-06-15", "5.30",
     "https://www.sec.gov/Archives/edgar/data/1356949/000135694921000011/xslF345X03/primary_doc.xml"),
    ("202105", 195247, "CATM", "2021-06-21", "39.00",
     "https://www.sec.gov/Archives/edgar/data/1671013/000110465921083463/tm2119314d2_8k.htm"),
)


def build():
    trace = audit()
    gaps = {(row["period"], row["security_id"]): row for row in trace["gaps"]}
    selected = {(period, f"SHARADAR:{sid}"): gaps[period, f"SHARADAR:{sid}"]
                for period, sid, *_ in TERMS}
    securities = [sid for _, sid, *_ in TERMS]
    entry_dates = sorted({date.fromisoformat(row["entry"]) for row in selected.values()})
    quotes = parquet(trace["sources"]["quotes"],
                     ["permaticker", "date", "open", "close", "closeunadj", "zero_volume", "ticker"],
                     [("permaticker", "in", securities), ("date", "in", entry_dates)])
    quote_grid = {(row["permaticker"], row["date"].isoformat()): row for row in quotes}
    require(len(quote_grid) == len(quotes), "DUPLICATE_EFFECTIVE_ENTRY_QUOTE")
    sources = parquet(trace["sources"]["actions"],
                      ["permaticker", "date", "action", "ticker", "value", "official_unittype"],
                      [("permaticker", "in", securities), ("action", "==", "acquisitioncash")])
    overlays = []
    for period, sid, symbol, effective, amount, sec in TERMS:
        security = f"SHARADAR:{sid}"
        original = selected[period, security]
        entry, end = original["entry"], original["exit_at"]
        require(original["label_status"] == "action_unresolved" and original["missing_open_sides"] == ["exit"]
                and entry < effective < end and not original["fixed_exceptions"], "MERGER_WINDOW_WRONG")
        actions = original["actions"]
        require({row["action"] for row in actions} == {"delisted", "acquisitioncash", "acquisitionby"},
                "ADDITIONAL_ECONOMIC_EVENTS_REQUIRE_REVIEW")
        vendor, = [row for row in sources if row["permaticker"] == sid and entry < row["date"] < end]
        value = Decimal(amount)
        require(vendor["ticker"] == symbol and vendor["official_unittype"] == "USD/share"
                and Decimal(vendor["value"]) == value, "VENDOR_DISAGREES_WITH_OFFICIAL_CONSIDERATION")
        quote = quote_grid[sid, entry]
        opening = Decimal(str(quote["open"]))
        normalized, native = Decimal(str(quote["close"])), Decimal(str(quote["closeunadj"]))
        require(quote["ticker"] == symbol and not quote["zero_volume"] and opening > 0
                and normalized == native and native > 0, "ENTRY_UNIT_REQUIRES_ACTION_ADJUSTMENT_REVIEW")
        represented = value / opening - 1
        exact = Fraction(value) / Fraction(opening) - 1
        require(abs(exact - Fraction(represented)) < Fraction(1, 10**25), "EXACT_RETURN_DISAGREEMENT")
        overlays.append(dict(period=period, security_id=security, ticker=symbol, original_state="action_unresolved",
                             entry_date=entry, horizon_exit_date=end, legal_effective_date=effective,
                             vendor_event_date=vendor["date"], adjusted_entry_open_usd=str(opening),
                             entry_close_unit_ratio="1", disclosed_cash_per_share_usd=str(value),
                             gross_economic_return=str(represented), exact_return_fraction=str(exact),
                             issuer_filing=sec, payment_or_broker_cash_available_at=None,
                             scope="uncontested_public_common_holding_before_event_gross_economic_receivable"))
    candidate_baseline = json.loads((HERE / "historical_same_pool_bound.json").read_bytes())
    wealth = Decimal(1)
    for row in candidate_baseline["periods"]:
        bump = sum((Decimal(item["gross_economic_return"]) + 1 for item in overlays
                    if item["period"] == row["period"]), Decimal(0)) / row["eligible"]
        wealth *= 1 + Decimal(row["missing_labels_lose_all_lower_bound"]) + bump
    return dict(status="FIVE_SEPARATE_CASH_ENTITLEMENT_ESTIMATES_VERIFIED", overlays=overlays,
                scope="isolated_undiscounted_economic_receivables_no_reinvestment",
                baseline_evidence_sha256=file_sha(HERE / "historical_same_pool_bound.json"),
                revised_benchmark_zero_cost_lower_bound=str(wealth - 1),
                remaining_original_label_gaps=81 - len(overlays),
                policy="Hold ordinary shares without dissenter appraisal; count gross contractual cash as receivable at the fixed horizon. Actual clearing or broker credit time is outside this calculation.")


if __name__ == "__main__":
    print(json.dumps(build(), ensure_ascii=False, indent=2, allow_nan=False))
