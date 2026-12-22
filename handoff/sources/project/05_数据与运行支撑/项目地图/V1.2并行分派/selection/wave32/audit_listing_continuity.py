"""Resolve a bounded same-pool SPAC continuity scenario from observed listing and quote evidence."""

import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from hashlib import file_digest
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
sys.dont_write_bytecode = True
sys.path[:0] = [str(SELECTION / "wave21"), str(SELECTION / "wave31")]
from audit_spinoff import ARCHIVE, MONTHS, OPEN_OK, ROOT, require, vendor_rows
from same_pool import settled

PINS = {
    "wave21/selected_window_seats.csv": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
    "wave24/UNRESOLVED_SEATS.csv": "d7596d5edc02310cdfcaa463d456366cef6813ca2803ee657fd01e6b619522eb",
    "wave31/moderator_04/ISOLATED_BENCHMARK.json": "30ed6c9d9d11ba77c73772ee88b3286c185311f75afc0b2d14a9596440d770f1",
    "wave31/RESULT.json": "364b20d32f2bed8ec8df5bc24d38389cbdd78d0d6f45f70caa9079b135190520",
}
ANCILLARY_ACTIONS = {
    "exchangefrom", "exchangeto", "namechangefrom", "namechangeto", "relation",
    "sicchangefrom", "sicchangeto", "spacmerger", "tickerchangefrom", "tickerchangeto",
}


def pinned(relative):
    path = SELECTION / relative
    with path.open("rb") as stream:
        digest = file_digest(stream, "sha256").hexdigest()
    require(digest == PINS[relative], f"Predecessor proof changed: {path}")
    return path


def csv_rows(relative):
    with pinned(relative).open(newline="") as stream:
        return {(r["score_month"], r["security_id"]): r for r in csv.DictReader(stream)}


def listing_open(day):
    local = datetime.fromisoformat(day + "T09:30:00").replace(tzinfo=ZoneInfo("America/New_York"))
    return local.astimezone(timezone.utc)


def audit_seat(key, row, previous, terms, identity, quotes, actions):
    month, security = key
    ticker = row["membership_ticker"]
    old, new = terms["old"], terms["new"]
    require(security == "SHARADAR:" + identity["permaticker"] and
            {old[1], new[1]}.issubset(identity["cusips"].split()), f"Listing identifiers do not match: {key}")
    require(previous["scenario_disposition"] == "UNRESOLVED" and row["modeled_quantity"] and
            row["entry_model_status"] == "MODELED_ENTRY_PASSES", f"Not a new eligible isolated case: {key}")
    entry, exit_ = (datetime.fromisoformat(row[k]) for k in ("entry_at", "exit_at"))
    trading_switch = listing_open(terms["effective"])
    require(entry <= trading_switch <= exit_, f"Listing switch outside exact interval: {key}")
    entry_listing = old if entry < trading_switch else new
    classification = "NONREDEEMING_PUBLIC_COMMON_CONTINUITY" if entry < trading_switch else "SUCCESSOR_OPEN_ENTRY"

    interval = [a for a in actions if a["ticker"] == ticker and entry.date().isoformat() <= a["date"] <= exit_.date().isoformat()]
    evidence_triples = {(a["date"], a["action"], a["contraticker"]) for a in interval}
    effective = terms["effective"]
    require({(effective, "spacmerger", "N/A"), (effective, "tickerchangefrom", old[0]),
             (effective, "tickerchangeto", new[0])}.issubset(evidence_triples) and
            all(a["action"] in ANCILLARY_ACTIONS for a in interval), f"Unmodeled interval action: {key}")
    split_rows = [a for a in actions if a["ticker"] == ticker and a["action"] == "split"]
    split = terms.get("later_split")
    factor = split[1] if split else 1
    if split:
        require(len(split_rows) == 1 and split_rows[0]["date"] == split[0] > exit_.date().isoformat() and
                split[2] in identity["cusips"].split() and
                abs(Decimal(split_rows[0]["value"]) - Decimal(1) / factor) < Decimal("0.0000001"),
                f"Unverified common normalization scale: {key}")
    else:
        require(not split_rows, f"Unexpected later split: {key}")

    endpoint_quotes = []
    for side, clock, listing in [("entry", entry, entry_listing), ("exit", exit_, new)]:
        date = clock.date().isoformat()
        require(clock == listing_open(date) and row[f"{side}_quote_ticker"] == ticker, f"Wrong open clock or ticker: {key}")
        quote = quotes[ticker, date]
        partner_open = Decimal(quote["open"])
        require(partner_open == Decimal(row[f"{side}_open"]) > 0 and
                Decimal(quote["volume"]) == Decimal(row[f"{side}_daily_volume"]) > 0
                and row[f"{side}_field_issue_mask"] == "0", f"Frozen open or daily volume differs: {key}/{side}")
        scale_residual = Decimal(quote["close"]) - Decimal(quote["closeunadj"]) * factor
        require(abs(scale_residual) <= Decimal("0.001"), f"Endpoint uses a different price scale: {key}/{side}")
        endpoint_quotes.append(dict(quote, side=side, historical_common_symbol=listing[0],
                                    historical_common_cusip=listing[1], scale_residual_usd=str(scale_residual)))
    require(endpoint_quotes[0]["scale_residual_usd"] == endpoint_quotes[1]["scale_residual_usd"] or
            all(Decimal(q["scale_residual_usd"]) == 0 for q in endpoint_quotes), f"Endpoint scale residual changed: {key}")

    with localcontext(prec=48):
        quantity, entry_px, exit_px, budget = (Decimal(row[k]) for k in
                                               ("modeled_quantity", "entry_open", "exit_open", "starting_slot_usd"))
        model = settled(quantity, entry_px, exit_px, Decimal(0), budget)
        require(model["buy_notional"] == Decimal(row["buy_notional"]) and model["buy_fee"] == Decimal(row["buy_fee"])
                and model["residual_cash_after_buy"] == Decimal(row["residual_cash_after_buy"]),
                f"Original purchase cannot be replayed: {key}")
        costs = model["buy_fee"] + model["sell_fee"]
        require(costs == 0, f"Period cost requires an amended readback: {key}")
        gross = (model["ending_value"] + costs) / budget - 1
    return {
        "score_month": month, "security_id": security, "classification": classification,
        "entry_at": row["entry_at"], "exit_at": row["exit_at"], "effective_open_at": trading_switch.isoformat(),
        "slot_weight_exact": row["slot_weight_exact"], "listing_symbol_in_vendor_archive": ticker,
        "settlement_units_on_frozen_split_normalized_scale": str(quantity),
        "start_slot_usd": str(budget), "entry_notional_usd": str(model["buy_notional"]),
        "exit_notional_usd": str(model["sell_notional"]), "entry_fee_usd": str(model["buy_fee"]),
        "exit_fee_usd": str(model["sell_fee"]), "period_cost_delta_fraction": "0",
        "benchmark_model_gross_return": format(gross, "f"), "benchmark_model_net_return": format(model["return"], "f"),
        "source": terms, "identity": identity, "quotes": endpoint_quotes,
        "in_window_vendor_actions": sorted(interval, key=lambda a: tuple(a[field] for field in ("date", "action", "contraticker"))),
        "computed_scale_factor_from_later_split": factor,
        "recorded_as_of": "2026-12-08 Australia/Melbourne",
        "prior_close_condition": previous["remaining_closure_evidence"],
        "formal_closure_needed": "Acceptance of the non-redemption/common-holding model and point-in-time sources by the formal benchmark workflow, with archived data receipt or equivalent admissible completeness evidence.",
    }


def calculate():
    before = json.loads(pinned("wave31/moderator_04/ISOLATED_BENCHMARK.json").read_text())
    wave31 = json.loads(pinned("wave31/RESULT.json").read_text())
    originals = csv_rows("wave21/selected_window_seats.csv")
    previous = csv_rows("wave24/UNRESOLVED_SEATS.csv")
    terms = json.loads((HERE / "listing_terms.json").read_text())
    selected = {}
    remaining = Counter()
    for month, period in zip(MONTHS, before["periods"], strict=True):
        for security, value in period["member_gross_returns"].items():
            if value is not None:
                continue
            remaining[month] += 1
            row = originals[month, security]
            if row["frozen_label_status"] == "action_unresolved" and row["entry_proof"] == row["exit_proof"] == OPEN_OK:
                selected[month, security] = row
    require(len(selected) == 12 and {r["membership_ticker"] for r in selected.values()} == terms.keys(),
            "Expected exact 12 unresolved action seats with both opens")

    tickers = sorted(terms)
    quote_dates = sorted({r[k][:10] for r in selected.values() for k in ("entry_at", "exit_at")})
    identity_rows, identity_ref = vendor_rows("tickers", ["ticker", "permaticker", "cusips", "name", "exchange"],
                                              [("table", "==", "stocks"), ("ticker", "in", tickers)])
    identities = {r["ticker"]: r for r in identity_rows}
    require(len(identities) == len(identity_rows) == 11, "Unexpected stable listing key count")
    action_fields = ["ticker", "date", "action", "contraticker", "value"]
    actions, action_ref = vendor_rows("actions", action_fields, [
        [("ticker", "in", tickers), ("date", ">=", quote_dates[0]), ("date", "<=", quote_dates[-1])],
        [("ticker", "in", tickers), ("date", ">", quote_dates[-1]), ("action", "==", "split")],
    ])
    quote_rows, quote_ref = vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj", "lastupdated"],
                                       [("ticker", "in", tickers), ("date", "in", quote_dates)])
    quotes = {(q["ticker"], q["date"]): q for q in quote_rows}
    require(len(quotes) == len(quote_rows), "Duplicate quoted security/date")
    overlays = [audit_seat(k, row, previous[k], terms[row["membership_ticker"]],
                          identities[row["membership_ticker"]], quotes, actions) for k, row in sorted(selected.items())]
    delta_by_month = Counter(row["score_month"] for row in overlays)
    after = {m: remaining[m] - delta_by_month[m] for m in MONTHS}
    require(list(remaining.values()) == [15, 17, 13] and list(after.values()) == [10, 12, 11],
            "Unexpected isolated unknown seat change")
    return {
        "status": "TWELVE_ISOLATED_LISTING_CONTINUITY_SEATS_REPLAYED",
        "window": wave31["window"], "formal_returns_added": 0, "formal_unknown_total": wave31["formal_unknown_total"],
        "isolated_before": dict(remaining), "isolated_after": after,
        "isolated_before_and_after_totals": [sum(remaining.values()), sum(after.values())],
        "remaining_classes": {"action_missing_exit": 12, "frozen_label_missing_quote": 3,
                              "valid_label_with_open_or_volume_gap": 18},
        "unique_securities": len(identities), "seat_counts_by_classification": dict(Counter(r["classification"] for r in overlays)),
        "isolated_overlays": overlays, "input_pins_sha256": PINS,
        "licensed_archive": {"terms": str((ARCHIVE / "DATA_HANDOFF.md").relative_to(ROOT)),
                             "tickers": identity_ref, "actions": action_ref, "stocks": quote_ref},
        "rounding": "Use the original virtual quantity, cent rounding per modeled amount and 10 bp per side. Listed prices are same-scale end points. These are isolated historical marks, with no actual fills, redemption instructions or custody receipts.",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true", help="Create RESULT.json exclusively")
    args = parser.parse_args()
    payload = json.dumps(calculate(), ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    path = HERE / "RESULT.json"
    if args.write:
        with path.open("x", encoding="utf-8") as stream:
            stream.write(payload)
    else:
        require(path.read_text(encoding="utf-8") == payload, "RESULT.json differs from deterministic recomputation")
        print("PASS 12 isolated same-pool seats, remaining 45 -> 33, formal unknown 68")


if __name__ == "__main__":
    main()
