"""Recompute one isolated, per-slot due-bill scenario from pinned inputs."""

import argparse
import csv
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP, localcontext
from hashlib import file_digest
import json
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
ARCHIVE = ROOT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
PINS = {
    "wave21/coverage_census.json": "6dfffce8c7114e550b238593066646b35a132e417471b2be8aeb97be74310323",
    "wave21/selected_window_seats.csv": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
    "wave30/ISOLATED_04_BENCHMARK.json": "e4f58bf35e017b23c1ea416aeb5677d155d9376796de867ddf5b1e416aaccecb",
    "wave30/ACTUAL_EVIDENCE.json": "419befbe4ca5a6025d26d93e49016540333994ff0a2de64e7818860e45d30f44",
}
MONTHS = ("202012", "202101", "202102")
KEY = ("202101", "SHARADAR:195658")
CHILD = "SHARADAR:633203"
OPEN_OK = "POSITIVE_FROZEN_DAILY_OPEN"
SOURCES = {
    "nasdaq_alert": {
        "url": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-5",
        "document": "ECA2021-5, updated registration effective",
        "record_date": "2021-01-25",
        "distribution_date": "2021-02-01",
        "ex_date": "2021-02-02",
        "due_bill_redemption_date": "2021-02-03",
        "ratio": "1 CGNT ordinary share per VRNT common share",
        "ex_distribution_line": "VRNTV / 92343X118",
    },
    "sec_registration": {
        "url": "https://www.sec.gov/Archives/edgar/data/1824814/000119312521008526/d52351d20fr12ba.htm",
        "section": "Trading Between the Record Date and the Distribution Date",
        "finding": "Regular-way VRNT transfers the entitlement through February 1, including after the record date.",
    },
    "sec_completion": {
        "url": "https://www.sec.gov/Archives/edgar/data/1824814/000119312521024709/d113754d6k.htm",
        "section": "Completion of Spin-Off",
        "effective_at": "2021-02-01T22:01:00Z",
    },
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def pinned(relative):
    path = HERE.parent / relative
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    require(sha == PINS[relative], f"Published input changed: {path}")
    return path


def vendor_rows(dataset_name, columns, filters):
    path = ARCHIVE / "clean" / f"{dataset_name}.parquet"
    audit_path = path.with_suffix(".audit.json")
    audit = json.loads(audit_path.read_text())
    require(path.stat().st_size == audit["parquet_bytes"], f"Vendor archive size drift: {path}")
    rows = pq.read_table(path, columns=columns, filters=filters,
                         use_threads=False, pre_buffer=False).to_pylist()
    return rows, {
        "path": str(path.relative_to(ROOT)), "audit": str(audit_path.relative_to(ROOT)),
        "archive_sha256_declared_by_source_audit": audit["parquet_sha256"],
    }


def census(rows, wave30, omit=None):
    results = {}
    for month, period in zip(MONTHS, wave30["periods"], strict=True):
        returns = period["member_gross_returns"]
        require(set(returns) == set(period["eligibility"]["members"]), f"Membership drift: {month}")
        counts = Counter()
        for security, value in returns.items():
            row = rows[month, security]
            require(row["entry_at"] == period["start_at"] and row["exit_at"] == period["end_at"],
                    f"Window clock drift: {month}/{security}")
            if value is not None or (month, security) == omit:
                continue
            if row["frozen_label_status"] == "action_unresolved":
                suffix = "both_opens" if row["entry_proof"] == row["exit_proof"] == OPEN_OK else "missing_exit"
                counts[f"action_unresolved_{suffix}"] += 1
            elif row["frozen_label_status"] == "missing_quote":
                counts["frozen_label_missing_quote"] += 1
            else:
                require(row["frozen_label_status"] == "valid", "Unexpected frozen label")
                counts["valid_label_with_open_or_volume_gap"] += 1
        results[month] = {"frozen_seats": len(returns), "unknown_seats": sum(counts.values()),
                          "unknown_by_class": dict(sorted(counts.items()))}
    return results


def calculate():
    base = json.loads(pinned("wave21/coverage_census.json").read_text())
    evidence = json.loads(pinned("wave30/ACTUAL_EVIDENCE.json").read_text())
    wave30 = json.loads(pinned("wave30/ISOLATED_04_BENCHMARK.json").read_text())
    with pinned("wave21/selected_window_seats.csv").open(newline="") as stream:
        selected = list(csv.DictReader(stream))
    rows = {(row["score_month"], row["security_id"]): row for row in selected}
    require(len(rows) == len(selected) == base["selected"]["frozen_mother_seat_months"] == 7899,
            "Frozen seat coverage changed")
    require(base["selected"]["order"] == evidence["benchmark_window"] == 36 and evidence["formal_return_added"] == 0,
            "Wrong prior window or formally altered predecessor")
    before, after = census(rows, wave30), census(rows, wave30, omit=KEY)
    require([before[m]["unknown_seats"] for m in MONTHS] == [15, 18, 13] and
            [after[m]["unknown_seats"] for m in MONTHS] == [15, 17, 13], "Wrong isolated seat delta")

    seat = rows[KEY]
    require(seat["entry_proof"] == seat["exit_proof"] == OPEN_OK and
            seat["frozen_label_status"] == "action_unresolved" and
            seat["entry_model_status"] == "MODELED_ENTRY_PASSES" and
            wave30["periods"][1]["member_gross_returns"][KEY[1]] is None, "Original seat did not match")
    identities, identity_source = vendor_rows("tickers", ["ticker", "permaticker", "exchange", "cusips"],
                                              [("table", "==", "stocks"), ("ticker", "in", ["VRNT", "CGNT"])])
    require(sorted((r["ticker"], r["permaticker"], r["cusips"], r["exchange"]) for r in identities) ==
            [("CGNT", "633203", "M25133105", "NASDAQ"), ("VRNT", "195658", "92343X100", "NASDAQ")],
            "Vendor identity mismatch")
    entry_date, exit_date = seat["entry_at"][:10], seat["exit_at"][:10]
    actions, action_source = vendor_rows("actions", ["ticker", "date", "action", "contraticker", "value"],
                                        [("ticker", "in", ["VRNT", "CGNT"]), ("date", ">", entry_date),
                                         ("date", "<=", exit_date)])
    economic_actions = sorted((r["ticker"], r["action"], r["contraticker"], r["value"], r["date"]) for r in actions
                              if r["action"] not in {"tickerchangefrom", "tickerchangeto"})
    require(economic_actions == [
        ("CGNT", "spunofffrom", "VRNT", "1.0", "2021-02-02"),
        ("VRNT", "spinoff", "CGNT", "1.0", "2021-02-02"),
        ("VRNT", "spinoffdividend", "CGNT", "28.0", "2021-02-02"),
    ], "Unexpected economic action; child valuation may require another cash/security leg")

    fields = ["ticker", "date", "open", "volume", "close", "closeunadj", "closeadj", "lastupdated"]
    quotes, quote_source = vendor_rows("stocks", fields, [
        [("ticker", "==", "VRNT"), ("date", "in", [entry_date, exit_date])],
        [("ticker", "==", "CGNT"), ("date", "==", exit_date)],
    ])
    quote_map = {(row["ticker"], row["date"]): row for row in quotes}
    require(len(quotes) == len(quote_map) == 3 and all(
        Decimal(q["open"]) > 0 and Decimal(q["volume"]) > 0 and q["close"] == q["closeunadj"] for q in quotes),
        "Quote missing, duplicate, nonpositive, or split mismatch")
    entry, parent_exit, child_exit = [Decimal(quote_map[key]["open"]) for key in
                                     [("VRNT", entry_date), ("VRNT", exit_date), ("CGNT", exit_date)]]
    require((entry, parent_exit) == (Decimal(seat["entry_open"]), Decimal(seat["exit_open"])) and
            all(Decimal(quote_map["VRNT", date]["volume"]) == Decimal(seat[key])
                for date, key in [(entry_date, "entry_daily_volume"), (exit_date, "exit_daily_volume")]),
            "Parent quotes differ from the frozen accepted opens")
    require(quote_map["VRNT", entry_date]["closeadj"] != quote_map["VRNT", entry_date]["closeunadj"],
            "Expected original cum-distribution price basis")

    with localcontext(prec=48):
        budget, units = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
        buy, sell_parent, sell_child = [cents(units * p) for p in (entry, parent_exit, child_exit)]
        fees = [cents(amount * Decimal("0.001")) for amount in (buy, sell_parent, sell_child)]
        require(buy == Decimal(seat["buy_notional"]) and fees[0] == Decimal(seat["buy_fee"]) and
                budget - buy - fees[0] == Decimal(seat["residual_cash_after_buy"]) and sum(fees) == 0,
                "Frozen model accounting or period fee delta changed")
        ending_gross = budget - buy + sell_parent + sell_child
        overlay = {
            "score_month": KEY[0], "security_id": KEY[1], "entitlement_security_id": CHILD,
            "old_weight": seat["slot_weight_exact"], "entry_at": seat["entry_at"], "exit_at": seat["exit_at"],
            "starting_slot_usd": str(budget), "virtual_parent_and_child_units_each": str(units),
            "buy_usd": str(buy), "parent_exit_usd": str(sell_parent), "child_exit_usd": str(sell_child),
            "entry_parent_exit_child_exit_fees_usd": [str(fee) for fee in fees],
            "benchmark_model_gross_return": str(ending_gross / budget - 1),
            "benchmark_model_net_return": str((ending_gross - sum(fees)) / budget - 1),
            "unrounded_economic_return_per_parent_share": str((parent_exit + child_exit) / entry - 1),
        }
    formal_by_month = {m: base["periods"][m]["slot_states"]["UNKNOWN_SLOT"] for m in MONTHS}
    return {
        "status": "ISOLATED_SPINOFF_SEAT_RECONSTRUCTED",
        "public_sources_checked_local_date": "2026-12-08",
        "window": base["selected"],
        "formal_unknown_by_month": formal_by_month, "formal_unknown_total": sum(formal_by_month.values()),
        "formal_returns_added": 0,
        "isolated_before": before, "isolated_after": after,
        "isolated_unknown_totals_before_after": [46, 45],
        "isolated_overlay": overlay,
        "public_sources": SOURCES,
        "licensed_archive": {
            "terms": str((ARCHIVE / "DATA_HANDOFF.md").relative_to(ROOT)),
            "quotes": quote_source, "actions": action_source, "identities": identity_source,
        },
        "observed_quotes": sorted(quotes, key=lambda row: (row["date"], row["ticker"])),
        "observed_economic_actions": economic_actions,
        "input_pins_sha256": PINS,
        "scope_notes": [
            "CGNT is an economic entitlement leg of the original VRNT seat; the frozen member set is preserved.",
            "The licensed source proves vendor session opens, not actual execution or prior project ingestion.",
            "The virtual fractional child position is marked pro rata. Actual sub-share settlement or cash in lieu is unproven.",
            "The vendor spinoffdividend value is the price-adjustment representation of this same spin-off and is not a second payment.",
            "The source checksums for the full Parquet files are read from their source audits; this script reads and verifies the bounded rows and archive sizes.",
        ],
    }


def cents(value):
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true", help="Create RESULT.json exclusively")
    args = parser.parse_args()
    payload = json.dumps(calculate(), ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    target = HERE / "RESULT.json"
    if args.write:
        with target.open("x", encoding="utf-8") as stream:
            stream.write(payload)
    else:
        require(target.read_text(encoding="utf-8") == payload, "RESULT.json does not match independent recomputation")
        print("PASS wave31 one isolated seat; isolated unknown 46 -> 45; formal unknown 68")


if __name__ == "__main__":
    main()
