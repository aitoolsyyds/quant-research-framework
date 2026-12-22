"""Independently re-open data and recompute the conditional return as a fraction."""
from collections import Counter
from datetime import date
from fractions import Fraction
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


QUOTE_SHA = "f82a4727b8366b9b51b83dffac85637e2b8d7d20dd2bd1408017a7870c0390d3"
# Period, stable ID, historic shares, legal close, first successor open day, and
# independent frozen entry and exit opening price transcription in integer cents.
EXPECTED = [
    ("202105", 110580, "THBR", "INDI", "2021-06-10", "2021-06-11", 1012, 980),
    ("202105", 111121, "CRSA", "LVOX", "2021-06-18", "2021-06-22", 1014, 838),
    ("202105", 631234, "HEC", "TALK", "2021-06-22", "2021-06-23", 996, 844),
    ("202105", 631917, "CAPA", "QSI", "2021-06-10", "2021-06-11", 1038, 1257),
    ("202106", 111116, "THCB", "MVST", "2021-07-23", "2021-07-26", 1363, 941),
    ("202106", 632368, "LCY", "HLMN", "2021-07-14", "2021-07-15", 1239, 1235),
    ("202106", 632691, "RSVA", "ENVX", "2021-07-14", "2021-07-15", 2396, 1670),
    ("202106", 632764, "GHVI", "MTTR", "2021-07-22", "2021-07-23", 1624, 1582),
]
WINDOW = {"202105": ("2021-06-01", "2021-07-01"), "202106": ("2021-07-01", "2021-08-02")}
ACCOUNT_UNKNOWN = ("actual_account_election", "actual_securities_credited_at",
                   "actual_open_exit_fill_at", "actual_cash_available_at")


def ensure(condition, message):
    if not condition:
        raise ValueError(message)


def verified_bytes(reference):
    raw = Path(reference["path"]).read_bytes()
    ensure(sha256(raw).hexdigest() == reference["sha256"], f"SHA changed: {reference['path']}")
    ensure(len(raw) == reference["bytes"], f"Length changed: {reference['path']}")
    return raw


def primary_key(row):
    return row["period"], row["security_id"]


def verify(report, market):
    marks = {primary_key(row): row for row in report["overlays"]}
    ensure(len(marks) == len(report["overlays"]) == 8, "Unexpected estimate count")
    checks = []
    for period, sid, old, new, legal, first, p0, p1 in EXPECTED:
        security = f"SHARADAR:{sid}"
        row = marks[period, security]
        lo, hi = WINDOW[period]
        ensure(row["entry"]["historical_ticker"] == old and row["exit"]["historical_ticker"] == new
               and row["legal_close_date"] == legal and row["first_successor_open_at"] == first + "T13:30:00+00:00"
               and row["original_label_state"] == "action_unresolved" and row["original_forward_return"] is None,
               f"{security} lost original state or issuer timeline")
        for role, day, cents in (("entry", lo, p0), ("exit", hi, p1)):
            booked = row[role]
            actual = market[sid, day]
            ensure({k: booked["raw_frozen_open_row"][k] for k in actual} == actual
                   and booked["opening_at_utc"] == day + "T13:30:00+00:00"
                   and Fraction(booked["nominal_open_usd"]) == Fraction(cents, 100)
                   and Fraction(str(actual["open"])) == Fraction(cents, 100)
                   and booked["nominal_to_snapshot_share_multiplier"] == "1"
                   and actual["ticker"] == new and actual["close"] == actual["closeunadj"]
                   and not actual["zero_volume"] and actual["field_issue_mask"] == 0,
                   f"{security} {role} opening audit failed")
        expected = Fraction(p1 - p0, p0)
        ensure(Fraction(row["ratio"]) == 1 and Fraction(row["cash_in_continuation_business_terms_usd"]) == 0
               and Fraction(row["position_economic_mark_at_horizon_usd"]) == Fraction(p1, 100)
               and abs(Fraction(row["gross_economic_return_decimal"]) - expected) < Fraction(1, 10**37)
               and all(row[key] is None for key in ACCOUNT_UNKNOWN)
               and row["use_in_signal_or_research_feature"] is False,
               f"{security} stock/cash arithmetic or observed execution conflict")
        checks.append({"period": period, "security_id": security, "old_share_open_cents": p0,
                       "successor_share_open_cents": p1, "exact_return_fraction": str(expected),
                       "observed_account_activity": None})
    excluded = {(p, s) for p, s in (item.split("/") for item in report["prior_SPAC_separate"])}
    gap_rows = report["remaining_SPAC"]
    unpriced = {primary_key(row) for row in gap_rows}
    ensure(len(unpriced) == len(gap_rows) == 28 and len(excluded) == 3
           and not unpriced & marks.keys() and not unpriced & excluded and not marks.keys() & excluded
           and all(row["research_estimate"] is None for row in gap_rows)
           and report["denominators"] == {"202104": 2848, "202105": 2913, "202106": 2957}
           and report["remaining_if_new_wave_applied_without_three_prior_SPAC"] == 54
           and report["remaining_all_routes_if_combined"] == 51
           and report["remaining_combined_by_period"] == {"202104": 6, "202105": 22, "202106": 23}
           and report["full_same_pool_return"] is None, "Wrong denominator or gap inventory")
    return checks


def main():
    first, second = map(Path, sys.argv[1:])
    raw = first.read_bytes()
    ensure(raw == second.read_bytes(), "Two generation runs differ")
    report = json.loads(raw)
    refs = report["inputs"]
    flat = [ref for name, ref in refs.items() if name != "label_files"]
    flat.extend(refs["label_files"].values())
    flat.extend(row["exchange_notice"] for row in report["overlays"])
    for ref in flat:
        verified_bytes(ref)
    price_bytes = verified_bytes(refs["quotes"])
    ensure(sha256(price_bytes).hexdigest() == QUOTE_SHA, "Unexpected frozen market snapshot")
    ids = [sid for _, sid, *_ in EXPECTED]
    days = sorted({date.fromisoformat(x) for x in ("2021-06-01", "2021-07-01", "2021-08-02")})
    data = pq.read_table(BytesIO(price_bytes), columns=["permaticker", "date", "ticker", "open", "close",
                         "closeunadj", "zero_volume", "field_issue_mask"],
                         filters=[("permaticker", "in", ids), ("date", "in", days)],
                         use_threads=False, pre_buffer=False).to_pylist()
    market = {(row["permaticker"], str(row["date"])): dict(row, date=str(row["date"])) for row in data}
    ensure(len(data) == len(market), "Ambiguous frozen quote key")
    checks = verify(report, market)
    print(json.dumps({"status": "PASS", "reopened_input_hashes": len(flat),
                      "exact_arithmetic_cases": checks, "independent_opening_rows_checked": 2*len(checks),
                      "all_output_sha256": sha256(raw).hexdigest(),
                      "remaining_SPAC_by_primary_need": dict(Counter(row["remaining_need"] for row in report["remaining_SPAC"]))},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
