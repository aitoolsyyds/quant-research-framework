"""Reopen frozen prices and reproduce eight legal-class economic marks exactly."""
from collections import Counter
from datetime import date
from fractions import Fraction
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


# Manually transcribed from frozen opening rows, legal filings and exchange notices.
# Stable ID, period, entrant and successor tickers, two snapshot opens (USD),
# historic shares per frozen share, and legal and market dates.
MANUAL = [
    (631631,"202105","RACA","PNT","10.39","10.30",1,"2021-06-30","2021-07-01"),
    (631787,"202105","HOL","ASTR","151.53","184.50",15,"2021-06-30","2021-07-01"),
    (631868,"202105","FTOC","PAYO","10.00","10.55",1,"2021-06-25","2021-06-28"),
    (632009,"202105","ACTC","PTRA","18.80","17.28",1,"2021-06-14","2021-06-15"),
    (632034,"202105","FTIV","PWP","12.63","13.01",1,"2021-06-24","2021-06-25"),
    (631754,"202106","NHIC","EVLV","10.10","8.30",1,"2021-07-16","2021-07-19"),
    (632741,"202106","NEBC","ROVR","9.99","12.00",1,"2021-07-30","2021-08-02"),
    (632770,"202106","ROCC","RSVR","9.93","9.08",1,"2021-07-28","2021-07-29"),
]
WINDOW = {"202105":("2021-06-01","2021-07-01"),"202106":("2021-07-01","2021-08-02")}
QUOTE_SHA = "f82a4727b8366b9b51b83dffac85637e2b8d7d20dd2bd1408017a7870c0390d3"


def insist(condition, message):
    if not condition:
        raise ValueError(message)


def verify_bytes(reference):
    raw = Path(reference["path"]).read_bytes()
    insist(len(raw) == reference["bytes"] and sha256(raw).hexdigest() == reference["sha256"],
           f"Input was changed: {reference['path']}")
    return raw


def key(row):
    return row["period"],row["security_id"]


def verify(report, grid, previous):
    overlays = report["resolved_from_previous_51"]
    results = {key(row): row for row in overlays}
    insist(len(results) == len(overlays) == len(MANUAL), "Expected eight distinct cases")
    verified = []
    at_boundary = set()
    for sid,period,old,new,open0,open1,unit,close,market in MANUAL:
        stable = f"SHARADAR:{sid}"
        row = results[period,stable]
        start,end = WINDOW[period]
        entry,exit = row["entry"],row["exit"]
        insist(row["legal_close_date"] == close
               and row["exchange_first_successor_open_at"] == market + "T13:30:00+00:00"
               and entry["historical_ticker"] == old and exit["historical_ticker"] == new
               and row["first_successor_open_is_target_horizon"] is (market == end)
               and row["original_label_state"] == "action_unresolved" and row["original_forward_return"] is None,
               f"Wrong historical equity or boundary for {new}")
        if market == end:
            at_boundary.add(new)
        for endpoint,day,opening in ((entry,start,open0),(exit,end,open1)):
            raw = grid[sid,day]
            insist({field:endpoint["frozen_row"][field] for field in raw} == raw
                   and endpoint["time"] == day + "T13:30:00+00:00"
                   and Fraction(str(raw["open"])) == Fraction(opening)
                   and Fraction(str(raw["closeunadj"]))/Fraction(str(raw["close"])) == Fraction(1,unit)
                   and Fraction(endpoint["nominal_2021_open_usd"]) == Fraction(opening)/unit
                   and Fraction(endpoint["frozen_units_per_nominal_unit_exact"]) == Fraction(1,unit)
                   and raw["field_issue_mask"] == 0 and not raw["zero_volume"],
                   f"Original source or share unit was mismatched for {new}")
        start_nominal, end_nominal = Fraction(open0)/unit, Fraction(open1)/unit
        exact = end_nominal / start_nominal - 1
        insist(Fraction(row["contractual_successor_nominal_units"]) == 1
               and Fraction(row["cash_in_continuing_share_usd"]) == 0
               and Fraction(row["economic_mark_per_old_nominal_public_share_usd"]) == end_nominal
               and Fraction(row["economic_mark_per_old_frozen_portfolio_unit_usd"]) == Fraction(open1)
               and abs(Fraction(row["gross_economic_return_decimal"]) - exact) < Fraction(1, 10**37)
               and all(row[field] is None for field in ("actual_securities_delivered_at","actual_exit_fill_at",
                      "cash_available_at","actual_account_redemption_election")),
               f"Bad economic arithmetic or unsupported account result for {new}")
        verified.append({"period":period,"security_id":stable,"old_open_nominal_exact":str(start_nominal),
                         "successor_open_nominal_exact":str(end_nominal),"gross_return_exact":str(exact)})
    insist(at_boundary == {"PNT","ASTR","ROVR"}, "Wrong first-session horizon cases")
    before = {key(row) for row in previous["remaining_SPAC"]}
    after = {key(row) for row in report["remaining_SPAC"]}
    actual_remaining = report["remaining_all"]
    c = report["coverage"]
    insist(len(before) == 28 and before - results.keys() == after and len(after) == 20
           and len(actual_remaining) == len({key(row) for row in actual_remaining}) == 43
           and not {key(row) for row in actual_remaining} & results.keys()
           and Counter(row["period"] for row in actual_remaining) == {"202104":6,"202105":17,"202106":20}
           and c["frozen_missing_original"] == c["original_missing_now"] == 81
           and c["ordinary_action_supplemental_economic_marks"] == 19
           and c["remaining_after_ordinary_only"] == 62
           and c["SPAC_conditioned_economic_marks_with_wave"] == 19
           and c["economic_coverage_with_both_supplement_types"] == 8675
           and c["frozen_valid_total"] == 8637 and c["frozen_eligible_total"] == 8718
           and c["full_benchmark_return"] is None,
           "Gap counts mixed frozen coverage and policy scenarios")
    return verified


def main():
    a,b = map(Path,sys.argv[1:])
    raw = a.read_bytes()
    insist(raw == b.read_bytes(),"Separate executions disagree")
    report = json.loads(raw)
    refs = report["inputs"]
    inputs = [ref for name,ref in refs.items() if name != "labels"] + list(refs["labels"].values())
    inputs += [row["exchange_notice"] for row in report["resolved_from_previous_51"]]
    inputs += [row["split_basis"]["official_split_notice"] for row in report["resolved_from_previous_51"]
               if row["split_basis"]]
    for ref in inputs:
        verify_bytes(ref)
    prices = verify_bytes(refs["quotes"])
    insist(sha256(prices).hexdigest() == QUOTE_SHA,"Unexpected source dataset")
    dates = sorted({date.fromisoformat(d) for bounds in WINDOW.values() for d in bounds})
    quotes = pq.read_table(BytesIO(prices),columns=["permaticker","date","ticker","open","close","closeunadj",
                                                    "field_issue_mask","zero_volume"],
                           filters=[("permaticker","in",[row[0] for row in MANUAL]),("date","in",dates)],
                           use_threads=False,pre_buffer=False).to_pylist()
    grid = {(row["permaticker"],str(row["date"])):dict(row,date=str(row["date"])) for row in quotes}
    insist(len(grid) == len(quotes),"Ambiguous quote source")
    checks = verify(report,grid,json.loads(verify_bytes(refs["wave7_SPAC_recheck"])))
    print(json.dumps({"status":"PASS","immutable_inputs_reopened":len(inputs),"opening_price_checks":16,
                      "first_session_horizon_checks":3,"split_bridge_checks":1,"case_checks":checks,
                      "repeated_overlay_sha256":sha256(raw).hexdigest()},indent=2))


if __name__ == "__main__":
    main()
