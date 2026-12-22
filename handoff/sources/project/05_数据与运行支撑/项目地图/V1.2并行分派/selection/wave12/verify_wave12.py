"""Check the public record extracts, bound input bytes and unresolved outcomes offline."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent


def require(ok, failure):
    if not ok:
        raise ValueError(failure)


def load(path):
    return json.loads(Path(path).read_text())


def check_refs(value):
    if {"sha256", "path", "bytes"} <= value.keys():
        target = Path(value["path"])
        with target.open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
        require(target.stat().st_size == value["bytes"] and digest == value["sha256"], f"artifact drift: {target}")
        return 1
    return sum(check_refs(child) for child in value.values() if isinstance(child, dict))


def main():
    report = load(HERE / "cutoff_review.json")
    ref_count = check_refs(report["inputs"])
    prior = load(report["inputs"]["prior_cash"]["path"])
    public = load(report["inputs"]["public_capture"]["path"])
    actual = {(row["period"], row["security_id"]): row for row in report["findings"]}
    expected = {(period, row["security_id"]) for period, group in prior["periods"].items()
                for row in group["remaining_unknown_seats"]}
    require(len(actual) == len(report["findings"]) == 16 and actual.keys() == expected, "scope mismatch")
    require(Counter(period for period, _ in actual) == {"202105":6,"202106":10}, "window counts")
    require(report["coverage"]["strict_frozen_labels_unknown"] == 81
            and report["coverage"]["formal_same_pool_return"] is None
            and report["coverage"]["formal_increment"] == report["coverage"]["new_admissible_research_marks"] == 0,
            "coverage or returns")
    for row in actual.values():
        require(not row["permitted_exact_gap_price_obtained"] and all(row[field] is None for field in
                ("formal_stock_label_return","new_admissible_research_mark","actual_account_entry_fill_at",
                 "actual_account_delivery_or_cash_credit_at")), "unknown coerced to economic value or fill")
    opening_warrants = {
        ("2021-07-01", "ASTRW"): 53052, ("2021-07-01", "TALKW"): 21751, ("2021-07-01", "MYPSW"): 15152,
        ("2021-08-02", "AVPTW"): 41174, ("2021-08-02", "RSVRW"): 12103,
        ("2021-08-02", "ENVXW"): 6466, ("2021-08-02", "CYXTW"): 27207,
    }
    observed_warrant_day = {}
    no_entry_symbols = set()
    for row in actual.values():
        if "required_exact_successor_warrant_open" not in row["details"]:
            continue
        entry, warrant = row["normal_hours_activity"]
        require(row["details"]["required_exact_successor_warrant_open"] is None
                and not warrant["counts_as_exact_open_evidence"], "incorrect warrant open admission")
        observed_warrant_day[(warrant["date"], warrant["historical_symbol"])] = int(warrant["record"]["raw_row"].split("|")[4])
        if entry["record"] is None and row["entry_vendor_bar"]["zero_volume"]:
            no_entry_symbols.add(entry["historical_symbol"])
    require(observed_warrant_day == opening_warrants and no_entry_symbols == {"ACACU","ROCCU"}, "unit activity")
    gnrs = actual["202105","SHARADAR:110115"]["normal_hours_activity"][-1]
    require(gnrs["record"]["raw_row"] == "20210701|GNRS|45594|0|74208|O"
            and gnrs["record"] == public["finra"]["FORFshvol20210701"]["queries"]["GNRS"], "GNRS ORF")
    require(actual["202105","SHARADAR:111074"]["exit_vendor_bar"] ==
            actual["202106","SHARADAR:111074"]["entry_vendor_bar"], "Watford cutoff identity")
    require(datetime.fromisoformat(report["public_filing_timestamps"]["fcac_form8a"]["accepted_et"]).hour == 17
            and datetime.fromisoformat(report["public_filing_timestamps"]["wtre_form25"]["accepted_et"]).hour == 16,
            "filing receipt was not an opening timestamp")
    tlnd = actual["202106","SHARADAR:124320"]["entry_vendor_bar"]
    conditional = report["guarded_tender_arithmetic"]
    require(not conditional["account_condition_observed"] and conditional["adopted_coverage_increment"] == 0
            and Fraction(conditional["if_condition_is_later_satisfied_gross_economic_return_fraction"])
            == (Fraction("66")-Fraction(str(tlnd["open"]))) / Fraction(str(tlnd["open"])), "Talend control")
    print(json.dumps({"status":"PASS","distinct_case_keys":len(actual),"checked_input_references":ref_count,
                      "regular_hours_warrant_checks":len(observed_warrant_day),"formal_increment":0}, sort_keys=True))


if __name__ == "__main__":
    main()
