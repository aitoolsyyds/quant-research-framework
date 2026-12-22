"""Bounded readback of the three 202105 same-pool gaps."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date, datetime
from decimal import Decimal, getcontext
from fractions import Fraction
from hashlib import file_digest, sha256
import json
from pathlib import Path
from urllib.request import urlopen
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
FROZEN_POOL = 2913
BOUNDARY = "2021-07-01 13:30:00+00:00"
IDS = {110115: "GNRS", 111074: "WTRE", 191714: "HCAP"}
CUSIPS = {"GNRS": "395392103", "WTRE": "G94787101", "HCAP": "41753F109"}
FILES = {
    "frozen_gap_trace": (MAP / "V1.2中控联调/same_pool_gap_trace.json",
                         "98a17f650cd429bc589348ae4b0464f3b47b167c8ef67f819956d45485e379d6"),
    "wave17": (HERE.parent / "wave17/RESULT.json",
               "e58bb5480f1e1f259d11e0904b0c6ea00db538c50444dacd71fc236ef91a59b6"),
    "wave14": (HERE.parent / "wave14/review.json",
               "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"),
    "wave13": (HERE.parent / "wave13/review.json",
               "98a7765140968f668fd3f71bf204ae9e56c1ea940e72f953ec88fa4f245d5bf0"),
    "wave12_public_receipts": (HERE.parent / "wave12/public_capture.json",
                              "c1dcd3f9219c4ad1cb3efcda40603f85b3d84d236207f6c57ead1caebfddaeb1"),
}
NY_FIELDS = ["Date", "Symbol", "Short Exempt Volume", "Short Volume", "Total Volume", "Market"]
NY_TARGET = {
    "NYSEshvol": ["20210701", "WTRE", "0", "1815", "3921", "N"],
    "ARCAshvol": ["20210701", "WTRE", "0", "509", "5088", "P"],
    "Amexshvol": ["20210701", "WTRE", "0", "300", "1510", "A"],
    "Nationalshvol": ["20210701", "WTRE", "0", "1", "1718", "C"],
    "Chicagoshvol": None,
}
STATUS = {
    "GNRS": "TARGET_DATE_OTCQX_ELIGIBLE_OPEN_UNPROVED",
    "WTRE": "ACTUAL_OPEN_HALT_AND_LEGAL_EFFECTIVE_ORDER_UNPROVED",
    "HCAP": "EXACT_AGENT_ALLOCATION_AND_FRACTION_PROCESS_UNPROVED",
}


def expect(condition, description):
    if not condition:
        raise ValueError(description)


def bind(path, expected):
    with path.open("rb") as stream:
        actual = file_digest(stream, "sha256").hexdigest()
    expect(actual == expected, f"changed input {path}")
    return {"path": str(path), "sha256": actual, "bytes": path.stat().st_size}


def dump(filename, value):
    (HERE / filename).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def nyse_url(market):
    return f"https://ftp.nyse.com/ShortData/{market}/{market}2021/{market}202107/{market}20210701.txt"


def fetch_nyse(market):
    url = nyse_url(market)
    with urlopen(url, timeout=20) as response:
        body = response.read()
        status = response.status
        server_last_modified = response.headers.get("Last-Modified")
    lines = csv.reader(body.decode("ascii").splitlines(), delimiter="|")
    fields = next(lines)
    matched = [row for row in lines if len(row) == len(NY_FIELDS) and row[1] == "WTRE"]
    expect(len(matched) < 2, f"duplicated WTRE market rows in {url}")
    return market, {
        "url": url,
        "http_status": status,
        "public_retrieved_at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(timespec="seconds"),
        "server_last_modified": server_last_modified,
        "original_desk_receipt_at": None,
        "sha256": sha256(body).hexdigest(),
        "bytes": len(body),
        "fields": fields,
        "row": matched[0] if matched else None,
    }


def nyse_volume(fetch):
    if fetch:
        with ThreadPoolExecutor(max_workers=5) as pool:
            observed = dict(pool.map(fetch_nyse, NY_TARGET))
    else:
        observed = json.loads((HERE / "nyse_volume.json").read_text(encoding="utf-8"))
    expect(observed.keys() == NY_TARGET.keys(), "venue coverage")
    for market, row in NY_TARGET.items():
        value = observed[market]
        sha = value["sha256"]
        expect(value["url"] == nyse_url(market) and value["http_status"] == 200
               and len(sha) == 64 and int(sha, 16) and value["bytes"] > 0
               and value["fields"] == NY_FIELDS and value["row"] == row
               and value["original_desk_receipt_at"] is None, f"NYSE public daily volume {market}")
    if fetch:
        dump("nyse_volume.json", observed)
    return sum(int(value["row"][4]) for value in observed.values() if value["row"])


def read_labels(path):
    labels = {}
    with path.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["horizon_id"] == "1m" and row["security_id"] in {f"SHARADAR:{i}" for i in IDS}:
                expect(row["security_id"] not in labels, "duplicate frozen label")
                expect(row["period_id"] == "202105" and row["label_status"] == "action_unresolved"
                       and row["expected_entry_at"] == "2021-06-01 13:30:00+00:00"
                       and row["expected_exit_at"] == row["exit_at"] == BOUNDARY
                       and row["forward_return"] == "", "frozen label scope or state")
                labels[row["security_id"]] = row
    expect(len(labels) == 3, "frozen label coverage")
    return labels


def read_quotes(path):
    target_dates = [date(2021, 6, 1), date(2021, 7, 1)]
    source = pq.read_table(
        path, columns=["permaticker", "date", "ticker", "open", "close", "volume", "field_issue_mask", "zero_volume"],
        filters=[("permaticker", "in", list(IDS)), ("date", "in", target_dates)],
    )
    quotes = {}
    for row in source.to_pylist():
        row["date"] = row["date"].isoformat()
        key = row["permaticker"], row["date"]
        expect(key not in quotes and row["field_issue_mask"] == 0 and not row["zero_volume"], "quote key or fields")
        quotes[key] = row
    expected = {(110115, "2021-06-01"): 9.98, (111074, "2021-06-01"): 34.94,
                (191714, "2021-06-01"): 9.28, (111074, "2021-07-01"): 35.01}
    # HCAP may have no original at the horizon, irrespective of the successor price.
    expect({key: row["open"] for key, row in quotes.items()} == expected, "strict boundary price readback")
    return quotes


def read_ptmn(source_path, preceding):
    with source_path.open(encoding="utf-8", newline="") as stream:
        records = [row for row in csv.reader(stream) if row[0] == "07/01/2021"]
    expect(len(records) == 1 and Decimal(records[0][1]) == Decimal("23.90"), "raw BCIC 7/1")
    expect(Decimal(preceding["receiver_nominal_scale"]) == Decimal("0.1")
           and preceding["case_terms"]["receiver_security_id"] == "SHARADAR:194352"
           and preceding["case_terms"]["receiver_ticker_2021"] == "PTMN", "old/new PTMN class or unit")
    return Decimal(records[0][1])


def sec_receipt(public, issuer, accession):
    value = public["edgar"][issuer]["filings"][accession]["acceptanceDateTime"]
    return datetime.fromisoformat(value).astimezone(ZoneInfo("America/New_York")).isoformat(timespec="seconds")


def sensitivity(receiver_open):
    getcontext().prec = 45
    prior_wtre, prior_hcap = Decimal("34.94"), Decimal("9.28")
    cash_wtre, daily_open_wtre = Decimal("35.00"), Decimal("35.01")
    event_open = receiver_open * Decimal("0.1")
    wealth = Decimal("3.86") * event_open + Decimal("0.36")
    bps = Decimal(10000) / FROZEN_POOL
    hcap_return = wealth / prior_hcap - 1
    wtre_cash_return = cash_wtre / prior_wtre - 1
    wtre_mark_return = daily_open_wtre / prior_wtre - 1
    actual = (event_open, wealth, hcap_return, hcap_return * bps, wtre_cash_return, wtre_mark_return,
              (wtre_mark_return - wtre_cash_return) * bps)
    hcap_exact = Fraction(3054, 92800)
    wtre_gap = Fraction(10000, 3494 * FROZEN_POOL)
    exact = (Fraction(239, 100), Fraction(95854, 10000), hcap_exact, hcap_exact * 10000 / FROZEN_POOL,
             Fraction(6, 3494), Fraction(7, 3494), wtre_gap)
    expect(all(abs(Fraction(calculated) - rational) < Fraction(1, 10**41)
               for calculated, rational in zip(actual, exact, strict=True)), "independent exact sensitivity")
    keys = ("PTMN_nominal_open_usd", "HCAP_rounded_economic_wealth_usd", "HCAP_rounded_gross_return",
            "HCAP_rounded_pool_contribution_bps", "WTRE_cash_claim_gross_return", "WTRE_open_mark_gross_return",
            "WTRE_contribution_difference_bps")
    return {key: str(decimal) for key, decimal in zip(keys, actual, strict=True)}


def review_once(volume):
    refs = {key: bind(*args) for key, args in FILES.items()}
    gap, previous, local, terms, public = [
        json.loads(Path(refs[key]["path"]).read_text(encoding="utf-8"))
        for key in ("frozen_gap_trace", "wave17", "wave14", "wave13", "wave12_public_receipts")
    ]
    business = previous["business_evidence"]
    expect(local["frozen_denominator"] == FROZEN_POOL and business["frozen_same_pool_strict_gaps"] == 6
           and business["candidate_retained_original_strict_gaps"] == list(IDS)
           and local["remaining"]["strict_202105"] == 6 and len(gap["gaps"]) == 81
           and gap["period_counts"]["202105"] == 34, "pool baseline")
    for key in ("quotes", "frozen_label_202105", "kibot_raw_bcic"):
        source = local["inputs"][key]
        refs[key] = bind(Path(source["path"]), source["sha256"])

    labels = read_labels(Path(refs["frozen_label_202105"]["path"]))
    quotes = read_quotes(Path(refs["quotes"]["path"]))
    price = read_ptmn(Path(refs["kibot_raw_bcic"]["path"]), terms["hcap"])
    gnrs_status = local["local_evidence"]["gnrs_existing_fixed_exit_probe"]["missing_reason"]
    expect(gnrs_status == "missing_exact_exit_quote_no_horizon_shortening", "GNRS no-roll kernel")
    gnrs_volume = public["finra"]["FORFshvol20210701"]["queries"]["GNRS"]
    expect(gnrs_volume["raw_row"] == "20210701|GNRS|45594|0|74208|O", "GNRS FINRA daily row")
    wtre_sec_accept = sec_receipt(public, "wtre", "0001354457-21-000752")
    expect(wtre_sec_accept == terms["wtre"]["after_close_filing_receipt"]["accepted_et"]
           == "2021-07-01T16:03:15-04:00", "WTRE SEC receipt scope")
    expect(volume == 12237, "NYSE selected venue total")

    cases = {}
    for id_number, ticker in IDS.items():
        security = f"SHARADAR:{id_number}"
        matches = [row for row in gap["gaps"] if row["period"] == "202105" and row["security_id"] == security]
        expect(len(matches) == 1 and matches[0]["label_status"] == labels[security]["label_status"],
               f"frozen gap trace missing {ticker}")
        opening = quotes.get((id_number, "2021-07-01"))
        trace = matches[0]
        expect(trace["entry_quote"]["open"] == quotes[id_number, "2021-06-01"]["open"]
               and (trace["exit_quote"]["open"] if trace["exit_quote"] else None)
               == (opening["open"] if opening else None), f"frozen trace/quote alignment {ticker}")
        case = {
            "security_id": security,
            "common_cusip": CUSIPS[ticker],
            "frozen_label": labels[security],
            "frozen_gap_route": trace["resolution_route"],
            "frozen_missing_open_sides": trace["missing_open_sides"],
            "frozen_open_entry": quotes[id_number, "2021-06-01"],
            "frozen_open_target_day_original": opening,
            "strict_state": STATUS[ticker],
            "strict_closed": False,
            "official_return": None,
            "actual_account_credit_or_sale_availability": None,
        }
        cases[ticker] = case
    shared = [row for row in gap["gaps"] if row["period"] == "202106" and row["security_id"] == "SHARADAR:111074"]
    expect(len(shared) == 1 and shared[0]["entry_quote"]["open"] == 35.01, "WTRE next-period boundary")
    cases["GNRS"].update({
        "existing_kernel_missing_reason": gnrs_status,
        "verified_market_transition_date": "2021-06-22",
        "sec_form_25_receipt": sec_receipt(public, "gnrs", "0001213900-21-033132"),
        "sec_venue_change_8k_receipt": sec_receipt(public, "gnrs", "0001213900-21-033553"),
        "finra_regular_hours_subset_20210701": gnrs_volume,
        "historical_open": None,
    })
    cases["WTRE"].update({
        "wtre_public_daily_open_usd_corroboration": "35.01",
        "nyse_selected_venues_total_volume": volume,
        "contractual_default_document_closing_local_time": "09:00:00 America/New_York",
        "actual_legal_effective_time": None,
        "accepted_nasdaq_open_at": None,
        "actual_nasdaq_halt_at": None,
        "form_25_sec_receipt": wtre_sec_accept,
        "closing_8k_sec_receipt": sec_receipt(public, "wtre", "0001601669-21-000048"),
        "other_frozen_gap_using_same_boundary_as_entry": "202106",
    })
    cases["HCAP"].update({
        "public_nasdaq_last_session_halt": "2021-06-08T20:00:00-04:00 (immediately following session)",
        "public_issuer_closing_announcement": "2021-06-09T16:05:00-04:00",
        "old_issuer_8k_sec_receipt": sec_receipt(public, "hcap", "0001193125-21-186946"),
        "dtcc_allocation_report_reference": "C.A. No. 2021-0164-JTL §36(i) note 3",
        "receiver_raw_open_usd": str(price),
        "exact_final_rate": None,
        "actual_sierra_eligible_share_divisor": None,
        "record_holder_cash_in_lieu": None,
    })
    return {
        "status": "ISSUES",
        "frozen_denominator": FROZEN_POOL,
        "frozen_gap_trace_total_all_periods": 81,
        "frozen_gap_trace_202105_before_preceding_research": 34,
        "prior_validated_202105_strict_remaining": 6,
        "case_findings": cases,
        "case_closure_202105_strict": 0,
        "new_formal_labels": 0,
        "full_202105_benchmark": None,
        "scenario_used_to_populate_a_label": False,
        "bounded_research_only": sensitivity(price),
        "inputs": refs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fetch-public", action="store_true", help="read only the five official NYSE daily text files")
    options = parser.parse_args()
    result = review_once(nyse_volume(options.fetch_public))
    dump("review.json", result)
    print(json.dumps({
        "status": "PASS",
        "verified_input_hashes": len(result["inputs"]),
        "verified_frozen_labels": len(result["case_findings"]),
        "public_nyse_report_files_checked": len(NY_TARGET),
        "target_date_nyse_venues_with_wtre_daily_volume": 4,
        "selected_venues_reported_wtre_total_volume": 12237,
        "independent_exact_arithmetic_checks": len(result["bounded_research_only"]),
        "strict_case_closed": 0,
        "frozen_denominator": FROZEN_POOL,
    }, sort_keys=True))


if __name__ == "__main__":
    main()
