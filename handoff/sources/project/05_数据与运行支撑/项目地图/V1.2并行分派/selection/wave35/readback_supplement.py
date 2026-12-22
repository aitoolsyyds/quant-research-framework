"""Recheck decision dates and exact overlay membership without changing Wave35 receipts."""
from collections import Counter
import csv
from hashlib import file_digest
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUARTER_BOUNDS = {"2020q3": ["2020-09-15", "2020-10-02"],
                  "2020q4": ["2020-12-15", "2021-01-08"],
                  "2021q1": ["2021-03-15", "2021-04-02"]}
INPUTS = {
    "scope_result": (HERE / "RESULT.json", "ec2f1ee8e92744ed82f47fd3e577ce73e4f5608bb6d59c5bd9e8ba580d52fdcc"),
    "subject": (HERE / "AUDITED_SEATS.csv", "89d3ac913fc83ef16949d10445cb538f40520fb2d32f31d81e174ab9dfe433ae"),
    "census": (HERE / "WINDOW_CENSUS.csv", "d8c8fde9af8ed81c6945910dc0c4c455dd90dd55273bff7f6cb6b58db3cf5076"),
    "sensitivity": (HERE / "SENSITIVITY.csv", "f7114101d48fa52a41abf43762db8c4aedfd2858e4b8f80a0a2845ca98ef83c0"),
    "evidence": (HERE / "SECURITY_EVIDENCE.json", "fce7dd8ed579dccd5f21a2cee3b51de878638a932ee0ccf771899a9949d2d6c0"),
    "isolated_04_input": (HERE.parent / "wave33/ISOLATED_BENCHMARK.json", "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367"),
}


def csv_rows(key):
    with INPUTS[key][0].open() as stream:
        return list(csv.DictReader(stream))


def timing_context(seats):
    horizons = {}
    for row in seats:
        key, month = row["security_id"], row["score_month"]
        if key == "SHARADAR:634042":
            horizons.setdefault(month, {})["VINCU_S1_acceptance_before_decision"] = (
                row["decision_at"][:19] > "2021-01-29T22:18:46"
            )
        if key == "SHARADAR:123824":
            horizons.setdefault(month, {})["IBAL_10K_acceptance_before_decision"] = (
                row["decision_at"][:19] > "2021-01-29T18:25:20"
            )
    return {
        "as_of_per_period": horizons,
        "VINCU": {
            "accepted_at_utc": "2021-01-29T22:18:46Z",
            "reason": "2021-01-29 S-1 was filed after the 21:00Z membership cutoff and after the 21:00:01Z decision. Use December 23 contemporaneous Nasdaq ECA, effective December 24, for the earlier period decisions. No change to the unit finding.",
            "EDGAR": "https://data.sec.gov/submissions/CIK0001796129.json",
            "accession": "0001193125-21-022824",
            "document": "https://www.sec.gov/Archives/edgar/data/1796129/000119312521022824/d117132ds1.htm",
            "nasdaq": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2020-251"
        },
        "MFCO": {
            "accepted_at_utc": "2019-05-02T16:55:11Z",
            "reason": "Item 8.01 explicitly qualifies MFCO as quoted on OTC Markets as of the 2019 filing. Earlier 2007 Nasdaq suspension/Pink eligibility and later issuer OTC Pink reporting corroborates the venue across the research window. Daily tier/market-centre or open prints are still absent.",
            "edgar_item_8_01": "https://www.sec.gov/Archives/edgar/data/716688/000071668819000002/MFC-8K-2019-05.htm",
            "nasdaq_suspension": "https://www.sec.gov/Archives/edgar/data/716688/000071668807000011/news050407.pdf",
            "later_issuer_pink_report": "https://www.otcmarkets.com/file/company/financial-report/316328/content"
        },
        "IBAL": {
            "accepted_at_utc": "2021-01-29T18:25:20Z",
            "reason": "Accepted earlier on second decision day. September 2020 10-Q supplies pre-first-decision Pink evidence.",
            "first_decision_source": "https://www.sec.gov/Archives/edgar/data/781902/000160706220000264/ibal073120form10q.htm",
            "filing_index": "https://www.sec.gov/Archives/edgar/data/781902/000160706221000019/0001607062-21-000019-index.htm"
        }
    }


def audit_original_overlay(seats, census):
    parsed = json.loads(INPUTS["isolated_04_input"][0].read_bytes())
    reports = {}
    for month, row in zip(("202012", "202101", "202102"), parsed["periods"], strict=True):
        published_keys = set(row["eligibility"]["members"])
        gross = row["member_gross_returns"]
        native_keys = {c["security_id"] for c in census if c["score_month"] == month}
        subject = {r["security_id"]: r["modeled_return"] for r in seats if r["score_month"] == month}
        assert published_keys == native_keys == gross.keys() and len(subject) == 7
        assert all((gross[key] is None) == (not modeled) for key, modeled in subject.items())
        removed_nulls = sorted(key for key in subject if gross[key] is None)
        reports[month] = {
            "all_keys": len(native_keys),
            "seven_members_overlap": sorted(subject),
            "original_isolated_missing": sum(v is None for v in gross.values()),
            "remaining_after_seven_ids": sum(v is None for key, v in gross.items() if key not in subject),
            "removed_unknown_keys": removed_nulls,
        }
    return reports


def audit_census(census):
    count = Counter()
    seats = []
    for row in census:
        if row["sec_13f_unit_cusip_corroboration"] != "True":
            continue
        roles = []
        for raw in row["sec_unit_rows"].split(" | "):
            cusip, quarter, _, _, status = raw.split(":")
            snapshot_at, printed_run_at = QUARTER_BOUNDS[quarter]
            roles.append((cusip, quarter, status, snapshot_at, printed_run_at))
        declared = row["decision_session"]
        format_dates = {"positive_snapshot_and_run_before_decision": any(
                            r[4] < declared and r[3] < declared and r[2] != "DELETED" for r in roles),
                        "positive_snapshot_before_but_run_after_decision": any(
                            r[4] >= declared and r[3] < declared and r[2] != "DELETED" for r in roles),
                        "positive_snapshot_after_decision": any(
                            r[3] >= declared and r[2] != "DELETED" for r in roles),
                        "at_least_one_sec_deleted_class": any(r[2] == "DELETED" for r in roles)}
        for tag, observed in format_dates.items():
            count[(row["score_month"], tag)] += observed
        seats.append({"score_month": row["score_month"], "security_id": row["security_id"],
                      "frozen_ticker": row["frozen_ticker"], "decision_session": declared,
                      "historical_type_only_candidate": format_dates})
    return {"rows_by_period": {month: {tag: number for (key, tag), number in count.items() if key == month}
                               for month in ("202012", "202101", "202102")},
            "dates": QUARTER_BOUNDS,
            "rows": seats,
            "timing_limit": "Coverage dates and printed run dates differ. Actual SEC posting timestamps are unverified. A printed run before decision only makes the document potentially contemporaneous. These overlapping counts are follow-up queues, not qualification evidence.",
            "category_limit": "Multiple CUSIPs in the static master can belong to different lifecycle segments. An SEC row marked DELETED is a document-level status, not an exact exchange delisting observation."}


def main():
    hashes = {}
    for key, (path, sha) in INPUTS.items():
        with path.open("rb") as stream:
            observed = file_digest(stream, "sha256").hexdigest()
        assert observed == sha, f"PRIOR_RECEIPT_CHANGED:{key}"
        hashes[key] = observed
    seats, census = csv_rows("subject"), csv_rows("census")
    result = {
        "input_fingerprints": hashes,
        "sources": timing_context(seats),
        "exact_wave33_overlay_key_impact": audit_original_overlay(seats, census),
        "public_13f_timing": audit_census(census)
    }
    (HERE / "INDEPENDENT_TIMING_SUPPLEMENT.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
