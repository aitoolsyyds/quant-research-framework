"""Compare transcribed public report figures with the exact archived field rows."""

from collections import Counter, defaultdict
from datetime import datetime
from fractions import Fraction
from functools import cache
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow.parquet as pq

from history import archive, sha, write_csv
from pilot_checks import NY, OUT, RAW
from pilot_filing_date_gaps import read_csv, submissions
from vendor_filing_bridge import SOURCE, require_external_output

SEC = "https://www.sec.gov/Archives/edgar/data/"
# Amounts are in thousands of USD except for the two SYNA releases, which use millions.
# Tuple values are transcriptions from the cited primary-source tables.
REPORTS = {
    "0000939767-20-000034": (
        "https://ir.exelixis.com/news-releases/news-release-details/exelixis-announces-fourth-quarter-and-full-year-2019-financial",
        {"revenue": (240310, "Quarterly total revenue"), "cor": (10520, "Quarterly cost of goods sold")}),
    "0000939767-20-000067": (
        SEC + "939767/000093976720000067/exel20200331exhibit991.htm",
        {"revenue": (226915, "Quarterly total revenue"), "cor": (9289, "Quarterly cost of goods sold")}),
    "0000939767-20-000116": (
        SEC + "939767/000093976720000116/exel20200630exhibit991.htm",
        {"revenue": (259479, "Quarterly total revenue"), "cor": (9221, "Quarterly cost of goods sold")}),
    "0000939767-20-000149": (
        SEC + "939767/000093976720000149/exel20200930exhibit991.htm",
        {"revenue": (231092, "Quarterly total revenue"), "cor": (8725, "Quarterly cost of goods sold"),
         "assets": (2111043, "Selected balance sheet data, total assets")}),
    "0000939767-21-000096": (
        SEC + "939767/000093976721000096/exel20210930exhibit991.htm",
        {"revenue": (328423, "Quarterly total revenue"), "cor": (11874, "Quarterly cost of goods sold")}),
    "0000939767-22-000057": (
        SEC + "939767/000093976722000057/exel20220331exhibit991.htm",
        {"revenue": (355980, "Quarterly total revenue"), "cor": (13203, "Quarterly cost of goods sold")}),
    "0000939767-22-000096": (
        SEC + "939767/000093976722000096/exel20220630exhibit991.htm",
        {"revenue": (419427, "Quarterly total revenue"), "cor": (13481, "Quarterly cost of goods sold")}),
    "0000939767-24-000025": (
        SEC + "939767/000093976724000025/exel20231229exhibit991.htm",
        {"gp": (1830208 - 72547, "Annual total revenue 1830208 minus cost of goods sold 72547, USD thousands")}),
    "0001193125-20-026800": (
        SEC + "817720/000119312520026800/d868908dex991.htm",
        {"revenue": ("388.3", "Quarterly net revenue in USD millions"),
         "cor": (Fraction("220.8") + Fraction("8.2"), "Cost of revenue 220.8 plus acquisition cost 8.2, USD millions")}),
    "0001193125-20-136318": (
        SEC + "817720/000119312520136318/d927977dex991.htm",
        {"revenue": ("328.1", "Quarterly net revenue in USD millions"),
         "cor": (Fraction("184.4") + Fraction("8.1"), "Cost of revenue 184.4 plus acquisition cost 8.1, USD millions")}),
    "0001558370-22-001322": (
        SEC + "85535/000155837022001322/rgld-20220216xex99d1.htm",
        {"revenue": (168521, "Three-month revenue, separate from six-month transition result"),
         "cor": (25099 + 2358, "Three-month cost of sales 25099 plus production taxes 2358, USD thousands")}),
    "0001104659-21-010984": (
        SEC + "1801169/000110465921010984/tm215021d1_8k.htm", {}),
    "0001558370-24-004154": (
        SEC + "1964789/000155837024004154/hut-20240328xex99d1.htm", {}),
}
REGULAR = {
    "0000939767-22-000096": ("0000939767-22-000097", SEC + "939767/000093976722000097/exel-20220701.htm", 2881404),
    "0000939767-24-000025": ("0000939767-24-000028", SEC + "939767/000093976724000028/exel-20231229.htm", 2942357),
}
UNRESOLVED = {
    "0001104659-21-010984": "Preliminary calendar-year results, no September-quarter matching table.",
    "0001558370-24-004154": "Six-month transition income columns; required standalone quarterly values and total assets not established from this exhibit.",
}
ROUNDED = {"0001193125-20-026800", "0001193125-20-136318"}
EXACT = {"MATCH_RELEASE", "MATCH_SAME_DAY_REGULAR_REPORT"}


def field_key(row):
    return row["month"], row["security_id"], row["report_dimension"], row["report_period"], row["component_field"]


def main():
    gap = OUT / "试点月SEC日期缺口追证"
    baseline = OUT / "试点月SEC申报时点与财报版本匹配"
    destination = OUT / "试点月SEC业绩公告原文核对"
    require_external_output(destination)
    gap_receipt = json.loads((gap / "验收.json").read_text())
    baseline_receipt = json.loads((baseline / "验收.json").read_text())
    gap_csv = gap / "逐字段追证.csv"
    baseline_csv = baseline / "逐字段申报匹配.csv"
    book_path = RAW / "submissions.zip"
    digests = {str(p.name): sha(p) for p in (gap_csv, baseline_csv, book_path, SOURCE)}
    if (digests[gap_csv.name] != gap_receipt["outputs_sha256"][gap_csv.name]
            or digests[baseline_csv.name] != baseline_receipt["versions_sha256"]
            or digests[book_path.name] != gap_receipt["inputs_sha256"]["submissions"]):
        raise ValueError("Prior evidence has changed")
    parquet = pq.ParquetFile(SOURCE)

    @cache
    def group(idx):
        return parquet.read_row_group(idx, columns=["ticker", "dimension", "date", "reportperiod",
                                                    "fxusd", "revenue", "cor", "gp", "assets"])

    @cache
    def vendor_archive(month):
        _, fiscal, _, archive_digests = archive(month)
        inputs = baseline_receipt["source_digests"]["original_panels"]
        if any(inputs.get(path) != digest for path, digest in archive_digests.items()):
            raise ValueError("Raw archive differs from original pilot inputs")
        return fiscal

    baseline_rows = defaultdict(list)
    for r in read_csv(baseline_csv):
        baseline_rows[field_key(r)[:2]].append(r)
    detail = []
    with ZipFile(book_path) as book:
        for row in read_csv(gap_csv):
            if row["new_status"] != "ITEM_2_02_DATE_ONLY":
                continue
            month, security, dim, period, field = field_key(row)
            selected_versions = [v for ref in vendor_archive(month)[security]["used"]
                                 if (ref["dimension"], ref["reportperiod"], ref["field"]) == (dim, period, field)
                                 for v in ref["source_ref"]["used_versions"]
                                 if str(v["parquet_physical_ordinal"]) == row["vendor_source_ordinal"]]
            version, = selected_versions
            raw = group(version["raw_source_row_group"]).slice(version["raw_source_row_offset"], 1).to_pylist()[0]
            if (raw["ticker"], raw["dimension"], raw["date"], raw["reportperiod"], Fraction(raw["fxusd"])) != (
                row["ticker"], dim, row["vendor_selected_filing_day"], period, 1.0
            ):
                raise ValueError("Raw archived field coordinate failed validation")
            candidate, = json.loads(row["item_2_02_candidates"])
            accession, _, _, _, accepted = candidate
            release_accession = accession
            source, fields = REPORTS[accession]
            expected, note = fields.get(field, (None, UNRESOLVED.get(accession, "")))
            scale = 1000000 if accession in ROUNDED else 1000
            category = "RELEASE_ROUNDED" if accession in ROUNDED else "RELEASE"
            if field == "assets" and accession in REGULAR:
                accession, source, expected = REGULAR[accession]
                _, _, _, filed, instant = next(f for f in submissions(book, row["sec_cik_candidate"])
                                              if f[0] == accession)
                decision = datetime.fromisoformat(row["cutoff_utc"])
                filing_day = max(instant.astimezone(NY).date(), datetime.fromisoformat(filed).date())
                if filed != raw["date"] or filing_day >= decision.astimezone(NY).date():
                    raise ValueError("Regular filing fails the prior-day bound")
                accepted = instant.isoformat()
                category = "SAME_DAY_REGULAR_REPORT"
                note = "Total assets from balance sheet in separate filing on the same vendor date."
            usd = Fraction(expected) * scale if expected is not None else None
            status = ("SOURCE_INSUFFICIENT" if usd is None else
                      f"MATCH_{category}" if usd == Fraction(raw[field]) else "VALUE_DIFFERS")
            detail.append({
                "month": month, "security_id": security, "ticker": row["ticker"], "dimension": dim,
                "report_period_in_archive": period, "field": field, "vendor_ordinal": row["vendor_source_ordinal"],
                "vendor_value_usd": raw[field], "public_value_usd": str(usd) if usd is not None else "",
                "publication_candidate": release_accession, "numeric_source_accession": accession,
                "sec_acceptance_utc": accepted, "numeric_source": source, "public_table_note": note,
                "status": status,
            })
    if len(detail) != 30:
        raise ValueError("Not all reviewed release fields were accounted for")
    exact = {(r["month"], r["security_id"], r["dimension"], r["report_period_in_archive"], r["field"], r["vendor_ordinal"])
             for r in detail if r["status"] in EXACT}
    fully_covered = []
    for key in sorted({(r["month"], r["security_id"]) for r in detail}):
        fields = baseline_rows[key]
        if all(r["status"] == "EXACT_PERIOD_DAY_ACCEPTED_BEFORE_DECISION_DAY"
               or field_key(r) + (r["vendor_source_ordinal"],) in exact for r in fields):
            fully_covered.append({"month": key[0], "security_id": key[1], "fields": len(fields)})
    exel = [r for r in detail if r["ticker"] == "EXEL" and r["month"] == "2021-02"]
    if len(exel) != 9 or any(r["status"] != "MATCH_RELEASE" for r in exel):
        raise ValueError("EXEL historical complete-ratio example failed")
    amounts = {field: sum((Fraction(r["public_value_usd"]) for r in exel if r["field"] == field), Fraction())
               for field in ("revenue", "cor", "assets")}
    ratio = (amounts["revenue"] - amounts["cor"]) / amounts["assets"]
    original_ratio = Fraction(vendor_archive("2021-02")["SHARADAR:197294"]["details"]["branches"]["ARQ"]["value"])
    if ratio != original_ratio:
        raise ValueError("EXEL release ratio differs from archived ratio")
    result = {
        "inputs_sha256": digests, "reviewed_fields": len(detail), "reviewed_releases": len(REPORTS),
        "statuses": Counter(r["status"] for r in detail),
        "complete_date_coverage_using_public_reports": fully_covered,
        "exel_2021_02_release_only_ratio": {"exact_ratio": str(ratio), "matches_archived": True},
        "limits": [
            "Report table figures and formulas were manually transcribed and then compared to the bound Parquet field.",
            "Rounded publications are omitted from exact complete-date coverage.",
            "Already matched regular report fields contribute earlier date evidence only unless separately numerically reproduced.",
            "Historical class linkage and vendor delivery times still lack direct receipts.",
        ],
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".exhibit-audit-", dir=destination) as temp:
        csv_path, report_path = Path(temp) / "公告逐字段核对.csv", Path(temp) / "验收.json"
        write_csv(csv_path, detail)
        result["detail_sha256"] = sha(csv_path)
        report_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        csv_path.replace(destination / csv_path.name)
        report_path.replace(destination / report_path.name)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
