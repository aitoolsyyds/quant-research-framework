"""Trace HON gross-profit disagreement to reporting-scope changes and keep it out of the trial."""

from datetime import date, datetime
from fractions import Fraction
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from bs4 import BeautifulSoup

from cumulative_fiscal import all_period_facts, reconstruct
from fiscal_clock import anchor, facts_by_filing, gross_profit, quarter_value
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output, sec_filings
from history import sha, write_csv
from research import read_rows


def main():
    require_external_output(OUT)
    root = OUT / "2026-11-HON原报与分拆披露"
    receipt_path = root / "RECEIPT.json"
    receipt = json.loads(receipt_path.read_text())
    docs = {}
    for key, entry in receipt.items():
        path = root / entry["file"]
        if not entry["filed_date"] < "2026-12-01" or sha(path) != entry["sha256"]:
            raise ValueError(f"Archived statement differs or misses the cutoff: {key}")
        parsed = BeautifulSoup(path.read_bytes(), "html.parser")
        docs[key] = " ".join(parsed.get_text(" ", strip=True).split())

    panel = OUT / "2026-11-核对剩余修订出榜输入.csv"
    panel_manifest = json.loads(panel.with_suffix(".json").read_text())
    audit = OUT / "2026-11剩余SEC修订逐份复算.csv"
    if (panel_manifest["history_csv_sha256"] != sha(panel)
            or panel_manifest["supplemental_amendment_evidence_sha256"] != sha(audit)
            or panel_manifest["frozen_rule_sha256"] != sha(RULE_FILE)):
        raise ValueError("November inputs or evidence have changed")
    hon, = [row for row in read_rows(panel) if row["ticker"] == "HON"]
    conflict, = [row for row in read_rows(audit) if row["ticker"] == "HON"]
    if hon["gp_at_archive"] or conflict["numeric_state"] != "ORIGINAL_SOURCE_CONFLICT":
        raise ValueError("Expected HON to be excluded from the current trial")
    if "Aerospace Technologies and Advanced Materials businesses are reported as discontinued operations" not in docs["2026Q3"]:
        raise ValueError("The Q3 scope disclosure is missing")

    cutoff = datetime.fromisoformat(hon["cutoff_utc"])
    cik = hon["issuer_cik_candidate"].zfill(10)
    annual_date = "2025-12-31"
    prior_date = "2025-09-30"
    amendment, original = conflict["amendments_to_originals"].split("=")
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as book:
        filings = sec_filings(submissions, cik, "2024", "2026")
        effective, _ = anchor(filings, cutoff, hon["month_end"])
        if effective["2026-06-30"][0] != amendment:
            raise ValueError("Different Q2 amendment applies")
        filings.pop(amendment)
        latest, same_day = anchor(filings, cutoff, hon["month_end"])
        if latest["2026-06-30"][0] != original:
            raise ValueError("Different Q2 original applies")
        facts = facts_by_filing(book, cik, filings)
        periods = sorted(latest)[-4:]
        direct = {period: quarter_value(date.fromisoformat(period), latest, facts)[1] for period in periods}
        annual_accession = latest[annual_date][0]
        prior_accession = latest[prior_date][0]
        annual = gross_profit(facts[annual_accession], date.fromisoformat(annual_date), 345, 390)[1]
        unadjusted_prior_ytd = gross_profit(facts[prior_accession], date.fromisoformat(prior_date), 245, 296)[1]
        assets, = {value for start, value in facts[latest[periods[-1]][0]]["Assets"] if start is None and value > 0}
        ytd_state, ytd_compare, _ = reconstruct(latest, same_day, all_period_facts(book, cik, filings))
        if ytd_state != "RECONSTRUCTED_PAIRED_YTD":
            raise ValueError("Cannot reproduce the cumulative control")

    note = docs["2025FY"].split("NOTE 25. UNAUDITED QUARTERLY FINANCIAL INFORMATION", 1)[1]
    match = re.search(r"Gross profit\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)", note)
    if match is None:
        raise ValueError("Cannot read the annual report's quarterly disclosure")
    annual_quarters = [int(number.replace(",", "")) * 1_000_000 for number in match.groups()]
    comparable_prior_ytd = sum(annual_quarters[:3])
    direct_q4 = direct[annual_date]
    mechanical_q4 = annual - unadjusted_prior_ytd
    gap = direct_q4 - mechanical_q4
    direct_total = sum(direct.values())
    mechanical_total = direct_total - gap
    if (sum(annual_quarters) != annual or annual_quarters[3] != direct_q4
            or annual - comparable_prior_ytd != direct_q4
            or gap != unadjusted_prior_ytd - comparable_prior_ytd
            or Fraction(conflict["companyfacts_ratio"]) != direct_total / assets
            or Fraction(conflict["face_ratio"]) != mechanical_total / assets):
        raise ValueError("The scope change does not exactly explain the original difference")

    detail = []
    for period, value in direct.items():
        accession = latest[period][0]
        detail.append({"quarter_end": period, "accession": accession, "quarter_gross_usd": value,
                       "comparison_path_gross_usd": mechanical_q4 if period == annual_date else value,
                       "scope": "POST_AEROSPACE_DISCONTINUED" if period == "2026-09-30"
                       else "POST_SOLSTICE_PRE_AEROSPACE_DISCONTINUED"})
    report = {
        "ticker": "HON", "financial_snapshot_date": hon["month_end"], "cutoff_utc": cutoff.isoformat(),
        "original_2025_sep_ytd_gross_usd": str(unadjusted_prior_ytd),
        "comparable_2025_sep_ytd_gross_in_annual_report_usd": str(comparable_prior_ytd),
        "2025_annual_gross_usd": str(annual), "direct_2025_q4_gross_usd": str(direct_q4),
        "mixed_basis_2025_q4_gross_usd": str(mechanical_q4), "difference_explained_usd": str(gap),
        "latest_assets_usd": str(assets), "mixed_period_standalone_ratio": str(direct_total / assets),
        "mixed_basis_subtraction_ratio": str(mechanical_total / assets),
        "mixed_basis_cumulative_comparison_ratio": str(ytd_compare),
        "disposition": "EXCLUDED_NO_UNIFORM_REPORTED_SCOPE_FOR_ALL_FOUR_QUARTERS",
        "outcomes_read": False, "trial_inputs_changed": False,
        "source_receipt_sha256": sha(receipt_path), "prior_trial_input_sha256": sha(panel),
        "frozen_rule_sha256": sha(RULE_FILE),
    }
    with TemporaryDirectory(prefix=".hon-scope-", dir=OUT) as temp:
        quarters = Path(temp) / "2026-11-HON分拆口径对账.csv"
        summary = quarters.with_suffix(".json")
        write_csv(quarters, detail)
        report["evidence_sha256"] = sha(quarters)
        summary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        quarters.replace(OUT / quarters.name)
        summary.replace(OUT / summary.name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
