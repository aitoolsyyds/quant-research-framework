"""Bind ranker trial inputs to the reconciled November public statement evidence."""

import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from fiscal_clock import NY, anchor, facts_by_filing, quarter_value, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output
from history import sha, write_csv
from research import read_rows


def amended_quarter(rows, submissions):
    from bs4 import BeautifulSoup

    base = OUT / "2026-11-原报补证出榜输入.csv"
    report = OUT / "2026-11首季双原报补证.json"
    evidence = report.with_suffix(".csv")
    audit = json.loads(report.read_text())
    if (audit["input_sha256"] != sha(base) or audit["frozen_rule_sha256"] != sha(RULE_FILE)
            or audit["outcomes_read"] is not False or audit["historical_price_delivery_verified"] is not False
            or audit["evidence_sha256"] != sha(evidence) or audit["recovered"] != 1):
        raise ValueError("Unbound quarter reconstruction")
    proposal, = read_rows(evidence)
    directory = OUT / "2026-11-UCTT首季原报与修订"
    receipt_path = directory / "RECEIPT.json"
    receipt = json.loads(receipt_path.read_text())
    original = "0001628280-26-028365"
    amendment = "0001628280-26-029413"
    original_scope = (
        "Total cost revenues 449.3",
        "Gross margin 84.4",
    )
    for name, accession, required in (
        ("original", original, original_scope),
        ("amendment", amendment, ("No changes have been made to the financial statements",)),
    ):
        proof = receipt[name]
        document = directory / proof["file"]
        location = f"https://www.sec.gov/Archives/edgar/data/1275014/{accession.replace('-', '')}/uctt-20260327.htm"
        text = " ".join(BeautifulSoup(document.read_bytes(), "html.parser").get_text(" ", strip=True).split())
        if (proof["url"] != location or proof["sha256"] != sha(document)
                or proof["bytes"] != document.stat().st_size or not all(line in text for line in required)):
            raise ValueError("The UCTT original or amendment differs from the reviewed document")
    row, = [r for r in rows if r["security_id"] == proposal["security_id"]]
    if (row["ticker"] != proposal["ticker"] or row["ticker"] != "UCTT" or row["gp_at_archive"]
            or row["cutoff_utc"] != proposal["cutoff_utc"] or not row["momentum"]):
        raise ValueError("The verified quarter does not match a missing trial row")
    filings = sec_filings(submissions, "0001275014", "2024", "2026")
    cutoff = datetime.fromisoformat(row["cutoff_utc"])
    latest, same_day = anchor(filings, cutoff, row["month_end"])
    gap = proposal["missing_original_quarter_end"]
    if latest[gap][0] != amendment:
        raise ValueError("A different Q1 amendment is in force")
    prior = dict(latest)
    prior[gap] = original, filings[original]
    refs = set(proposal["references"].split("|")) | {original}
    if not refs <= {accession for accession, _ in prior.values()}:
        raise ValueError("The proposal references a superseded filing")
    with ZipFile(RAW / "companyfacts.zip") as book:
        facts = facts_by_filing(book, "0001275014", filings)
    periods = sorted(prior)[-4:]
    first = quarter_value(date.fromisoformat(gap), prior, facts)
    latest_assets = {value for start, value in facts[prior[periods[-1]][0]]["Assets"] if start is None}
    quarters = [quarter_value(date.fromisoformat(day), prior, facts) for day in periods]
    if first is None or any(quarter is None for quarter in quarters) or len(latest_assets) != 1:
        raise ValueError("The original periods lack an unambiguous quarter or asset value")
    ratio = sum(quarter[1] for quarter in quarters) / next(iter(latest_assets))
    if (first[1] != Fraction(84400000)
            or first[1] != Fraction(proposal["q1_from_q2_ytd_usd"])
            or first[1] != Fraction(proposal["q1_from_q3_ytd_usd"])
            or ratio != Fraction(proposal["four_quarter_ratio"])
            or any(filing[1] in periods for _, filing in same_day)):
        raise ValueError("The original four quarters do not corroborate the exact trial ratio")
    day = max(date.fromisoformat(filings[a][2]) for a in refs)
    clock = datetime.combine(day + timedelta(days=1), time.min, NY)
    if clock > cutoff:
        raise ValueError("The amended-quarter evidence does not satisfy the trial clock")
    row.update(
        fiscal_ratio=str(ratio), gp_at_archive=float(ratio), gp_archive_assumed_utc=clock.isoformat(),
        gp_actual_available_utc="", gp_report_periods="|".join(
            f"{filings[a][0]}:{filings[a][1]}" for a in sorted(refs)
        ),
        gp_version="|".join(sorted(refs)), gp_clock_status="SEC_ORIGINAL_AND_NONFINANCIAL_AMENDMENT_TRIAL",
        fiscal_status="PUBLIC_LATEST_RATIO_WITH_VERIFIED_NONFINANCIAL_AMENDMENT",
        sec_accessions="|".join(sorted(refs)), sec_filing_date_bound=day.isoformat(), ready_both_with_sec=True,
        sec_actual_acceptance_latest_utc=max(filings[a][3] for a in refs).isoformat(),
    )
    return {"quarter_evidence_sha256": audit["evidence_sha256"], "sec_source_receipt_sha256": sha(receipt_path)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verified-uctt-amendment", action="store_true")
    args = parser.parse_args()
    require_external_output(OUT)
    source_panel = OUT / "2026-11-SEC逐股出榜输入.csv"
    raw = json.loads(source_panel.with_suffix(".json").read_text())
    rows = read_rows(source_panel)
    panel_sha = sha(source_panel)
    rule_sha = sha(RULE_FILE)
    if raw["history_csv_sha256"] != panel_sha or raw["frozen_rule_sha256"] != rule_sha:
        raise ValueError("Unbound November baseline")
    monthly_stem = "2026-11毛利补证含10至11月附注"
    monthly, monthly_receipt = bound_rows(
        (f"{monthly_stem}逐股", f"{monthly_stem}覆盖"), "evidence_sha256"
    )
    resolution_path = OUT / "2026-11毛利分歧按季度对账.csv"
    resolution_receipt = json.loads(resolution_path.with_suffix(".json").read_text())
    if (monthly_receipt["input_sha256"] != panel_sha or monthly_receipt["rule_sha256"] != rule_sha
            or monthly_receipt["outcomes_read"] is not False or resolution_receipt["outcomes_read"] is not False
            or resolution_receipt["frozen_rule_sha256"] != rule_sha
            or resolution_receipt["source_evidence_sha256"] != monthly_receipt["evidence_sha256"]
            or sha(resolution_path) != resolution_receipt["evidence_sha256"]):
        raise ValueError("Unbound November supplemental statement evidence")
    resolved = {r["security_id"]: r for r in read_rows(resolution_path)}
    cohort = {(r["month"], r["security_id"]) for r in rows}
    conflicts = {key[1] for key, row in monthly.items()
                 if row["public_conflict"] == "True" and row["momentum_present"] == "True"}
    if len(rows) != len(cohort) or cohort != monthly.keys() or conflicts != resolved.keys():
        raise ValueError("November roster or conflict keys differ")

    changes = Counter()
    amendment_evidence = {}
    with ZipFile(RAW / "submissions.zip") as submissions:
        for row in rows:
            key = row["month"], row["security_id"]
            proof = monthly[key]
            if proof["cutoff_utc"] != row["cutoff_utc"] or proof["ticker"] != row["ticker"]:
                raise ValueError("A supplemental row uses a different security or decision clock")
            if proof["public_conflict"] == "True":
                check = resolved.get(row["security_id"], {})
                if check.get("resolution") == "STANDALONE_QUARTERS_AGREE_CUMULATIVE_TOTAL_DIFFERS":
                    if (check["four_quarters_ratio"] != row["fiscal_ratio"]
                            or check["four_quarters_ratio"] != proof["face_ratio"]):
                        raise ValueError("Resolved standalone ratio differs from the archived inputs")
                    changes["standalone_confirmed"] += 1
                else:
                    changes["unresolved_public_conflicts"] += bool(row["momentum"])
                    for name in ("fiscal_ratio", "gp_at_archive", "gp_archive_assumed_utc",
                                 "gp_actual_available_utc", "gp_report_periods", "gp_version",
                                 "sec_accessions", "sec_actual_acceptance_latest_utc", "sec_filing_date_bound"):
                        row[name] = ""
                    row["gp_clock_status"] = "PUBLIC_FISCAL_NUMERIC_CONFLICT"
                    row["fiscal_status"] = "PUBLIC_FISCAL_NUMERIC_CONFLICT"
                    row["ready_both_with_sec"] = False
            elif proof["new_public_numeric_evidence"] == "True" and proof["face_ratio"]:
                if proof["public_ratio"] != proof["face_ratio"] or row["fiscal_ratio"]:
                    raise ValueError("Candidate input is not the unique new face statement value")
                filings = sec_filings(submissions, row["issuer_cik_candidate"].zfill(10), "2024", "2026")
                deadline = datetime.fromisoformat(row["cutoff_utc"])
                latest, _ = anchor(filings, deadline, row["month_end"])
                available_accessions = {accession for accession, _ in latest.values()}
                references = proof["face_accessions"].split("|")
                if not set(references) <= available_accessions:
                    raise ValueError("Supplemental face statement refers to an ineligible filing version")
                filing_day = max(date.fromisoformat(filings[accession][2]) for accession in references)
                clock = datetime.combine(filing_day + timedelta(days=1), time.min, NY)
                if clock > deadline:
                    raise ValueError("Supplemental reporting day exceeds the conservative trial cutoff")
                row["fiscal_ratio"] = proof["face_ratio"]
                row["gp_at_archive"] = float(Fraction(proof["face_ratio"]))
                row["gp_archive_assumed_utc"] = clock.isoformat()
                row["gp_actual_available_utc"] = ""
                row["gp_report_periods"] = "|".join(
                    f"{filings[accession][0]}:{filings[accession][1]}" for accession in references
                )
                row["gp_version"] = proof["face_accessions"]
                row["gp_clock_status"] = "SEC_FACE_FILING_DATE_BOUND_TRIAL"
                row["fiscal_status"] = "PUBLIC_LATEST_RATIO_RECONSTRUCTED_FROM_FACE"
                row["sec_accessions"] = proof["face_accessions"]
                row["sec_actual_acceptance_latest_utc"] = max(filings[a][3] for a in references).isoformat()
                row["sec_filing_date_bound"] = filing_day.isoformat()
                row["ready_both_with_sec"] = bool(row["momentum"])
                changes["new_face_statement_values"] += 1
        if args.verified_uctt_amendment:
            amendment_evidence = amended_quarter(rows, submissions)
            changes["verified_nonfinancial_amendment"] += 1
    scoreable = sum(bool(row["gp_at_archive"] and row["momentum"]) for row in rows)
    receipt = {**raw, "source_feature_panel_sha256": panel_sha, "outcomes_read": False,
               "november_fiscal_evidence_sha256": monthly_receipt["evidence_sha256"],
               "november_conflict_reconciliation_sha256": resolution_receipt["evidence_sha256"],
               "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
               "input_sec_ratio_and_momentum": scoreable, "reconciliation_changes": dict(changes)}
    suffix = ""
    if amendment_evidence:
        suffix = "含确认修订"
        receipt["confirmed_amendment_evidence"] = amendment_evidence
    with TemporaryDirectory(prefix=".november-trial-panel-", dir=OUT) as temp:
        path = Path(temp) / f"2026-11-原报补证{suffix}出榜输入.csv"
        report = path.with_suffix(".json")
        write_csv(path, rows)
        receipt["history_csv_sha256"] = sha(path)
        report.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        path.replace(OUT / path.name)
        report.replace(OUT / report.name)
    print(json.dumps({"scoreable": scoreable, "changes": changes}, ensure_ascii=False))


if __name__ == "__main__":
    main()
