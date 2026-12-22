"""Rebuild specific November trial values using matched annual and quarterly disclosures."""

from collections import Counter
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from bs4 import BeautifulSoup

from custom_gross_audit import bound_rows
from fiscal_clock import NY, anchor, facts_by_filing, quarter_value
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output, sec_filings
from history import sha, write_csv
from research import read_rows

# All amounts below are in thousands of US dollars, as shown in the reviewed disclosures.
QUARTERS = {
    "FSLY": (105960, 356203),
    "KEEL": (-23742, -18904),
    "OUST": (37452, 83436),
    "USAR": (195, 195),
}


def checked_text(directory, entry, cutoff, cik):
    file = directory / entry["file"]
    if (file.stat().st_size != entry["bytes"] or sha(file) != entry["sha256"]
            or int(entry["cik"]) != int(cik)
            or datetime.fromisoformat(entry["accepted_utc"]) > cutoff
            or entry["filed_date"] >= cutoff.astimezone(NY).date().isoformat()):
        raise ValueError(f"Unbound or untimely original: {file.name}")
    return BeautifulSoup(file.read_bytes(), "html.parser")


def has_reported_amount(document, label, amount, *, first=False):
    for tr in document.find_all("tr"):
        row = " ".join(tr.get_text(" ", strip=True).split()).casefold()
        match = re.match(label + r"\b", row)
        if not match:
            continue
        text = row[match.end():]
        numbers = re.findall(r"\(?\s*\d[\d,]*\s*\)?", text)
        values = [(-1 if "(" in value else 1) * int(re.sub(r"\D", "", value)) for value in numbers]
        if amount in (values[:1] if first else values):
            return True
    return False


def main():
    require_external_output(OUT)
    previous = OUT / "2026-11-核对剩余修订出榜输入.csv"
    manifest = json.loads(previous.with_suffix(".json").read_text())
    if manifest["history_csv_sha256"] != sha(previous) or manifest["frozen_rule_sha256"] != sha(RULE_FILE):
        raise ValueError("The previous November trial input no longer matches its receipt")
    rows = read_rows(previous)
    roster = {(r["month"], r["security_id"]) for r in rows}
    if len(rows) != len(roster) or len(rows) != 400:
        raise ValueError("Expected the exact 400-seat November pool")
    stem = "2026-11毛利补证含10至11月附注"
    vendor, prior = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    if (vendor.keys() != roster or manifest["november_fiscal_evidence_sha256"] != prior["evidence_sha256"]
            or prior["outcomes_read"] is not False or manifest["outcomes_read"] is not False):
        raise ValueError("The vendor numeric controls differ from the trial cohort")
    root = OUT / "2026-11单项缺口原报补档"
    receipt_path = root / "RECEIPT.json"
    receipt = json.loads(receipt_path.read_text())
    result = []
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as book:
        for ticker in sorted({*QUARTERS, "TWST"}):
            row, = [r for r in rows if r["ticker"] == ticker]
            if not row["momentum"] or row["gp_at_archive"]:
                raise ValueError(f"{ticker} is no longer a missing trial input")
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            cik = row["issuer_cik_candidate"].zfill(10)
            filings = sec_filings(submissions, cik, "2024", "2026")
            citations = [receipt[f"{ticker}_FY"]]
            annual_release = checked_text(root, citations[0], cutoff, cik)
            if ticker == "FSLY":
                amendment = receipt["FSLY_amendment"]
                source = checked_text(root, amendment, cutoff, cik)
                text = " ".join(source.get_text(" ", strip=True).casefold().split())
                if ("part ii, item 9a" not in text
                        or "does not amend, update or change any other items" not in text):
                    raise ValueError("Fastly's original financial statements may have been amended")
                effective, _ = anchor(filings, cutoff, row["month_end"])
                if effective["2025-12-31"][0] != amendment["accession"]:
                    raise ValueError("Fastly's effective 10-K amendment is different")
                del filings[amendment["accession"]]
                citations.append(amendment)
            latest, same_day = anchor(filings, cutoff, row["month_end"])
            facts = facts_by_filing(book, cik, filings)
            end = max(latest)
            assets, = {value for start, value in facts[latest[end][0]]["Assets"] if start is None and value > 0}
            quarter_amount = None
            if ticker == "TWST":
                required = [(r"revenue(?: \[1\])?", 459433), ("cost of revenue", 218632),
                            ("gross profit", 240801), ("total assets", 1121808)]
                if (latest[end][0] != citations[0]["accession"] or assets != 1121808000
                        or not all(has_reported_amount(annual_release, label, amount, first=True)
                                   for label, amount in required)):
                    raise ValueError("Cannot reproduce the consolidated annual TWST arithmetic")
                periods = [end]
                gross = (459433 - 218632) * 1000
                supporting = {latest[end][0]}
            else:
                q4, annual = QUARTERS[ticker]
                citations.append(receipt[f"{ticker}_Q4"])
                release = checked_text(root, citations[-1], cutoff, cik)
                label = r"gross (?:profit|loss)"
                if (not has_reported_amount(annual_release, label, annual, first=True)
                        or not has_reported_amount(release, label, q4, first=ticker != "KEEL")
                        or not has_reported_amount(release, label, annual)):
                    raise ValueError(f"Quarter/fiscal-year earnings figures cannot be reproduced: {ticker}")
                periods = sorted(latest)[-4:]
                if len(periods) != 4 or periods[0] != "2025-12-31" or (
                        latest[periods[0]][0] != citations[0]["accession"]):
                    raise ValueError(f"Quarter or annual version differs: {ticker}")
                quarters = [quarter_value(date.fromisoformat(day), latest, facts) for day in periods]
                if (quarters[0] is not None and quarters[0][1] != q4 * 1000) or any(
                        quarter is None or date.fromisoformat(quarter[0]) != date.fromisoformat(day) + timedelta(days=1)
                        for day, quarter in zip(periods[:-1], quarters[1:], strict=True)):
                    raise ValueError(f"Cannot reconcile four contiguous standalone quarters: {ticker}")
                quarter_amount = q4 * 1000
                gross = quarter_amount + sum(quarter[1] for quarter in quarters[1:])
                supporting = {latest[periods[0]][0], *(accession for quarter in quarters[1:] for accession in quarter[2])}
            if any(f[1] in periods or f[1] >= periods[-1] for _, f in same_day):
                raise ValueError(f"Same-day financial version cannot be resolved: {ticker}")
            value = gross / assets
            alternative = vendor[(row["month"], row["security_id"])]["vendor_ratio_candidate"]
            state = "REBUILT_PUBLIC_STATEMENTS"
            if alternative and Fraction(alternative) != value:
                state = "ARCHIVED_VENDOR_NUMERIC_CONFLICT_RETAINED"
            if state == "REBUILT_PUBLIC_STATEMENTS":
                filed_days = [date.fromisoformat(filings[a][2]) for a in supporting]
                filed_days.extend(date.fromisoformat(doc["filed_date"]) for doc in citations)
                day = max(filed_days)
                clock = datetime.combine(day + timedelta(days=1), time.min, NY)
                if clock > cutoff:
                    raise ValueError(f"Supporting disclosure arrived after the modeled cutoff: {ticker}")
                row.update(
                    gp_at_archive=float(value), fiscal_ratio=str(value), gp_actual_available_utc="",
                    gp_archive_assumed_utc=clock.isoformat(), gp_clock_status="SEC_CROSS_CHECKED_DISCLOSURE_TRIAL",
                    fiscal_status=state, gp_version="|".join(sorted(supporting)),
                    gp_report_periods="|".join(f"{filings[a][0]}:{filings[a][1]}" for a in sorted(supporting)),
                    sec_accessions="|".join(sorted(supporting)), sec_filing_date_bound=day.isoformat(),
                    sec_actual_acceptance_latest_utc=max(filings[a][3] for a in supporting).isoformat(),
                    ready_both_with_sec=True,
                )
            result.append({
                "ticker": ticker, "security_id": row["security_id"], "quarter_gross_usd": quarter_amount,
                "gross_profit_usd": gross, "assets_usd": assets, "public_ratio": value, "vendor_ratio": alternative,
                "periods": "|".join(periods), "financial_statement_accessions": "|".join(sorted(supporting)),
                "additional_disclosures": "|".join(doc["accession"] for doc in citations),
                "state": state,
            })
    scoreable = sum(bool(row["momentum"] and row["gp_at_archive"]) for row in rows)
    states = Counter(row["state"] for row in result)
    if scoreable != manifest["input_sec_ratio_and_momentum"] + states["REBUILT_PUBLIC_STATEMENTS"]:
        raise ValueError("Unexpected change to the trial roster")
    with TemporaryDirectory(prefix=".november-single-gap-", dir=OUT) as temp:
        stage = Path(temp)
        evidence = stage / "2026-11单项缺口公开披露复算.csv"
        report = evidence.with_suffix(".json")
        panel = stage / "2026-11-单项缺口补证出榜输入.csv"
        combined = panel.with_suffix(".json")
        write_csv(evidence, result)
        write_csv(panel, rows)
        summary = {
            "prior_input_sha256": sha(previous), "frozen_rule_sha256": sha(RULE_FILE),
            "source_receipt_sha256": sha(receipt_path), "evidence_sha256": sha(evidence),
            "states": dict(states), "scoreable": scoreable,
            "outcomes_read": False, "historical_price_delivery_verified": False,
        }
        report.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        combined.write_text(json.dumps({
            **manifest, "history_csv_sha256": sha(panel),
            "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
            "input_sec_ratio_and_momentum": scoreable, "single_gap_evidence_sha256": sha(evidence),
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for f in (evidence, report, panel, combined):
            f.replace(OUT / f.name)
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
