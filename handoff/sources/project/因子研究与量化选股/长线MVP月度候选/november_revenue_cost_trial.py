"""Reconcile selected November gross-profit inputs from explicit revenue and cost lines."""

from collections import Counter
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from fiscal_clock import NY, anchor, facts_by_filing, quarter_value, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output
from history import sha, write_csv
from november_single_gap_trial import checked_text
from research import read_rows


def contains_row(document, label, values):
    for tr in document.find_all("tr"):
        row = " ".join(tr.get_text(" ", strip=True).casefold().split())
        if not row.startswith(label + " ") or "%" in row:
            continue
        numbers = [Fraction(value.replace(",", "")) for value in
                   re.findall(r"\d[\d,]*(?:\.\d+)?", row[len(label):])]
        if numbers[:len(values)] == [Fraction(str(value)) for value in values]:
            return True
    return False


def checked_amounts(document, labels):
    if not all(contains_row(document, label, values) for label, values in labels.items()):
        raise ValueError("The original consolidated statement does not reproduce reviewed figures")


def annual(document, ticker):
    if ticker == "CPRT":
        layout = {"total service revenues and vehicle sales": [4666209, 4646958, 4236823],
                  "facility operations": [1965888, 1944318, 1710084],
                  "cost of vehicle sales": [616463, 602997, 619487]}
        scope = "facility operations expenses consist primarily of"
        scaling = 1000
    else:
        layout = {"total net revenues": ["37910.6", "37184.4", "36176.2"],
                  "product and distribution costs": ["12235.2", "11658.2", "11180.6"],
                  "coffeehouse operating expenses": ["17189.8", "17058.9", "15286.5"]}
        scope = "coffeehouse operating expenses consist of costs incurred in our company-operated coffeehouses"
        scaling = 1_000_000
    checked_amounts(document, layout)
    normalized = " ".join(document.get_text(" ", strip=True).casefold().split())
    if scope not in normalized:
        raise ValueError(f"The reviewed expense scope changed: {ticker}")
    rev, first, second = (Fraction(str(values[0])) * scaling for values in layout.values())
    return rev - first - second, rev, first, second


def krystal(documents):
    required = {
        "FY": ([389130, 290515, 50699], [23049, 20061, 3094]),
        "Q4": ([107105, 91139, 15966], [6592, 4949, 1643]),
        "Q1": ([116357, 88183], [6323, 5028]),
        "Q2": ([119222, 96042, 235579, 184225], [6437, 7165, 12760, 12193]),
        "Q3": ([127341, 97800, 362920, 282025], [7556, 4263, 20316, 16457]),
    }
    for q, (revenue, cost) in required.items():
        checked_amounts(documents[q], {"product revenue, net": revenue, "cost of goods sold": cost})
    revenues = sum(required[q][0][0] for q in ("Q1", "Q2", "Q3"))
    costs = sum(required[q][1][0] for q in ("Q1", "Q2", "Q3"))
    if (revenues, costs) != (required["Q3"][0][2], required["Q3"][1][2]):
        raise ValueError("Standalone 2026 quarterly sales and costs do not match year-to-date amounts")
    if (required["FY"][0][0] - required["Q3"][0][3], required["FY"][1][0] - required["Q3"][1][3]) != (
            required["Q4"][0][0], required["Q4"][1][0]):
        raise ValueError("KRYS fourth quarter does not reconcile to the annual and comparative figures")
    annual_revenue = (revenues + required["Q4"][0][0]) * 1000
    annual_cost = (costs + required["Q4"][1][0]) * 1000
    return annual_revenue - annual_cost, annual_revenue, annual_cost, 0


def main():
    require_external_output(OUT)
    previous = OUT / "2026-11-单项缺口补证出榜输入.csv"
    source = json.loads(previous.with_suffix(".json").read_text())
    if (source["history_csv_sha256"] != sha(previous) or source["frozen_rule_sha256"] != sha(RULE_FILE)
            or source["outcomes_read"] is not False):
        raise ValueError("The current feature panel does not match its frozen receipt")
    rows = read_rows(previous)
    roster = {(row["month"], row["security_id"]) for row in rows}
    stem = "2026-11毛利补证含10至11月附注"
    vendor, vendor_receipt = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    if (len(rows) != 400 or len(roster) != 400 or roster != vendor.keys()
            or source["november_fiscal_evidence_sha256"] != vendor_receipt["evidence_sha256"]):
        raise ValueError("November cost review must preserve the original cohort")
    archive = OUT / "2026-11收入成本配对原报"
    receipt_path = archive / "RECEIPT.json"
    original = json.loads(receipt_path.read_text())
    evidence = []
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as book:
        for ticker in ("APLD", "CPRT", "KRYS", "SBUX"):
            row, = [r for r in rows if r["ticker"] == ticker]
            if row["gp_at_archive"] or not row["momentum"]:
                raise ValueError(f"Expected an unscorable gross-profit input for {ticker}")
            cik = row["issuer_cik_candidate"].zfill(10)
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filing = sec_filings(submissions, cik, "2024", "2026")
            latest, same_day = anchor(filing, cutoff, row["month_end"])
            end = max(latest)
            docs = {name.split("_", 1)[1]: meta for name, meta in original.items() if name.startswith(ticker + "_")}
            documents = {key: checked_text(archive, value, cutoff, cik) for key, value in docs.items()}
            facts = facts_by_filing(book, cik, filing)
            assets, = {value for start, value in facts[latest[end][0]]["Assets"] if start is None and value > 0}
            periods = sorted(latest)[-4:]
            refs = {latest[end][0]}
            if ticker in {"CPRT", "SBUX"}:
                if latest[end][0] != docs["FY"]["accession"] or docs["FY"]["form"] != "10-K":
                    raise ValueError(f"Different annual statement applies: {ticker}")
                gross, revenue, cost_a, cost_b = annual(documents["FY"], ticker)
                periods = [end]
                quarterly_cost = None
            elif ticker == "KRYS":
                if len(periods) != 4 or [latest[p][0] for p in periods] != [
                        docs[q]["accession"] for q in ("FY", "Q1", "Q2", "Q3")]:
                    raise ValueError("KRYS original version sequence differs")
                refs.update(latest[p][0] for p in periods)
                gross, revenue, cost_a, cost_b = krystal(documents)
                quarterly_cost = None
            else:
                if latest[end][0] != docs["Q1"]["accession"] or len(periods) != 4:
                    raise ValueError("APLD original version sequence differs")
                checked_amounts(documents["Q1"], {"total revenue": [341875, 80934],
                                                 "services and other cost of revenue": [245709, 58831],
                                                 "data center rental and other cost of revenue": [43862, 140]})
                revenue, cost_a, cost_b = (341875000, 245709000, 43862000)
                quarterly_cost = cost_a + cost_b
                prior_quarters = [quarter_value(date.fromisoformat(day), latest, facts) for day in periods[:-1]]
                if any(value is None for value in prior_quarters):
                    raise ValueError("APLD is missing a prior complete quarter")
                refs.update(a for value in prior_quarters for a in value[2])
                gross = revenue - quarterly_cost + sum(value[1] for value in prior_quarters)
            if any(f[1] in periods or f[1] >= end for _, f in same_day):
                raise ValueError(f"A same-day statement version remains unresolved: {ticker}")
            value = gross / assets
            comparator = vendor[(row["month"], row["security_id"])]["vendor_ratio_candidate"]
            matched = bool(comparator) and value == Fraction(comparator)
            admitted = matched
            if admitted:
                day = max(date.fromisoformat(filing[a][2]) for a in refs)
                day = max(day, *(date.fromisoformat(meta["filed_date"]) for meta in docs.values()))
                clock = datetime.combine(day + timedelta(days=1), time.min, NY)
                if clock > cutoff:
                    raise ValueError(f"Original filing evidence exceeds trial cutoff: {ticker}")
                row.update(
                    fiscal_ratio=str(value), gp_at_archive=float(value), gp_actual_available_utc="",
                    gp_archive_assumed_utc=clock.isoformat(), gp_clock_status="SEC_MATCHED_REVENUE_AND_COST_TRIAL",
                    fiscal_status="PUBLIC_REVENUE_AND_COST_RECONSTRUCTED", gp_version="|".join(sorted(refs)),
                    gp_report_periods="|".join(f"{filing[a][0]}:{filing[a][1]}" for a in sorted(refs)),
                    sec_accessions="|".join(sorted(refs)), sec_filing_date_bound=day.isoformat(),
                    sec_actual_acceptance_latest_utc=max(filing[a][3] for a in refs).isoformat(),
                    ready_both_with_sec=True,
                )
            evidence.append({
                "ticker": ticker, "security_id": row["security_id"], "gross_profit_usd": gross, "assets_usd": assets,
                "reviewed_revenue_usd": revenue, "cost_line_a_usd": cost_a, "cost_line_b_usd": cost_b,
                "current_quarter_cost_usd": quarterly_cost, "public_ratio": value, "vendor_ratio": comparator,
                "absolute_numerator_difference_usd": abs(gross - Fraction(comparator) * assets) if comparator else None,
                "matches_vendor_numeric_value": matched, "admitted_to_trial": admitted,
                "original_accessions": "|".join(sorted(refs)),
            })
    count = sum(row["admitted_to_trial"] for row in evidence)
    scoreable = sum(bool(row["momentum"] and row["gp_at_archive"]) for row in rows)
    if scoreable != source["input_sec_ratio_and_momentum"] + count:
        raise ValueError("Trial coverage did not change by the reviewed issuer count")
    with TemporaryDirectory(prefix=".november-paired-cost-", dir=OUT) as temp:
        stage = Path(temp)
        audit = stage / "2026-11收入成本配对逐股对账.csv"
        summary = audit.with_suffix(".json")
        panel = stage / "2026-11-收入成本配对出榜输入.csv"
        manifest = panel.with_suffix(".json")
        write_csv(audit, evidence)
        write_csv(panel, rows)
        report = {
            "admitted": count, "scoreable": scoreable, "input_sha256": sha(previous),
            "evidence_sha256": sha(audit), "original_receipt_sha256": sha(receipt_path),
            "frozen_rule_sha256": sha(RULE_FILE), "outcomes_read": False,
            "historical_delivery_verified": False,
        }
        summary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        manifest.write_text(json.dumps({
            **source, "history_csv_sha256": sha(panel), "input_sec_ratio_and_momentum": scoreable,
            "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
            "revenue_cost_evidence_sha256": sha(audit),
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for file in (audit, summary, panel, manifest):
            file.replace(OUT / file.name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
