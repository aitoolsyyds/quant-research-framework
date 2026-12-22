"""Reconcile the November trial using original fiscal periods and complete cost lines."""

from collections import Counter
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from fiscal_clock import NY, anchor, facts_by_filing, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output
from history import sha, write_csv
from november_fiscal_audit import vendor_index
from november_revenue_cost_trial import checked_amounts
from november_single_gap_trial import checked_text
from research import read_rows


def apld(docs):
    checked_amounts(docs["Q2"], {"total revenue": [126589], "cost of revenues": [100553]})
    checked_amounts(docs["Q3"], {"total revenue": [126637, 52921, 352562],
                                 "cost of revenues (1)": [72832, 49141, 235398]})
    checked_amounts(docs["FY"], {"total revenue": [611311, 228569],
                                 "services cost of revenue": [396858, 216759],
                                 "data center rental and other cost of revenue": [56771]})
    checked_amounts(docs["Q1"], {"total revenue": [341875, 80934],
                                 "services and other cost of revenue": [245709, 58831],
                                 "data center rental and other cost of revenue": [43862, 140]})
    return {
        "2025-11-30": (126589, 100553, "Q2"),
        "2026-02-28": (126637, 72832, "Q3"),
        "2026-05-31": (611311 - 352562, 396858 + 56771 - 235398, "FY|Q3"),
        "2026-08-31": (341875, 245709 + 43862, "Q1"),
    }


def keel(docs):
    checked_amounts(docs["FY"], {"revenues": [229276, 133274, 120400],
                                 "cost of revenues": [248180, 149186, 144142],
                                 "gross loss": [18904, 15912, 23742]})
    checked_amounts(docs["FY"], {"revenues": [52748, 67969, 60908, 47651]})
    checked_amounts(docs["Q3"], {"revenues": [27603, 67969, 95025, 176528],
                                 "cost of revenues": [42201, 70221, 222681, 182390],
                                 "gross loss": [14598, 2252, 127656, 5862]})
    return {
        "2025-12-31": (229276 - 176528, 248180 - 182390, "FY|Q3"),
        "2026-03-31": (36992, 63297, "Q1"),
        "2026-06-30": (30430, 117183, "Q2"),
        "2026-09-30": (27603, 42201, "Q3"),
    }


def main():
    require_external_output(OUT)
    baseline = OUT / "2026-11-收入成本配对出榜输入.csv"
    source = json.loads(baseline.with_suffix(".json").read_text())
    if (source["history_csv_sha256"] != sha(baseline) or source["frozen_rule_sha256"] != sha(RULE_FILE)
            or source["outcomes_read"] is not False):
        raise ValueError("Prior panel or frozen rule differs from its receipt")
    rows = read_rows(baseline)
    stem = "2026-11毛利补证含10至11月附注"
    controls, receipt = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    roster = {(row["month"], row["security_id"]) for row in rows}
    if (len(rows) != len(roster) or len(rows) != 400 or roster != controls.keys()
            or source["november_fiscal_evidence_sha256"] != receipt["evidence_sha256"]):
        raise ValueError("The original cohort and financial controls must be preserved")

    archives = [OUT / name for name in ("2026-11季度财报对齐原报", "2026-11收入成本配对原报",
                                       "2026-11单项缺口原报补档")]
    evidence = []
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as book:
        for ticker, compute in (("APLD", apld), ("KEEL", keel)):
            row, = [row for row in rows if row["ticker"] == ticker]
            if row["gp_at_archive"] or not row["momentum"]:
                raise ValueError(f"Unexpected feature input for {ticker}")
            cik = row["issuer_cik_candidate"].zfill(10)
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filing = sec_filings(submissions, cik, "2025", "2026")
            latest, intraday = anchor(filing, cutoff, row["month_end"])
            periods = sorted(latest)[-4:]
            by_period = {period: latest[period][0] for period in periods}
            refs = set(by_period.values())
            documents, accessions = {}, {}
            for archive in archives:
                entries = json.loads((archive / "RECEIPT.json").read_text())
                for key, entry in entries.items():
                    if key.startswith(ticker + "_") and entry["accession"] in refs:
                        accession = entry["accession"]
                        form, period, day, accepted = filing[accession]
                        if (form != entry["form"] or period != entry.get("report_period", period)
                                or day != entry["filed_date"]
                                or accepted != datetime.fromisoformat(entry["accepted_utc"])):
                            raise ValueError(f"SEC receipt differs from filing index for {accession}")
                        label = key.split("_", 1)[1]
                        documents[label] = checked_text(archive, entry, cutoff, cik)
                        accessions[label] = accession
            if ticker == "KEEL":
                checked_amounts(documents["Q1"], {"revenues": [36992], "cost of revenues": [63297]})
                checked_amounts(documents["Q2"], {"revenues": [30430, 60908, 67422],
                                                 "cost of revenues": [117183, 64794, 180480]})
            quarters = compute(documents)
            if periods != list(quarters) or any(f[1] in quarters or f[1] >= periods[-1] for _, f in intraday):
                raise ValueError(f"Reconstructed periods differ from the eligible filings for {ticker}")
            archive = vendor_index({ticker}, cutoff.astimezone(NY).date().isoformat())[ticker]
            for period, (revenue, cost, keys) in quarters.items():
                values = (revenue * 1000, cost * 1000, (revenue - cost) * 1000)
                vendor_values = tuple(map(str, values))
                matches = [r for (kind, day, _), group in archive.items() if kind == "ARQ" and day == period
                           for r in group if (r["revenue"], r["cor"], r["gp"]) == vendor_values]
                if not matches:
                    raise ValueError(f"Original quarter differs from the archive for {ticker} {period}")
                evidence.append(dict(ticker=ticker, security_id=row["security_id"], period=period,
                                     revenue_usd=values[0], cost_usd=values[1], gross_profit_usd=values[2],
                                     original_accessions="|".join(accessions[key] for key in keys.split("|")),
                                     period_primary_filing=by_period[period],
                                     vendor_row_date="|".join(sorted({r["date"] for r in matches}))))
            facts = facts_by_filing(book, cik, filing)
            assets, = {v for start, v in facts[by_period[periods[-1]]]["Assets"] if start is None and v > 0}
            gross = 1000 * sum(revenue - cost for revenue, cost, _ in quarters.values())
            ratio = Fraction(gross, assets)
            if ratio != Fraction(controls[(row["month"], row["security_id"])]["vendor_ratio_candidate"]):
                raise ValueError(f"Public ratio differs from the original numeric control for {ticker}")
            last_day = max(date.fromisoformat(filing[a][2]) for a in refs)
            clock = datetime.combine(last_day + timedelta(days=1), time.min, NY)
            if clock > cutoff:
                raise ValueError(f"Reconstructed fiscal inputs exceeded the cutoff for {ticker}")
            row.update(fiscal_ratio=str(ratio), gp_at_archive=float(ratio), gp_actual_available_utc="",
                       gp_archive_assumed_utc=clock.isoformat(), gp_clock_status="SEC_MATCHED_QUARTERS_TRIAL",
                       fiscal_status="PUBLIC_FISCAL_PERIODS_RECONSTRUCTED", gp_version="|".join(sorted(refs)),
                       gp_report_periods="|".join(f"{filing[a][0]}:{filing[a][1]}" for a in sorted(refs)),
                       sec_accessions="|".join(sorted(refs)), sec_filing_date_bound=last_day.isoformat(),
                       sec_actual_acceptance_latest_utc=max(filing[a][3] for a in refs).isoformat(),
                       ready_both_with_sec=True)

    scoreable = sum(bool(row["momentum"] and row["gp_at_archive"]) for row in rows)
    if scoreable != source["input_sec_ratio_and_momentum"] + 2:
        raise ValueError("Only the two verified inputs may increase coverage")
    with TemporaryDirectory(dir=OUT, prefix=".quarter-alignment-") as directory:
        stage = Path(directory)
        audit = stage / "2026-11季度财报对齐逐股.csv"
        panel = stage / "2026-11-季度财报对齐出榜输入.csv"
        manifest = panel.with_suffix(".json")
        write_csv(audit, evidence)
        write_csv(panel, rows)
        manifest.write_text(json.dumps({
            **source, "history_csv_sha256": sha(panel), "input_sec_ratio_and_momentum": scoreable,
            "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
            "quarter_alignment_evidence_sha256": sha(audit),
            "quarter_alignment_original_receipts": {a.name: sha(a / "RECEIPT.json") for a in archives},
            "historical_delivery_verified": False,
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for path in (audit, panel, manifest):
            path.replace(OUT / path.name)
    print(json.dumps({"scoreable": scoreable, "audit_sha256": sha(OUT / audit.name)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
