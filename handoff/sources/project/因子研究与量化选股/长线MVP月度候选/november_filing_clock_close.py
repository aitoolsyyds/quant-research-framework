"""Close the November SEC index gap without using filings from after the decision cutoff."""

from collections import Counter
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import NY, anchor, facts_by_filing, gross_profit, quarter_value, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, records, require_external_output
from history import sha, write_csv
from november_consolidated_costs import COMPONENTS, statement_amounts
from november_single_gap_trial import checked_text, has_reported_amount
from research import read_rows


def current_values(index, e):
    descriptor = json.loads((index / "RECEIPT.json").read_text())[e["ticker"]]
    path = index / descriptor["file"]
    if descriptor["accession"] != e["accession"] or descriptor["sha256"] != sha(path):
        raise ValueError(f"Company Facts evidence differs from the SEC filing: {e['ticker']}")
    values = json.loads(path.read_text())
    for group in values.values():
        if any(item["accn"] != e["accession"] or item["filed"] != e["filed_date"] for item in group):
            raise ValueError("Unexpected SEC fact version")
    assets, = {item["val"] for item in values["Assets"] if item["end"] == e["report_period"] and item["val"] > 0}
    return {kind: {(item.get("start"), item["end"]): item["val"] for item in group}
            for kind, group in values.items() if kind != "Assets"}, assets


def walmart(rows, values, document, e):
    current = statement_amounts(document, e["cik"], COMPONENTS["WMT"])
    current = {tuple(d.isoformat() for d in span): total for span, total in current.items()}
    expected = {span: (revenue, values["CostOfRevenue"][span])
                for span, revenue in values["Revenues"].items()}
    if current != expected:
        raise ValueError("WMT consolidated statement differs from SEC Company Facts")
    new_quarter = current[("2026-08-01", "2026-10-31")]
    ytd = current[("2026-02-01", "2026-10-31")]
    saved = {r["period"]: (int(r["revenue_usd"]), int(r["cost_usd"])) for r in rows if r["ticker"] == "WMT"}
    first_two = [saved[day] for day in ("2026-04-30", "2026-07-31")]
    if tuple(map(sum, zip(new_quarter, *first_two, strict=True))) != ytd:
        raise ValueError("WMT three reported quarters do not add up to the newly filed nine-month figures")
    fourth_revenue, fourth_cost = saved["2026-01-31"]
    return ytd[0] - ytd[1] + fourth_revenue - fourth_cost


def nutanix(book, filings, latest, values, document, e):
    previous, current = (values["GrossProfit"][(year + "-08-01", year + "-10-31")]
                         for year in ("2025", "2026"))
    if not all(has_reported_amount(document, "gross profit", n // 1000) for n in (previous, current)):
        raise ValueError("NTNX comparative quarters are missing from the original statement")
    facts = facts_by_filing(book, e["cik"].zfill(10), filings)
    periods = ("2025-10-31", "2026-01-31", "2026-04-30", "2026-07-31")
    quarters = [quarter_value(date.fromisoformat(day), latest, facts) for day in periods]
    _, annual = gross_profit(facts[latest[periods[-1]][0]], date.fromisoformat(periods[-1]), 345, 390)
    if previous != quarters[0][1] or annual != sum(q[1] for q in quarters):
        raise ValueError("NTNX annual gross profit does not reconcile to the four original quarters")
    refs = {a for quarter in quarters for a in quarter[2]}
    return annual - previous + current, refs


def main():
    require_external_output(OUT)
    prior = OUT / "2026-11-合并报表成本出榜输入.csv"
    manifest = json.loads(prior.with_suffix(".json").read_text())
    prior_audit = OUT / "2026-11合并报表成本逐股核对.csv"
    if (manifest["history_csv_sha256"] != sha(prior) or manifest["frozen_rule_sha256"] != sha(RULE_FILE)
            or manifest["consolidated_costs_evidence_sha256"] != sha(prior_audit)
            or manifest["outcomes_read"] is not False):
        raise ValueError("November baseline no longer matches its evidence")
    rows = read_rows(prior)
    by_cik = {int(r["issuer_cik_candidate"]): r for r in rows if r["issuer_cik_candidate"]}
    if len(rows) != 400 or len({r["security_id"] for r in rows}) != 400:
        raise ValueError("Original November cohort is incomplete")
    daily = OUT / "2026-11月末SEC每日申报索引"
    filings = OUT / "2026-11月末SEC原报与受理时刻"
    details = json.loads((filings / "RECEIPT.json").read_text())
    indices = json.loads((daily / "RECEIPT.json").read_text())
    extracted = {}
    for day, receipt in indices.items():
        path = daily / receipt["file"]
        if sha(path) != receipt["sha256"]:
            raise ValueError(f"Daily index hash mismatch: {day}")
        for line in path.read_text(encoding="latin-1").splitlines():
            fields = line.split("|")
            if len(fields) == 5 and fields[0].isdigit() and int(fields[0]) in by_cik:
                cik, _, form, filed, link = fields
                if form in {"10-Q", "10-K", "10-Q/A", "10-K/A"}:
                    extracted[Path(link).stem] = (int(cik), datetime.strptime(filed, "%Y%m%d").date().isoformat(), form)
    if extracted != {e["accession"]: (int(e["cik"]), e["filed_date"], e["form"]) for e in details.values()}:
        raise ValueError("Issuer details do not cover the entire daily-index difference")
    panel_audit = read_rows(prior_audit)
    sec_notes = OUT / "SEC原报附注补档-2026年10至11月" / "2026_11_notes.zip"
    numeric = OUT / "2026-11月末SEC最新指标披露"
    evidence = []
    with ZipFile(RAW / "submissions.zip") as sub, ZipFile(RAW / "companyfacts.zip") as book, ZipFile(sec_notes) as notes:
        ix = {cik: sec_filings(sub, str(cik).zfill(10), "2024", "2026") for cik in by_cik}
        absent = {r["adsh"] for r in records(notes, "sub.tsv") if r["cik"].isdigit() and int(r["cik"]) in by_cik
                  and r["form"] in {"10-Q", "10-K", "10-Q/A", "10-K/A"} and r["adsh"] not in ix[int(r["cik"])]}
        updated = set()
        for ticker, filing in details.items():
            cik = int(filing["cik"])
            row = by_cik[cik]
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            accepted = datetime.fromisoformat(filing["accepted_utc"])
            gross = assets = old_ratio = None
            if accepted > cutoff:
                state = "AFTER_CUTOFF_EXCLUDED"
            else:
                if (filing["filed_date"] >= cutoff.astimezone(NY).date().isoformat()
                        or filing["report_period"] > row["month_end"]):
                    raise ValueError("New filing falls outside the confirmed date policy")
                document = checked_text(filings, filing, cutoff, str(cik))
                values, assets = current_values(numeric, filing)
                old = ix[cik]
                latest, _ = anchor(old, cutoff, row["month_end"])
                if ticker == "WMT":
                    gross = walmart(panel_audit, values, document, filing)
                    refs = {a for r in panel_audit if r["ticker"] == ticker for a in r["accessions"].split("|")}
                elif ticker == "NTNX":
                    gross, refs = nutanix(book, old, latest, values, document, filing)
                else:
                    raise ValueError(f"Unreviewed timely new filing: {ticker}")
                accession = filing["accession"]
                labels = [f"{old[a][0]}:{old[a][1]}" for a in sorted(refs)]
                labels.append(f"{filing['form']}:{filing['report_period']}")
                ratio = Fraction(gross, assets)
                clock = datetime.combine(date.fromisoformat(filing["filed_date"]) + timedelta(days=1), time.min, NY)
                old_ratio = row["gp_at_archive"]
                row.update(fiscal_ratio=str(ratio), gp_at_archive=float(ratio), gp_actual_available_utc="",
                           gp_archive_assumed_utc=clock.isoformat(), gp_clock_status="SEC_MONTH_END_SUPPLEMENT_TRIAL",
                           fiscal_status="PUBLIC_MONTH_END_FILING_RECONSTRUCTED",
                           gp_version="|".join(sorted(refs | {accession})), gp_report_periods="|".join(labels),
                           sec_accessions="|".join(sorted(refs | {accession})),
                           sec_filing_date_bound=filing["filed_date"], sec_actual_acceptance_latest_utc=accepted.isoformat(),
                           ready_both_with_sec=True)
                updated.add(accession)
                state = "RECONSTRUCTED_BEFORE_CUTOFF"
            evidence.append({
                "ticker": ticker, "security_id": row["security_id"], "accession": filing["accession"],
                "report_period": filing["report_period"], "sec_accepted_utc": accepted.isoformat(),
                "cutoff_utc": cutoff.isoformat(), "state": state, "current_gross_profit_usd": gross,
                "current_assets_usd": assets, "previous_stale_ratio": old_ratio,
                "current_ratio": row["fiscal_ratio"] if gross is not None else None, "original_url": filing["url"],
            })
        if updated != absent:
            raise ValueError("The cutoff supplement does not reconcile to the complete November SEC notes index")
    scoreable = sum(bool(r["momentum"] and r["gp_at_archive"]) for r in rows)
    if scoreable != manifest["input_sec_ratio_and_momentum"]:
        raise ValueError("Two refreshed inputs must preserve the scoreable roster count")
    with TemporaryDirectory(dir=OUT, prefix=".month-end-index-audit-") as temp:
        stage = Path(temp)
        audit = stage / "2026-11月末申报时点逐股核对.csv"
        panel = stage / "2026-11-月末申报时点出榜输入.csv"
        receipt = panel.with_suffix(".json")
        write_csv(audit, evidence)
        write_csv(panel, rows)
        receipt.write_text(json.dumps({
            **manifest, "history_csv_sha256": sha(panel), "month_end_sec_evidence_sha256": sha(audit),
            "input_fiscal_statuses": dict(Counter(row["fiscal_status"] for row in rows)),
            "month_end_sec_indices_sha256": sha(daily / "RECEIPT.json"),
            "month_end_originals_sha256": sha(filings / "RECEIPT.json"),
            "month_end_companyfacts_sha256": sha(numeric / "RECEIPT.json"),
            "month_end_november_notes_sha256": sha(sec_notes),
            "month_end_updated_accessions": sorted(updated),
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for path in (audit, panel, receipt):
            path.replace(OUT / path.name)
    print(json.dumps({"scoreable": scoreable, "refreshed": len(updated), "after_cutoff": len(evidence) - len(updated)}))


if __name__ == "__main__":
    main()
