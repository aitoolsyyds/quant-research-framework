"""Corroborate archived GP/AT with dated EDGAR filings, without reading outcomes."""

from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from history import HERE, INPUTS, sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings

REVENUE = ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet")
COST = ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold")
TAGS = ("Assets", "GrossProfit", *REVENUE, *COST)


def facts_by_filing(book, cik, accessions):
    data = json.loads(book.read(f"CIK{cik}.json"))["facts"].get("us-gaap", {})
    facts = defaultdict(lambda: defaultdict(set))
    for tag in TAGS:
        for fact in data.get(tag, {}).get("units", {}).get("USD", ()):
            acc = fact["accn"]
            if acc in accessions and fact["end"] == accessions[acc][1]:
                facts[acc][tag].add((fact.get("start"), Fraction(str(fact["val"]))))
    return facts


def unique_period(facts, tags, end, min_days, max_days):
    return {(start, value) for tag in tags for start, value in facts.get(tag, ())
            if start and min_days <= (end - date.fromisoformat(start)).days + 1 <= max_days}


def gross_profit(facts, end, min_days, max_days):
    direct = unique_period(facts, ("GrossProfit",), end, min_days, max_days)
    if direct:
        return next(iter(direct)) if len(direct) == 1 else None
    revenues = unique_period(facts, REVENUE, end, min_days, max_days)
    costs = unique_period(facts, COST, end, min_days, max_days)
    difference = {(s, rev - cost) for s, rev in revenues for c, cost in costs if s == c}
    return next(iter(difference)) if len(difference) == 1 else None


def anchor(filings, cutoff, month_end):
    local_day = cutoff.astimezone(NY).date().isoformat()
    latest = {}
    intraday = []
    for accession, filing in filings.items():
        form, period, filed, accepted = filing
        if period > month_end or accepted > cutoff or filed > local_day:
            continue
        if filed == local_day:
            intraday.append((accession, filing))
            continue
        prior = latest.get(period)
        if prior is not None and prior[1][3] == accepted and prior[0] != accession:
            raise ValueError("Two SEC accessions have the same filing period and acceptance time")
        if prior is None or prior[1][3] < accepted:
            latest[period] = (accession, filing)
    return latest, intraday


def quarter_value(d, latest, facts):
    accession, filing = latest[d.isoformat()]
    form = filing[0].removesuffix("/A")
    values = facts.get(accession, {})
    direct = gross_profit(values, d, 70, 112)
    if direct:
        return direct[0], direct[1], (accession,)
    # Some filings publish fiscal-year-to-date values only. Derive the
    # quarter strictly from two cumulative observations with the same start.
    spans = ((345, 390, 245, 296),) if form == "10-K" else (
        (155, 214, 70, 112), (245, 296, 155, 214)
    )
    comparisons = []
    for min_days, max_days, previous_min, previous_max in spans:
        cumulative = gross_profit(values, d, min_days, max_days)
        if cumulative is None:
            continue
        for period, (previous_acc, previous_filing) in latest.items():
            previous = date.fromisoformat(period)
            if previous_filing[0].removesuffix("/A") != "10-Q" or not 70 <= (d - previous).days <= 112:
                continue
            year_to_date = gross_profit(facts.get(previous_acc, {}), previous, previous_min, previous_max)
            if year_to_date and year_to_date[0] == cumulative[0]:
                comparisons.append(((previous + timedelta(days=1)).isoformat(), cumulative[1] - year_to_date[1],
                                    (accession, previous_acc)))
    return comparisons[0] if len(comparisons) == 1 else None


def corroborate(row, filings, facts, latest, same_day):
    if not row["gp_at_archive"]:
        return "ARCHIVE_NUMERIC_ABSENT", (), None, None, ""
    report_list = [x.split(":") for x in row["gp_report_periods"].split("|") if x]
    annual = len(report_list) == 1 and report_list[0][0] == "ARY"
    quarters = len(report_list) == 4 and all(kind == "ARQ" for kind, _ in report_list)
    if not annual and not quarters:
        return "ARCHIVE_REPORT_BASIS_AMBIGUOUS", (), None, None, ""
    periods = sorted(d for _, d in report_list)
    end = periods[-1]
    if any(f[1] >= end or f[1] in periods for _, f in same_day):
        return "SAME_DAY_DISSEMINATION_UNPROVEN", (), None, None, ""
    if not latest or any(period not in latest for period in periods):
        return "PERIOD_FILING_MISSING_BY_CUTOFF", (), None, None, ""
    issue, accessions, numerator, assets, _ = ratio_for_periods(periods, annual, latest, facts)
    if issue:
        return issue, accessions, numerator, assets, ""
    available_bound = max(filings[a][2] for a in accessions)
    # The archive stores the reduced numerator and denominator of GP/AT, not the USD fields.
    if row["gp_archive_numerator"] == "" or row["gp_archive_assets"] == "":
        return "ARCHIVED_RATIO_COMPONENTS_MISSING", accessions, numerator, assets, available_bound
    source_ratio = Fraction(row["gp_archive_numerator"]) / Fraction(row["gp_archive_assets"])
    if numerator / assets != source_ratio:
        return "SEC_RATIO_DIFFERS_FROM_ARCHIVE", accessions, numerator, assets, available_bound
    if any(f[1] in {filings[a][1] for a in accessions} for _, f in same_day):
        return "SAME_DAY_COMPONENT_AMENDMENT_UNPROVEN", accessions, numerator, assets, available_bound
    tag = "EXACT_SEC_RATIO_WITH_NEWER_PERIOD" if max(latest) > end else "EXACT_SEC_RATIO_LATEST_PERIOD"
    return tag, accessions, numerator, assets, available_bound



def ratio_for_periods(periods, annual, latest, facts):
    end = periods[-1]
    end_acc, end_filing = latest[end]
    end_facts = facts.get(end_acc, {})
    assets = {v for start, v in end_facts.get("Assets", ()) if start is None and v > 0}
    if len(assets) != 1:
        return "SEC_USD_ASSETS_MISSING_OR_CONFLICT", (end_acc,), None, None, ""
    assets = next(iter(assets))
    if annual:
        g = gross_profit(end_facts, date.fromisoformat(end), 345, 390)
        if g is None or end_filing[0].removesuffix("/A") != "10-K":
            return "SEC_ANNUAL_GP_MISSING_OR_CONFLICT", (end_acc,), None, assets, ""
        numerator, accessions = g[1], (end_acc,)
    else:
        sequence = [date.fromisoformat(p) for p in periods]
        q = [quarter_value(d, latest, facts) for d in sequence]
        if any(value is None for value in q):
            return "SEC_QUARTER_GP_MISSING_OR_CONFLICT", tuple(latest[p][0] for p in periods), None, assets, ""
        if any(date.fromisoformat(next_q[0]) != d + timedelta(days=1)
               for d, next_q in zip(sequence[:-1], q[1:], strict=True)):
            return "SEC_FOUR_QUARTERS_NOT_CONTIGUOUS", tuple(latest[p][0] for p in periods), None, assets, ""
        numerator = sum(value for _, value, _ in q)
        accessions = tuple(dict.fromkeys(a for _, _, accs in q for a in accs))
    return "", accessions, numerator, assets, ""


def latest_public_gp(latest, same_day, filings, facts):
    if not latest:
        return "PERIOD_FILING_MISSING_BY_CUTOFF", (), None, None
    ordered = sorted(latest)
    end = ordered[-1]
    annual = latest[end][1][0].removesuffix("/A") == "10-K"
    periods = ordered[-1:] if annual else ordered[-4:]
    if not annual and len(periods) != 4:
        return "FOUR_PERIODS_UNAVAILABLE", (), None, None
    issue, accessions, gross, assets, _ = ratio_for_periods(periods, annual, latest, facts)
    components = {filings[a][1] for a in accessions}
    if any(f[1] >= end or f[1] in components for _, f in same_day):
        return "SAME_DAY_DISSEMINATION_UNPROVEN", (), None, None
    if issue:
        return issue, accessions, gross, assets
    return "PUBLIC_LATEST_RATIO_RECONSTRUCTED", accessions, gross, assets

def panel(names):
    keep = ("month", "month_end", "cutoff_utc", "security_id", "historical_ticker", "momentum",
            "gp_report_periods", "gp_at_archive", "gp_archive_numerator", "gp_archive_assets")
    inputs, checksums = [], {}
    for name in names:
        path = OUT / f"{name}.csv"
        mark = json.loads(path.with_suffix(".json").read_text())
        digest = sha(path)
        if digest != mark["history_csv_sha256"]:
            raise ValueError(f"Invalid panel digest for {name}")
        with path.open(encoding="utf-8-sig", newline="") as stream:
            # Ignore all return and trading fields, including on the previously opened holdout.
            batch = [{k: row[k] for k in keep} for row in csv.DictReader(stream)]
        if len(batch) != mark["rows"] or len(batch) != len({(r["month"], r["security_id"]) for r in batch}):
            raise ValueError(f"Panel key count differs for {name}")
        inputs.extend(batch)
        checksums[name] = digest
    return inputs, checksums


def main():
    from monthly import require_external_output

    targets = (OUT / "财报时点逐股补证.csv", OUT / "财报时点覆盖.json")
    require_external_output(OUT, *targets)
    rows, checksums = panel(("pilot", "holdout"))
    actual = defaultdict(list)
    metadata_path = Path(INPUTS["datasets"]["security_master"])
    with metadata_path.open(newline="") as stream:
        master = {r["security_id"]: r["current_company_cik_candidate"] for r in csv.DictReader(stream)}
    for row in rows:
        actual[master.get(row["security_id"], "")].append(row)
    evidence = []
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as companyfacts:
        for cik, cohort in sorted(actual.items()):
            filings, facts = {}, {}
            if cik.isdigit() and 0 < int(cik) < 10**10:
                cik = cik.zfill(10)
                try:
                    first_year = str(min(int(r["month"][:4]) for r in cohort) - 2)
                    last_year = max(r["month"][:4] for r in cohort)
                    filings = sec_filings(submissions, cik, first_year, last_year)
                    facts = facts_by_filing(companyfacts, cik, filings)
                except KeyError:
                    pass
            for row in cohort:
                decision = datetime.fromisoformat(row["cutoff_utc"])
                latest, same_day = anchor(filings, decision, row["month_end"])
                if row["gp_at_archive"] and not filings:
                    status, accs, gp, assets, filed = "SEC_FILING_OR_CANDIDATE_CIK_UNAVAILABLE", (), None, None, ""
                else:
                    status, accs, gp, assets, filed = corroborate(row, filings, facts, latest, same_day)
                rebuilt, rebuilt_accs, rebuilt_gross, rebuilt_assets = latest_public_gp(latest, same_day, filings, facts)
                source = {k: v for k, v in row.items() if k not in {"gp_archive_numerator", "gp_archive_assets"}}
                recent = max(latest, default="")
                archive_end = max((p.split(":")[1] for p in row["gp_report_periods"].split("|") if p), default="")
                evidence.append({
                    **source, "archive_ratio_numerator": row["gp_archive_numerator"],
                    "archive_ratio_denominator": row["gp_archive_assets"],
                    "metadata_cik_candidate": cik, "evidence_status": status,
                    "latest_sec_report_period": recent, "latest_sec_accession": latest[recent][0] if recent else "",
                    "sec_newer_regular_report_available": bool(row["gp_at_archive"] and archive_end and recent > archive_end),
                    "sec_accessions": "|".join(accs),
                    "sec_acceptance_times": "|".join(filings[a][3].isoformat() for a in accs),
                    "sec_latest_filing_date": filed, "sec_gross_profit_usd": gp, "sec_assets_usd": assets,
                    "sec_rebuild_status": rebuilt, "sec_rebuild_accessions": "|".join(rebuilt_accs),
                    "sec_rebuild_gross_profit_usd": rebuilt_gross, "sec_rebuild_assets_usd": rebuilt_assets,
                    "sec_rebuild_gp_at": str(rebuilt_gross / rebuilt_assets)
                    if rebuilt == "PUBLIC_LATEST_RATIO_RECONSTRUCTED" else "",
                })
    evidence.sort(key=lambda r: (r["month"], r["security_id"]))
    assert len(evidence) == len(rows)
    months = defaultdict(Counter)
    for r in evidence:
        count = months[r["month"]]
        count["roster"] += 1
        count[r["evidence_status"]] += 1
        if r["sec_newer_regular_report_available"]:
            count["newer_regular_reports"] += 1
        if r["evidence_status"] == "EXACT_SEC_RATIO_LATEST_PERIOD" and r["momentum"]:
            count["momentum_and_latest_sec_ratio"] += 1
        if r["evidence_status"].startswith("EXACT_SEC_RATIO_") and r["momentum"]:
            count["momentum_and_any_dated_sec_ratio"] += 1
        if r["sec_rebuild_status"] == "PUBLIC_LATEST_RATIO_RECONSTRUCTED" and r["momentum"]:
            count["momentum_and_reconstructed_latest_sec"] += 1
    cut = {month: c["momentum_and_latest_sec_ratio"] / c["roster"] for month, c in months.items()}
    any_vintage = {month: c["momentum_and_any_dated_sec_ratio"] / c["roster"] for month, c in months.items()}
    rebuilt_cut = {month: c["momentum_and_reconstructed_latest_sec"] / c["roster"] for month, c in months.items()
                   if month.startswith("2025-")}
    summary = {
        "rows": len(evidence), "panel_sha256": checksums,
        "scope": "Declared issuer CIK candidate, US GAAP/USD and accepted accession with filing day strictly before New York decision day. Does not prove historical class-to-issuer mapping or vendor delivery.",
        "sources": {name: sha(RAW / name) for name in ("submissions.zip", "companyfacts.zip")},
        "security_master_sha256": sha(metadata_path),
        "status_counts": dict(Counter(r["evidence_status"] for r in evidence)),
        "rows_with_newer_regular_report": sum(r["sec_newer_regular_report_available"] for r in evidence),
        "holdout_any_vintage_coverage_min_max": [
            min(v for m, v in any_vintage.items() if m.startswith("2025-")),
            max(v for m, v in any_vintage.items() if m.startswith("2025-")),
        ],
        "months": {month: dict(count) for month, count in months.items()},
        "holdout_coverage_min_max": [min(v for m, v in cut.items() if m.startswith("2025-")),
                                    max(v for m, v in cut.items() if m.startswith("2025-"))],
        "holdout_months_at_or_above_80pct": sum(v >= 0.8 for m, v in cut.items() if m.startswith("2025-")),
        "holdout_rebuilt_coverage_min_max": [min(rebuilt_cut.values()), max(rebuilt_cut.values())],
        "holdout_rebuilt_months_at_or_above_80pct": sum(v >= 0.8 for v in rebuilt_cut.values()),
        "sec_rebuild_status_counts": dict(Counter(r["sec_rebuild_status"] for r in evidence)),
    }
    require_external_output(OUT, *targets)
    with TemporaryDirectory(dir=OUT, prefix=".fiscal-clock-") as tmp:
        path = Path(tmp) / targets[0].name
        write_csv(path, evidence)
        summary["evidence_csv_sha256"] = sha(path)
        receipt = Path(tmp) / targets[1].name
        receipt.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT, *targets)
        path.replace(targets[0])
        receipt.replace(targets[1])
    print(json.dumps({k: v for k, v in summary.items() if k not in ("months", "sources")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
