"""Trace remaining discrepancies to published quarterly amounts and cumulative filings."""

from collections import defaultdict, Counter
from datetime import date, datetime, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import COST, REVENUE, facts_by_filing, unique_period
from history import sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings
from pilot_filing_date_gaps import read_csv
from pilot_remaining_quarter_differences import checked_files, identity
from vendor_filing_bridge import require_external_output

TARGETS = {"ABMD", "ADP", "GNTX", "GRMN", "PODD", "VUZI", "AZTA", "FRPT", "SONO", "WIRE"}
FINAL_CASES = {"APPN", "CRON", "PLUG"}
# Precision in the contemporary quarterly disclosure, with the official filing as evidence.
PUBLISHED_PRECISION = {
    "GNTX": (1000, "https://www.sec.gov/Archives/edgar/data/355811/000035581120000007/gntx12312019-10k.htm"),
    "PODD": (100000, "https://www.sec.gov/Archives/edgar/data/1145197/000115752320000262/a52178776ex99_1.htm"),
    "VUZI": (1000, "https://www.sec.gov/Archives/edgar/data/1463972/000110465920033613/tm205290-1_10k.htm"),
}
# Same-period consolidated lines that are absent from harmonized Company Facts or use distinct tags.
SUPPLEMENTAL = {
    "GNTX": ("revenue", 443835638, "Issuer's original quarterly earnings release, exact-dollar net sales.",
             ("https://www.sec.gov/Archives/edgar/data/355811/000035581120000003/exhibit99112312019.htm",)),
    "GRMN": ("revenue", 3757505000 - 2655273000, "Fiscal-year net sales less nine-month net sales; "
             "the original statements use the same caption with different XBRL revenue tags.",
             ("https://www.sec.gov/Archives/edgar/data/1121788/000156459020005133/grmn-10k_20191228.htm",
              "https://www.sec.gov/Archives/edgar/data/1121788/000121390019021444/R4.htm")),
    "AZTA": ("cost", 70797000, "Issuer's original quarterly earnings release, continuing operations total cost of revenue.",
             ("https://www.sec.gov/Archives/edgar/data/933974/000155837021015521/brks-20211110xex99d1.htm",)),
}


def exact_candidates(end, filing, filing_facts, tags, previous):
    period = date.fromisoformat(end)
    direct = unique_period(filing_facts, tags, period, 70, 112)
    output = {"direct_quarter": sorted({value for _, value in direct})}
    if filing[0].removesuffix("/A") == "10-K" and previous:
        previous_end, previous_facts = previous
        annual = unique_period(filing_facts, tags, period, 345, 390)
        nine_months = unique_period(previous_facts, tags, date.fromisoformat(previous_end), 245, 296)
        output["fiscal_year_less_nine_months"] = sorted({year - ytd for s, year in annual for p, ytd in nine_months if s == p})
    return output


def confirmed_annual_bridge(row, filing, facts, prior, previous, previous_facts):
    if row["ticker"] not in {"APPN", "PLUG"}:
        return {}
    result = {}
    for label, tags in (("revenue", REVENUE), ("cost", COST)):
        (start, annual), = unique_period(facts, tags, date.fromisoformat(filing[1]), 345, 390)
        (previous_start, nine), = unique_period(previous_facts, tags, date.fromisoformat(previous), 245, 296)
        if start != previous_start or annual - nine != Fraction(row[f"vendor_{label}_usd"]):
            raise ValueError(f"Filed annual bridge for {row['ticker']} is inconsistent")
        result[label] = {"annual_usd": str(annual), "first_nine_months_usd": str(nine), "preceding_quarter_accession": prior}
    return result


def rounded(value, unit):
    positive = abs(value) / unit
    rounded_units = (positive + Fraction(1, 2)) // 1
    return rounded_units * unit if value >= 0 else -rounded_units * unit


def inspect(row, cik, sec_zip, facts_zip):
    year = int(row["month"][:4])
    filings = sec_filings(sec_zip, cik, str(year - 2), str(year))
    a = row["filing_accession"]
    filing = filings[a]
    end = row["quarter_end"]
    decision = datetime.fromisoformat(row["cutoff_utc"])
    day = decision.astimezone(NY).date().isoformat()
    if filing[1] != end or filing[2] >= day or filing[3] >= decision:
        raise ValueError(f"Late or mismatched original filing for {identity(row)}")
    previous_end = (date.fromisoformat(row["quarter_start"]) - timedelta(days=1)).isoformat()
    priors = [a for a, f in filings.items()
              if f[0].removesuffix("/A") == "10-Q" and f[1] == previous_end and f[3] < filing[3]]
    prior = max(priors, key=lambda x: filings[x][3], default="")
    chosen = {x: filings[x] for x in (a, prior) if x}
    facts = facts_by_filing(facts_zip, cik, chosen)
    earlier = (previous_end, facts.get(prior, {})) if prior else None
    revenue = exact_candidates(end, filing, facts.get(a, {}), REVENUE, earlier)
    cost = exact_candidates(end, filing, facts.get(a, {}), COST, earlier)
    ticker = row["ticker"]
    supplemental_note, supplemental_sources = "", ()
    if ticker in SUPPLEMENTAL:
        field, value, supplemental_note, supplemental_sources = SUPPLEMENTAL[ticker]
        amounts = revenue if field == "revenue" else cost
        amounts["additional_original_statement_path"] = [Fraction(value)]
    elif ticker == "CRON":
        supplemental_note = ("The pre-year-end company disclosure states that the first three quarters were previously "
                             "reported in C$ under IFRS and would be re-presented in USD under US GAAP. "
                             "The exact archived fourth-quarter revenue and cost remain unverified.")
        supplemental_sources = (
            "https://www.sec.gov/Archives/edgar/data/1656472/000156459019042521/cron-ex991_7.htm",
            "https://www.sec.gov/Archives/edgar/data/1656472/000165647220000033/cronosdraftfy2019fsdocvers.htm",
        )
    bridge = confirmed_annual_bridge(row, filing, facts.get(a, {}), prior, previous_end, facts.get(prior, {}))
    native_revenue = Fraction(row["vendor_revenue_usd"])
    native_cost = Fraction(row["vendor_cost_usd"])
    sec_gross = Fraction(row["sec_gross_usd"])
    vendor_gross = Fraction(row["vendor_gross_usd"])
    revenue_routes = sorted(k for k, v in revenue.items() if v == [native_revenue])
    cost_routes = sorted(k for k, v in cost.items() if v == [native_cost])
    unit, disclosure = PUBLISHED_PRECISION.get(ticker, (None, ""))
    same_unit = unit is not None and rounded(vendor_gross, unit) == sec_gross
    status = ("BOTH_VENDOR_AMOUNT_PATHS_REPRODUCED" if revenue_routes and cost_routes else
              "MATCHES_PUBLISHED_PRECISION_ONLY" if same_unit else
              "ONE_VENDOR_FIELD_REPRODUCED" if revenue_routes or cost_routes else "ORIGINAL_AMOUNT_PATH_UNVERIFIED")
    return {
        "month": row["month"], "ticker": ticker, "quarter_end": end, "filing_accession": a,
        "preceding_quarter_accession": prior, "status": status,
        "vendor_revenue_usd": str(native_revenue), "vendor_cost_usd": str(native_cost),
        "vendor_gross_usd": str(vendor_gross), "sec_gross_usd": str(sec_gross),
        "sec_minus_vendor_gross_usd": row["sec_minus_vendor_gross_usd"],
        "vendor_revenue_achieved_by": "|".join(revenue_routes), "vendor_cost_achieved_by": "|".join(cost_routes),
        "candidate_revenue_usd": json.dumps({k: [str(v) for v in values] for k, values in revenue.items()}),
        "candidate_cost_usd": json.dumps({k: [str(v) for v in values] for k, values in cost.items()}),
        "published_precision_usd": unit, "matches_published_precision": same_unit, "precision_source": disclosure,
        "supplemental_reconstruction": supplemental_note, "supplemental_original_sources": "|".join(supplemental_sources),
        "annual_bridge_inputs_usd": json.dumps(bridge, sort_keys=True),
    }


def main():
    source = OUT / "试点月剩余差异定位到单季"
    baseline = OUT / "试点月SEC与归档金额差异"
    destination = OUT / "试点月小额差异原报精度"
    require_external_output(destination)
    _, source_digests = checked_files(source)
    _, baseline_digests = checked_files(baseline)
    meta = {identity(r): r for r in read_csv(baseline / "逐股差异分解.csv")}
    names = TARGETS | FINAL_CASES
    quarters = [r for r in read_csv(source / "逐季度毛利差异.csv")
                if r["ticker"] in names and Fraction(r["sec_minus_vendor_gross_usd"]) != 0]
    if len(quarters) != len(names) or {r["ticker"] for r in quarters} != names:
        raise ValueError("The expected nonzero quarterly population differs")
    submissions, companyfacts = RAW / "submissions.zip", RAW / "companyfacts.zip"
    results = []
    with ZipFile(submissions) as sec_zip, ZipFile(companyfacts) as facts_zip:
        for row in quarters:
            known = meta[identity(row)]
            row["cutoff_utc"] = known["cutoff_utc"]
            results.append(inspect(row, known["cik_candidate"], sec_zip, facts_zip))
    report = {
        "security_months": len(results), "status_counts": Counter(r["status"] for r in results),
        "input_sha256": {"quarterly": source_digests, "baseline": baseline_digests,
                         "submissions": sha(submissions), "companyfacts": sha(companyfacts)},
        "interpretation": "Exact paths require matching USD reported values without choosing among conflicting amounts. "
                          "Matching published precision alone does not establish the vendor transformation.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".small-conflicts-", dir=destination) as temp:
        stage = Path(temp)
        table = stage / "小额差异原报核对.csv"
        write_csv(table, results)
        report["detail_sha256"] = sha(table)
        (stage / "验收.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        table.replace(destination / table.name)
        (stage / "验收.json").replace(destination / "验收.json")
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
