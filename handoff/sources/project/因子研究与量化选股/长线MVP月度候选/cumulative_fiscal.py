"""Check four-quarter GP via prior year + paired current/comparative YTD."""

from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta
from fractions import Fraction
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import TAGS, anchor, gross_profit
from fsds_coverage import coverage_bounds, read_input
from history import PROJECT, sha, write_csv
from pilot_checks import OUT, RAW, sec_filings
from research import RULE_FILE
from vendor_filing_bridge import number

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import require_external_output

YTD_LENGTHS = ((70, 112), (155, 214), (245, 296))


def all_period_facts(book, cik, filings):
    root = json.loads(book.read(f"CIK{cik}.json"))["facts"].get("us-gaap", {})
    facts = defaultdict(lambda: defaultdict(lambda: defaultdict(set)))
    for tag in TAGS:
        for fact in root.get(tag, {}).get("units", {}).get("USD", ()):
            accession = fact["accn"]
            if accession not in filings or fact["end"] > filings[accession][1]:
                continue
            facts[accession][fact["end"]][tag].add((fact.get("start"), Fraction(str(fact["val"]))))
    return facts


def reconstruct(latest, same_day, facts):
    if not latest:
        return "NO_TIMELY_FILING", None, ()
    period = max(latest)
    access, record = latest[period]
    if record[0] != "10-Q":
        return "NO_TIMELY_ORIGINAL_QUARTERLY_FILING", None, ()
    end = date.fromisoformat(period)
    terminal = facts.get(access, {})
    values = terminal.get(period, {})
    assets = {n for begin, n in values.get("Assets", ()) if begin is None and n > 0}
    if len(assets) != 1:
        return "NO_UNIQUE_QUARTER_END_ASSETS", None, (access,)
    current_gross = [g for lo, hi in YTD_LENGTHS if (g := gross_profit(values, end, lo, hi)) is not None]
    if not current_gross:
        return "NO_CURRENT_YTD_GROSS_PROFIT", None, (access,)

    results = []
    for start, present in current_gross:
        annual_end = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
        if annual_end not in latest:
            continue
        annual_acc, annual_filing = latest[annual_end]
        if annual_filing[0] != "10-K":
            continue
        annual_values = facts.get(annual_acc, {}).get(annual_end, {})
        annual = gross_profit(annual_values, date.fromisoformat(annual_end), 345, 390)
        if annual is None:
            continue
        span = (end - date.fromisoformat(start)).days + 1
        for prior_end, prior_facts in terminal.items():
            if prior_end >= annual_end:
                continue
            prior_date = date.fromisoformat(prior_end)
            if not 357 <= (end - prior_date).days <= 373:
                continue
            g = gross_profit(prior_facts, prior_date, span - 7, span + 7)
            if g is None or g[0] != annual[0]:
                continue
            affected = {period, annual_end, prior_end}
            if any(f[1] >= period or f[1] in affected for _, f in same_day):
                return "SAME_DAY_REPORT_OR_REVISION_UNRESOLVED", None, (access, annual_acc)
            results.append(((annual[1] + present - g[1]) / next(iter(assets)),
                            (access, annual_acc, annual_end, prior_end, start, annual[0])))
    if len(results) != 1:
        return ("NO_ALIGNED_ANNUAL_AND_COMPARATIVE_YTD" if not results else
                "MULTIPLE_ALIGNED_YTD_CALCULATIONS"), None, (access,)
    return "RECONSTRUCTED_PAIRED_YTD", *results[0]



def check_prior_vintage(ytd, use, latest, facts):
    if ytd is None:
        return "NOT_APPLICABLE", None
    quarter_acc, _, _, prior_end, _, prior_start = use
    if prior_end not in latest or latest[prior_end][1][0] != "10-Q":
        return "PRIOR_QUARTER_STATEMENT_UNAVAILABLE", None
    prior_acc, _ = latest[prior_end]
    span = (date.fromisoformat(prior_end) - date.fromisoformat(prior_start)).days + 1
    original = gross_profit(facts.get(prior_acc, {}).get(prior_end, {}), date.fromisoformat(prior_end), span, span)
    comparative = gross_profit(facts.get(quarter_acc, {}).get(prior_end, {}), date.fromisoformat(prior_end), span, span)
    if original is None or comparative is None or original[0] != prior_start or comparative[0] != prior_start:
        return "PRIOR_QUARTER_NUMERIC_UNAVAILABLE", None
    if original[1] == comparative[1]:
        return "COMPARATIVE_AGREES_WITH_PRIOR_QUARTER", ytd
    quarter_end = max(latest)
    assets = {n for begin, n in facts[quarter_acc][quarter_end].get("Assets", ()) if begin is None and n > 0}
    if len(assets) != 1:
        raise ValueError("Coverage changed between cumulative result and control")
    return "COMPARATIVE_DIFFERS_FROM_PRIOR_QUARTER", ytd + (comparative[1] - original[1]) / next(iter(assets))

def main():
    require_external_output(OUT)
    rows, prior_sha = read_input(2026)
    base_file = OUT / "2026独立期-SEC主表补证.csv"
    base_receipt = json.loads((OUT / "2026独立期-SEC主表覆盖.json").read_text())
    if sha(base_file) != base_receipt["evidence_sha256"] or base_receipt["prior_input_sha256"] != prior_sha:
        raise ValueError("Baseline evidence differs")
    with base_file.open(encoding="utf-8-sig", newline="") as stream:
        baseline = {(r["month"], r["security_id"]): r for r in csv.DictReader(stream)}
    cohort = defaultdict(list)
    for row in rows:
        cohort[row["issuer_cik_candidate"]].append(row)
    result, months, statuses = [], defaultdict(Counter), Counter()
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as book:
        for cik, group in sorted(cohort.items()):
            filings, facts = {}, {}
            if cik.isdigit() and int(cik):
                try:
                    filings = sec_filings(submissions, cik.zfill(10), "2024", "2026")
                    facts = all_period_facts(book, cik.zfill(10), filings)
                except KeyError:
                    pass
            for row in group:
                key = row["month"], row["security_id"]
                previous = baseline[key]
                source_conflict = previous["cross_source_conflict"] == "True"
                public = None if source_conflict else number(previous["companyfacts_ratio"] or previous["fsds_ratio"])
                latest, same = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
                status, ytd, use = reconstruct(latest, same, facts)
                eligible = bool(row["momentum"])
                prior_status, alternate = check_prior_vintage(ytd, use, latest, facts)
                conflict = public is not None and ytd is not None and public != ytd
                explained = conflict and alternate == public and prior_status == "COMPARATIVE_DIFFERS_FROM_PRIOR_QUARTER"
                extra = eligible and public is None and not source_conflict and ytd is not None
                m = months[row["month"]]
                m["roster"] += 1
                m["baseline_with_momentum"] += eligible and public is not None
                m["paired_ytd_additional"] += extra
                m["paired_ytd_public_conflict"] += eligible and conflict
                m["conflicts_explained_by_comparative_change"] += eligible and explained
                m["paired_ytd_additional_with_prior_crosscheck"] += extra and prior_status == "COMPARATIVE_AGREES_WITH_PRIOR_QUARTER"
                m["paired_ytd_exact_controls"] += eligible and (public is not None and public == ytd)
                m["combined_without_conflicts"] += eligible and not source_conflict and (
                    public is not None or ytd is not None) and not conflict
                statuses[status] += 1
                result.append({
                    "month": key[0], "security_id": key[1], "ticker": row["ticker"], "candidate_cik": cik,
                    "cutoff_utc": row["cutoff_utc"], "momentum_present": eligible, "public_gate_baseline_ratio": public,
                    "baseline_public_conflict": source_conflict, "paired_ytd_status": status,
                    "paired_ytd_ratio": ytd, "agrees_with_public": public is not None and public == ytd,
                    "conflicts_with_public": conflict, "candidate_additional_observation": extra,
                    "prior_quarter_check_status": prior_status,
                    "ratio_if_prior_quarter_used": alternate, "conflict_explained_by_comparative_change": explained,
                    "quarter_accession": use[0] if use else None, "annual_accession": use[1] if len(use) > 1 else None,
                    "prior_year_end": use[2] if len(use) > 2 else None,
                    "prior_year_ytd_end": use[3] if len(use) > 3 else None,
                    "current_year_start": use[4] if len(use) > 4 else None,
                    "prior_year_start": use[5] if len(use) > 5 else None,
                })
    result.sort(key=lambda r: (r["month"], r["security_id"]))
    if len(result) != len(baseline) or len(result) != len({(r["month"], r["security_id"]) for r in result}):
        raise ValueError("Duplicate or incomplete candidate observations")
    receipt = {
        "rows": len(result), "frozen_rule_sha256": sha(RULE_FILE), "outcomes_opened": False,
        "baseline_both": coverage_bounds(months, "baseline_with_momentum"),
        "combined_without_conflicts": coverage_bounds(months, "combined_without_conflicts"),
        "months": {k: dict(v) for k, v in sorted(months.items())},
        "totals": dict(sum(months.values(), Counter())), "statuses": dict(statuses),
        "baseline_evidence_sha256": base_receipt["evidence_sha256"],
        "scope": "Original filings exclusively, and same original report supplies both comparable fiscal YTD terms. Exact control disagreements retain the baseline as evidence and prevent automatic adoption.",
    }
    with TemporaryDirectory(prefix=".paired-ytd-", dir=OUT) as temp:
        panel = Path(temp) / "2026累计数毛利对照.csv"
        report = Path(temp) / "2026累计数毛利覆盖.json"
        write_csv(panel, result)
        receipt["evidence_sha256"] = sha(panel)
        report.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        report.replace(OUT / report.name)
    print(json.dumps({k: v for k, v in receipt.items() if k not in {"months", "scope"}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
