"""Rebuild historical GP/AT from the original, date-matched SEC accessions."""

from collections import Counter, defaultdict
from datetime import datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import facts_by_filing, ratio_for_periods
from history import sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings
from pilot_filing_date_gaps import EXACT_MATCH, read_csv
from vendor_filing_bridge import require_external_output


def key(row):
    return row["month"], row["security_id"]


def rebuild(row, fields, filings, facts):
    bound = defaultdict(set)
    cutoff = datetime.fromisoformat(row["cutoff_utc"])
    decision_day = cutoff.astimezone(NY).date().isoformat()
    for field in fields:
        accession = field["sec_accessions"]
        period = field["report_period"]
        filing = filings.get(accession)
        if not filing or field["status"] != EXACT_MATCH:
            raise ValueError(f"Prior filing evidence absent for {key(row)}")
        _, sec_period, filed, accepted = filing
        if (sec_period != period or filed != field["vendor_selected_filing_day"]
                or accepted.isoformat() != field["candidate_acceptance_utc"]
                or accepted >= cutoff or max(filed, accepted.astimezone(NY).date().isoformat()) >= decision_day):
            raise ValueError(f"SEC filing binding or deadline changed for {key(row)}")
        bound[period].add(accession)

    if any(len(accessions) != 1 for accessions in bound.values()):
        return "PERIOD_COMPONENTS_BIND_TO_DIFFERENT_ACCESSIONS", (), None, None
    periods = sorted(bound)
    dimensions = {field["report_dimension"] for field in fields}
    reported_periods = {tuple(pair.split(":")) for pair in row["gp_report_periods"].split("|")}
    if reported_periods != {(field["report_dimension"], field["report_period"]) for field in fields}:
        raise ValueError(f"Bound periods differ from archive for {key(row)}")
    annual = dimensions == {"ARY"} and len(periods) == 1
    quarters = dimensions == {"ARQ"} and len(periods) == 4
    if not annual and not quarters:
        return "ARCHIVE_REPORT_BASIS_AMBIGUOUS", (), None, None
    selected = {period: next(iter(bound[period])) for period in periods}
    evidence = {period: (acc, filings[acc]) for period, acc in selected.items()}
    issue, accessions, gross, assets, _ = ratio_for_periods(periods, annual, evidence, facts)
    if issue:
        return issue, accessions, gross, assets
    archived = Fraction(row["gp_archive_numerator"]) / Fraction(row["gp_archive_assets"])
    status = "BOUND_SEC_RATIO_EXACT" if gross / assets == archived else "BOUND_SEC_RATIO_DIFFERS"
    return status, accessions, gross, assets


def main():
    base = OUT / "试点月SEC申报时点与财报版本匹配"
    destination = OUT / "试点月SEC归档版本公开比率复算"
    require_external_output(destination)
    receipt = json.loads((base / "验收.json").read_text())
    paths = {
        "fields": base / "逐字段申报匹配.csv", "securities": base / "逐股日期覆盖.csv",
        "pilot": OUT / "pilot.csv", "submissions": RAW / "submissions.zip", "companyfacts": RAW / "companyfacts.zip",
    }
    digests = {name: sha(path) for name, path in paths.items()}
    expected = {"fields": receipt["versions_sha256"], "securities": receipt["detail_sha256"],
                "pilot": receipt["source_digests"]["pilot"], "submissions": receipt["source_digests"]["submissions_zip"]}
    if any(digests[name] != digest for name, digest in expected.items()):
        raise ValueError("Original input digests differ")
    cohort = {key(row) for row in read_csv(paths["securities"])
              if row["status"] == "ALL_COMPONENT_DATES_MATCH_BEFORE_DECISION_DAY"
              and not row["sec_ratio_corroboration"].startswith("EXACT_SEC_RATIO_")}
    if len(cohort) != 502:
        raise ValueError("The exact-date cohort differs from the prior receipt")
    pilot = {key(row): row for row in read_csv(paths["pilot"]) if key(row) in cohort}
    fields = defaultdict(list)
    for row in read_csv(paths["fields"]):
        if key(row) in cohort:
            fields[key(row)].append(row)
    if cohort != fields.keys() or cohort != pilot.keys():
        raise ValueError("Input cohorts do not agree")
    by_issuer = defaultdict(list)
    for identity, components in fields.items():
        cik, = {field["sec_cik_candidate"] for field in components}
        by_issuer[cik].append(identity)
    detail = []
    with ZipFile(paths["submissions"]) as sec_zip, ZipFile(paths["companyfacts"]) as facts_zip:
        fact_members = set(facts_zip.namelist())
        for cik, keys in sorted(by_issuer.items()):
            first_year = min(field["vendor_selected_filing_day"][:4] for k in keys for field in fields[k])
            last_year = max(field["vendor_selected_filing_day"][:4] for k in keys for field in fields[k])
            filings = sec_filings(sec_zip, cik, first_year, last_year)
            selected = {r["sec_accessions"] for k in keys for r in fields[k]}
            bound_filings = {a: filings[a] for a in selected}
            facts = (facts_by_filing(facts_zip, cik, bound_filings)
                     if f"CIK{cik}.json" in fact_members else {})
            for identity in sorted(keys):
                row = pilot[identity]
                status, used, gross, assets = rebuild(row, fields[identity], filings, facts)
                detail.append({
                    "month": identity[0], "security_id": identity[1], "ticker": row["historical_ticker"],
                    "cik_candidate": cik, "cutoff_utc": row["cutoff_utc"], "status": status,
                    "archived_periods": row["gp_report_periods"],
                    "archive_gp_at": str(Fraction(row["gp_archive_numerator"]) / Fraction(row["gp_archive_assets"])),
                    "sec_gross_profit_usd": gross, "sec_assets_usd": assets,
                    "sec_gp_at": str(gross / assets) if gross is not None and assets else "",
                    "archive_bound_accessions": "|".join(sorted({r["sec_accessions"] for r in fields[identity]})),
                    "used_accessions": "|".join(used),
                    "max_bound_acceptance_utc": max(filings[r["sec_accessions"]][3] for r in fields[identity]).isoformat(),
                })
    detail.sort(key=key)
    months = defaultdict(Counter)
    for row in detail:
        months[row["month"]][row["status"]] += 1
    result = {
        "input_sha256": digests, "reevaluated_ratios": len(detail),
        "by_month": months, "totals": Counter(row["status"] for row in detail),
        "method": "Rebuild only from the exact period and prior-day SEC accession bound to each archive field. "
                  "Cumulative subtraction uses already bound adjoining periods. No later filings are substituted.",
        "limitations": "An exact ratio independently corroborates arithmetic and prior public availability. "
                       "It does not establish the vendor delivery clock or historical security-to-CIK identity.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".exact-sec-", dir=destination) as temporary:
        stage = Path(temporary)
        evidence = stage / "逐股公开比率复算.csv"
        report = stage / "验收.json"
        write_csv(evidence, detail)
        result["detail_sha256"] = sha(evidence)
        report.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        evidence.replace(destination / evidence.name)
        report.replace(destination / report.name)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
