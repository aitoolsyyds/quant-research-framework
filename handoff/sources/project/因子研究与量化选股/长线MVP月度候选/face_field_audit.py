"""Locate missing GP/AT inputs on the latest timely filing's primary statements."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import COST, REVENUE, anchor
from fsds_coverage import month_end, read_input, records
from history import PROJECT, sha, write_csv
from pilot_checks import OUT, RAW, sec_filings
from research import RULE_FILE

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import require_external_output

GROSS_LABELS = {"gross profit", "gross profit loss", "gross loss"}
REVENUE_LABELS = {"revenue", "revenues", "total revenue", "total revenues", "net sales", "total net sales"}
COST_LABELS = {"cost of revenue", "cost of revenues", "cost of sales", "cost of goods sold",
               "cost of goods and services sold"}


def normal(s):
    return " ".join(re.findall(r"[a-z0-9]+", s.casefold()))


def income_lines(paths, wanted):
    found = {}
    for path in paths:
        with ZipFile(path) as archive:
            matches = {}
            for row in records(archive, "sub.txt"):
                acc = row["adsh"]
                if acc not in wanted:
                    continue
                cik, form, period = wanted[acc]
                if int(cik) == int(row["cik"]) and form == row["form"] and month_end(period) == row["period"]:
                    matches[acc] = {"sic": row["sic"], "instance": row["instance"], "zip": path.name,
                                    "standard": set(), "custom": set(), "income_lines": set()}
            if matches:
                for row in records(archive, "pre.txt"):
                    if row["adsh"] not in matches or row["stmt"] != "IS" or row["inpth"] != "0":
                        continue
                    item = matches[row["adsh"]]
                    tag, label = row["tag"], normal(row["plabel"])
                    item["income_lines"].add(tag)
                    if tag == "GrossProfit" or tag in REVENUE or tag in COST:
                        item["standard"].add(tag)
                    elif row["version"] == row["adsh"] and label in GROSS_LABELS | REVENUE_LABELS | COST_LABELS:
                        item["custom"].add((tag, label))
            for acc, item in matches.items():
                if acc in found and found[acc] != item:
                    raise ValueError("Conflicting primary statement metadata for same accession")
                found[acc] = item
    return found


def classify(item):
    if item is None:
        return "NO_FACE_SET_FOR_LATEST_FILING"
    if not item["income_lines"]:
        return "NO_PRIMARY_INCOME_LINE_IN_SET"
    standard, custom = item["standard"], {label for _, label in item["custom"]}
    if "GrossProfit" in standard or set(REVENUE) & standard and set(COST) & standard:
        return "STANDARD_GROSS_PROFIT_OR_COMPONENTS_ON_FACE"
    if (GROSS_LABELS & custom or (REVENUE_LABELS & custom or set(REVENUE) & standard)
            and (COST_LABELS & custom or set(COST) & standard)):
        return "CUSTOM_LABEL_MAY_SUPPLY_MISSING_LINE"
    if item["sic"].isdigit() and 6000 <= int(item["sic"]) < 6800:
        return "FINANCIAL_SIC_AND_NO_DEDICATED_COST_LINE"
    return "NO_COMPLETE_GROSS_PROFIT_COMPONENTS_ON_FACE"


def main():
    require_external_output(OUT)
    inputs, input_hash = read_input(2026)
    base_file = OUT / "2026原报与SEC申报逐股对照.csv"
    receipt = json.loads((OUT / "2026原报与SEC申报覆盖.json").read_text())
    if sha(base_file) != receipt["evidence_sha256"] or receipt["prior_feature_sha256"] != input_hash:
        raise ValueError("Unbound audited ratios")
    with base_file.open(encoding="utf-8-sig", newline="") as stream:
        base = {(row["month"], row["security_id"]): row for row in csv.DictReader(stream)}
    selected, groups = [], defaultdict(list)
    for r in inputs:
        known = base[(r["month"], r["security_id"])]
        if r["momentum"] and not known["official_ratio"] and known["public_sources_conflict"] != "True":
            groups[r["issuer_cik_candidate"]].append((r, known))
    wanted = {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik, group in sorted(groups.items()):
            filings = {}
            if cik.isdigit() and int(cik):
                try:
                    filings = sec_filings(book, cik.zfill(10), "2024", "2026")
                except KeyError:
                    pass
            for row, bound in group:
                latest, same_day = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
                current = max(latest, default="")
                accession, filing = latest.get(current, ("", None))
                unresolved = bool(filing and any(f[1] >= current for _, f in same_day))
                if filing:
                    wanted[accession] = (cik, filing[0], filing[1])
                selected.append((row, bound["archive_ratio_candidate"], accession, filing, unresolved))
    source_paths = sorted((RAW / "fsds").glob("202[4-6]q?.zip"))
    found = income_lines(source_paths, wanted)
    outputs = []
    for row, vendor, accession, filing, unresolved in selected:
        item = found.get(accession)
        category = ("SAME_DAY_FILING_UNRESOLVED" if unresolved else
                    "NO_TIMELY_FILING" if not accession else classify(item))
        cik = row["issuer_cik_candidate"]
        link = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/{accession}-index.htm" if accession else ""
        outputs.append({
            "month": row["month"], "security_id": row["security_id"], "ticker": row["ticker"],
            "candidate_cik": cik, "cutoff_utc": row["cutoff_utc"], "latest_accession": accession,
            "latest_public_reporting_period": filing[1] if filing else "", "issuer_sic_at_filing": item["sic"] if item else "",
            "primary_standard_tags": "|".join(sorted(item["standard"])) if item else "",
            "primary_custom_labels": "|".join(sorted(label for _, label in item["custom"])) if item else "",
            "filing_section_status": category, "as_reported_candidate_present": bool(vendor),
            "primary_filing_index": link, "source_archive": item["zip"] if item else "",
        })
    outputs.sort(key=lambda r: (r["month"], r["security_id"]))
    reasons = defaultdict(Counter)
    representatives = {}
    for row in outputs:
        category = row["filing_section_status"]
        reasons[row["month"]][category] += 1
        if row["primary_filing_index"] and category not in representatives:
            representatives[category] = {k: row[k] for k in ("ticker", "latest_accession", "primary_filing_index")}
    face_route = {}
    for month, baseline in receipt["months"].items():
        categories = reasons[month]
        possible = categories["STANDARD_GROSS_PROFIT_OR_COMPONENTS_ON_FACE"] + categories[
            "CUSTOM_LABEL_MAY_SUPPLY_MISSING_LINE"
        ]
        face_route[month] = {
            "confirmed_public_both": baseline["confirmed_public_both"],
            "additional_rows_with_face_leads": possible,
            "remaining_gap_even_if_all_face_leads_pass": max(0, baseline["missing_to_public_gate"] - possible),
        }
    evidence = {"rows": len(outputs), "has_opened_outcomes": False, "frozen_rule_sha256": sha(RULE_FILE),
                "matched_distinct_filings": len(found), "counts": dict(Counter(r["filing_section_status"] for r in outputs)),
                "months": {m: dict(c) for m, c in reasons.items()}, "representatives": representatives,
                "face_route_scenario": face_route, "baseline_evidence_sha256": sha(base_file),
                "scope": "SEC face-list tag and label coverage for one latest timely filing. Does not prove complete quarter amounts, the availability of separate secondary facts or the reason for every metric gap."}
    with TemporaryDirectory(prefix=".face-field-audit-", dir=OUT) as temp:
        panel = Path(temp) / "2026未核毛利主表字段逐股定位.csv"
        report = Path(temp) / "2026未核毛利主表字段覆盖.json"
        write_csv(panel, outputs)
        evidence["sha256"] = sha(panel)
        report.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel.replace(OUT / panel.name)
        report.replace(OUT / report.name)
    print(json.dumps({k: v for k, v in evidence.items() if k not in ("months", "scope")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
