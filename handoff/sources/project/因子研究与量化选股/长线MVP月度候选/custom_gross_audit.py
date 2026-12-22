"""Verify whether exact custom primary-statement labels improve untouched input coverage."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
from fractions import Fraction
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from face_field_audit import COST_LABELS, GROSS_LABELS, REVENUE_LABELS
from fsds_coverage import (
    OUT, POLICY, RAW, RULE_FILE, anchor, load_statements, ratio, read_input,
    require_external_output, sec_filings, sha, write_csv,
)

CUSTOM_LINES = {
    **dict.fromkeys(GROSS_LABELS, "gross"),
    **dict.fromkeys(REVENUE_LABELS, "revenue"),
    **dict.fromkeys(COST_LABELS, "cost"),
}
FIELD_LEADS = {
    "STANDARD_GROSS_PROFIT_OR_COMPONENTS_ON_FACE",
    "CUSTOM_LABEL_MAY_SUPPLY_MISSING_LINE",
}
SEPARATE_DA_COST_TAG = "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization"
PAIRED_COST_LABELS = {
    **dict.fromkeys((
        "cost of services", "direct cost of services", "cost of service revenue", "cost of service revenues",
        "cost of revenue services", "cost of revenues services", "cost of sales from contract services",
        "cost of sales of services", "cost of services excluding depreciation and amortization",
        "cost of sales of services excluding depreciation and amortization",
    ), "services"),
    **dict.fromkeys((
        "cost of sales equipment and other", "cost of goods sold", "cost of goods", "cost of product revenue",
        "cost of product revenues", "cost of revenue product sales", "cost of sales from sales of goods",
        "cost of products sold", "cost of products", "cost of sales of goods", "cost of revenues from sale of products",
        "cost of sales of goods excluding depreciation and amortization",
    ), "goods"),
}


def bound_rows(stem, digest_key):
    panel = OUT / f"{stem[0]}.csv"
    summary = json.loads((OUT / f"{stem[1]}.json").read_text())
    if sha(panel) != summary[digest_key]:
        raise ValueError(f"Evidence digest mismatch: {panel.name}")
    with panel.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    index = {(r["month"], r["security_id"]): r for r in rows}
    if len(index) != len(rows):
        raise ValueError(f"Duplicate keys: {panel.name}")
    return index, summary


def main():
    require_external_output(OUT)
    parser = argparse.ArgumentParser()
    variant = parser.add_mutually_exclusive_group()
    variant.add_argument("--separate-da-cost", action="store_true",
                         help="Isolated candidate evidence for a filing's cost presented separately from D&A")
    variant.add_argument("--paired-cost-lines", action="store_true",
                         help="Isolated candidate evidence using separate services and goods costs")
    args = parser.parse_args()
    distinct_cost = args.separate_da_cost or args.paired_cost_lines
    rows, prior_sha = read_input(2026)
    baseline, baseline_report = bound_rows(
        ("2026原报与SEC申报逐股对照", "2026原报与SEC申报覆盖"), "evidence_sha256"
    )
    face, face_report = bound_rows(
        ("2026未核毛利主表字段逐股定位", "2026未核毛利主表字段覆盖"), "sha256"
    )
    if (baseline_report["prior_feature_sha256"] != prior_sha
            or face_report["baseline_evidence_sha256"] != baseline_report["evidence_sha256"]
            or face_report["frozen_rule_sha256"] != sha(RULE_FILE)):
        raise ValueError("Prior evidence did not use the same input and rule")
    original = {}
    original_receipt = {}
    if distinct_cost:
        name = "2026主表单列折旧成本" if args.paired_cost_lines else "2026自定义主表"
        original, original_receipt = bound_rows((f"{name}逐股补证", f"{name}覆盖"), "evidence_sha256")
        if original_receipt["bound_baseline_sha256"] != baseline_report["evidence_sha256"]:
            raise ValueError("Custom field reproduction binds a different baseline")

    filings_by_cik, wanted = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik in sorted({row["issuer_cik_candidate"] for row in rows}):
            filings = {}
            if cik.isdigit() and int(cik):
                try:
                    filings = sec_filings(book, cik.zfill(10), "2024", "2026")
                except KeyError:
                    pass
            filings_by_cik[cik] = filings
            wanted.update({a: (cik, f[0], f[1]) for a, f in filings.items()})
    paths = sorted((RAW / "fsds").glob("202[4-6]q?.zip"))
    paths = [p for p in paths if p.stem <= "2026q3"]
    statements, digests = load_statements(
        paths, wanted, custom_line_kinds=CUSTOM_LINES,
        extra_cost_tags=(SEPARATE_DA_COST_TAG,) if distinct_cost else (),
        paired_cost_labels=PAIRED_COST_LABELS if args.paired_cost_lines else None,
    )
    months, output = defaultdict(Counter), []
    for row in rows:
        key = row["month"], row["security_id"]
        before = baseline[key]
        filings = filings_by_cik[row["issuer_cik_candidate"]]
        latest, same_day = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
        status, used, value = ratio(latest, same_day, statements, filings)
        official = Fraction(before["official_ratio"]) if before["official_ratio"] else None
        vendor = Fraction(before["archive_ratio_candidate"]) if before["archive_ratio_candidate"] else None
        usable = bool(row["momentum"]) and before["public_sources_conflict"] == "False"
        new_value = usable and official is None and value is not None
        discrepancy = usable and official is not None and value is not None and official != value
        vendor_disagrees = before["disagrees_with_public"] == "True"
        lead = face.get(key, {}).get("filing_section_status") in FIELD_LEADS
        counts = months[row["month"]]
        counts["roster"] += 1
        counts["prior_confirmed"] += usable and official is not None
        counts["new_ratio_candidates"] += new_value
        counts["new_candidates_agree_with_vendor"] += new_value and value == vendor
        counts["new_candidates_conflict_with_vendor"] += new_value and vendor is not None and value != vendor
        counts["expanded_face_conflicts_with_prior"] += discrepancy
        counts["optimistic_vendor_face_union"] += usable and not vendor_disagrees and (
            official is not None or vendor is not None or lead
        )
        evidence = {
            "month": key[0], "security_id": key[1], "ticker": row["ticker"],
            "issuer_cik_candidate": row["issuer_cik_candidate"], "cutoff_utc": row["cutoff_utc"],
            "expanded_face_status": status, "filing_accessions": "|".join(used),
            "expanded_face_ratio_candidate": value, "prior_public_ratio": official,
            "vendor_ratio_candidate": vendor, "new_ratio_candidate": new_value,
            "expanded_face_differs_from_prior": discrepancy,
        }
        if distinct_cost:
            original_row = original[key]
            old = Fraction(original_row["expanded_face_ratio_candidate"]) if original_row["expanded_face_ratio_candidate"] else None
            added = usable and official is None and old is None and value is not None
            changed = usable and old is not None and old != value
            counts["additional_attributed_candidates"] += added
            counts["additional_exact_vendor_matches"] += added and value == vendor
            counts["additional_vendor_conflicts"] += added and vendor is not None and value != vendor
            counts["previous_source_candidates_changed_or_missing"] += changed
            evidence.update({"prior_custom_ratio": old, "additional_attributed_candidate": added,
                             "prior_source_candidate_changed_or_missing": changed})
        if args.paired_cost_lines:
            available_pair = tuple(a for a in used if a in statements and any(
                kind == "paired_goods" and ("paired_services", quarters) in statements[a][2]
                for kind, quarters in statements[a][2]
            ))
            evidence["paired_cost_present_in_bound_filings"] = "|".join(available_pair)
            counts["bound_filing_has_paired_cost"] += usable and bool(available_pair)
        output.append(evidence)
    for counts in months.values():
        gate = math.ceil(POLICY["minimum_scoreable_fraction"] * counts["roster"])
        counts["optimistic_vendor_face_union_gap"] = max(0, gate - counts["optimistic_vendor_face_union"])
    report = {
        "rows": len(output), "outcomes_read": False, "frozen_rule_sha256": sha(RULE_FILE),
        "bound_baseline_sha256": baseline_report["evidence_sha256"], "bound_face_sha256": face_report["sha256"],
        "archives": digests, "months": dict(sorted(months.items())),
        "totals": dict(sum(months.values(), Counter())),
        "months_meeting_gate_in_union_scenario": sum(c["optimistic_vendor_face_union_gap"] == 0 for c in months.values()),
        "scope": "Candidates require issuer, original filing, continuous periods and exact accounting semantics review. "
                 "The scenario credits every prior vendor or latest face lead once, excluding known baseline conflicts. "
                 "It does not cover new sources or assume either route provides verified values.",
    }
    output_name = "2026自定义主表"
    if distinct_cost:
        output_name = "2026主表单列折旧成本"
        report["previous_custom_sha256"] = original_receipt["evidence_sha256"]
        report["separate_depreciation_tag"] = SEPARATE_DA_COST_TAG
        report["scope"] += " Separate-D&A costs are diagnostic. Use only where the filed presentation " \
                           "and accounting treatment establish that the subtotal matches the frozen metric."
    if args.paired_cost_lines:
        output_name = "2026主表商品与服务成本"
        report["paired_cost_labels"] = PAIRED_COST_LABELS
        report["scope"] += " Goods and services must be present in one primary income statement with distinct " \
                           "XBRL tags, one consolidated amount each and no conflicting cost subtotal."
    with TemporaryDirectory(prefix=".custom-gross-", dir=OUT) as d:
        panel = OUT / f"{output_name}逐股补证.csv"
        receipt = OUT / f"{output_name}覆盖.json"
        staged_panel, staged_receipt = Path(d) / panel.name, Path(d) / receipt.name
        write_csv(staged_panel, sorted(output, key=lambda r: (r["month"], r["security_id"])))
        report["evidence_sha256"] = sha(staged_panel)
        staged_receipt.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        staged_panel.replace(panel)
        staged_receipt.replace(receipt)
    print(json.dumps({k: report[k] for k in ("rows", "totals", "months_meeting_gate_in_union_scenario")}))


if __name__ == "__main__":
    main()
