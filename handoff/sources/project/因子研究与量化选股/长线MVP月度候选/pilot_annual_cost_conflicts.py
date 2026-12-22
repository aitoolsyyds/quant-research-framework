"""Test face-statement explanations for annual archived GP discrepancies."""

from collections import defaultdict, Counter
from datetime import date, datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import facts_by_filing, unique_period
from history import sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings
from pilot_filing_date_gaps import read_csv
from pilot_quarter_cost_conflicts import read_lines
from vendor_filing_bridge import require_external_output

# Specify statement lines by their public accounting descriptions. No subset search.
LABELS = {
    "ALNY": {"revenue": {"total revenues"}, "base_cost": {"cost of goods sold"},
             "collaborations": {"cost of collaborations and royalties"}},
    "CLDX": {"revenue": {"total revenues"}},
    "ENSG": {"revenue": {"total revenue"}, "base_cost": {"cost of services"},
             "rent": {"rentcost of services", "rent cost of services"},
             "depreciation": {"depreciation and amortization"}},
    "FTAI": {"revenue": {"total revenues"}, "base_cost": {"cost of sales"},
             "operating": {"operating expenses"}, "depreciation": {"depreciation and amortization"}},
    "LNT": {"revenue": {"total revenues"}, "base_cost": {"electric transmission service"},
            "fuel_power": {"electric production fuel and purchased power"},
            "gas": {"cost of gas sold"}, "maintenance": {"other operation and maintenance"},
            "other_taxes": {"taxes other than income taxes"}},
    "OLED": {"revenue": {"total revenue"}, "base_cost": {"cost of sales"}, "direct_gross": {"gross margin"},
             "royalty": {"royalty and license expense"}, "patents": {"patent costs"}},
    "PAA": {"revenue": {"total revenues"}, "base_cost": {"purchases and related costs"},
            "field": {"field operating costs"}, "depreciation": {"depreciation and amortization"}},
    "PTON": {"revenue": {"revenue"}, "base_cost": {"cost of revenue"}, "direct_gross": {"gross profit"}},
    "RGLD": {"revenue": {"revenue (note 7)"}, "base_cost": {"cost of sales (excludes depreciation, depletion and amortization)"},
             "production_taxes": {"production taxes"}, "depreciation": {"depreciation, depletion and amortization"}},
    "SIRI": {"revenue": {"total revenue"}, "base_cost": {"cost of services"},
             "subscriber_acquisition": {"subscriber acquisition costs"}},
    "SOFI": {"revenue": {"total net revenue"}, "base_cost": {"cost of operations"}},
}
POLICIES = {
    "ALNY": {"statement_goods": ("base_cost",), "goods_collaboration_and_royalties": ("base_cost", "collaborations")},
    "CLDX": {"revenue_without_cost_deduction": ()},
    "ENSG": {"statement_services": ("base_cost",), "including_service_rent": ("base_cost", "rent"),
             "including_service_rent_and_depreciation": ("base_cost", "rent", "depreciation")},
    "FTAI": {"statement_sales_cost": ("base_cost",), "including_separate_operating_expense": ("base_cost", "operating"),
             "including_depreciation": ("base_cost", "depreciation"),
             "including_operating_and_depreciation": ("base_cost", "operating", "depreciation")},
    "LNT": {"statement_transmission": ("base_cost",), "energy_commodity_and_transmission": ("base_cost", "fuel_power", "gas"),
            "operating_expenses_excluding_depreciation": ("base_cost", "fuel_power", "gas", "maintenance", "other_taxes")},
    "OLED": {"statement_sales_cost": ("base_cost",), "including_royalty_and_license": ("base_cost", "royalty"),
             "including_patents": ("base_cost", "patents")},
    "PAA": {"statement_purchases": ("base_cost",), "including_field_operating_cost": ("base_cost", "field"),
            "including_field_operations_and_depreciation": ("base_cost", "field", "depreciation")},
    "PTON": {"statement_revenue_minus_cost": ("base_cost",)},
    "RGLD": {"statement_sales_cost": ("base_cost",), "including_production_taxes": ("base_cost", "production_taxes"),
             "including_depreciation_and_production_taxes": ("base_cost", "production_taxes", "depreciation")},
    "SIRI": {"statement_cost_of_services": ("base_cost",),
             "including_subscriber_acquisition": ("base_cost", "subscriber_acquisition")},
    "SOFI": {"net_revenue_without_cost_deduction": (), "net_revenue_minus_cost_of_operations": ("base_cost",)},
}
SUPPLEMENTAL = {
    "CLDX": ("CostOfGoodsAndServicesSold",
             "https://www.sec.gov/Archives/edgar/data/744218/000141057824000076/cldx-20231231x10k.htm"),
    "RGLD": ("GrossProfit", "https://www.sec.gov/Archives/edgar/data/85535/000155837024001192/R20.htm"),
    "SOFI": ("RevenueFromContractWithCustomerExcludingAssessedTax",
             "https://www.sec.gov/Archives/edgar/data/1818874/000181887424000026/sofi-20231231.htm"),
}


def main():
    root = OUT / "试点月SEC与归档金额差异"
    destination = OUT / "试点月年度成本口径核对"
    require_external_output(destination)
    prior = json.loads((root / "验收.json").read_text())
    sources = {name: root / name for name in prior["output_sha256"]}
    if any(sha(path) != prior["output_sha256"][name] for name, path in sources.items()):
        raise ValueError("Prior numerical evidence has changed")
    cohort = [r for r in read_csv(sources["逐股差异分解.csv"])
              if r["archived_periods"].startswith("ARY:") and r["ticker"] in LABELS]
    if len(cohort) != len(LABELS) or {r["ticker"] for r in cohort} != LABELS.keys():
        raise ValueError("Unexpected set of annual comparisons")
    field_rows = read_csv(sources["归档字段来源.csv"])
    source = RAW / "submissions.zip"
    companyfacts = RAW / "companyfacts.zip"
    archive_to_accessions = defaultdict(dict)
    supplemental_amounts = {}
    with ZipFile(source) as book, ZipFile(companyfacts) as facts_book:
        for row in cohort:
            accession = row["archive_bound_accessions"]
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filing = sec_filings(book, row["cik_candidate"], str(cutoff.year - 2), str(cutoff.year))[accession]
            filed = date.fromisoformat(filing[2])
            if filed >= cutoff.astimezone(NY).date() or filing[3] >= cutoff:
                raise ValueError(f"Unexpected late filing {accession}")
            path = RAW / "fsds" / f"{filed.year}q{(filed.month - 1) // 3 + 1}.zip"
            archive_to_accessions[path][accession] = (row["ticker"], filing)
            ticker = row["ticker"]
            if ticker in SUPPLEMENTAL:
                tag, _ = SUPPLEMENTAL[ticker]
                facts = facts_by_filing(facts_book, row["cik_candidate"], {accession: filing})
                (_, amount), = unique_period(facts[accession], (tag,), date.fromisoformat(filing[1]), 345, 390)
                supplemental_amounts[ticker] = amount
    statements = {}
    for path, accessions in sorted(archive_to_accessions.items()):
        results, forms = read_lines(path, accessions, LABELS)
        if forms.keys() != accessions.keys() or any(form[3] != "FY" for form in forms.values()):
            raise ValueError(f"Missing fiscal-year statement in {path.name}")
        statements.update(results)
    detail, results = [], []
    for row in cohort:
        ticker, month, acc = row["ticker"], row["month"], row["archive_bound_accessions"]
        vendor, = (r for r in field_rows if r["month"] == month and r["security_id"] == row["security_id"] and r["field"] == "gp")
        amounts = {}
        for kind in LABELS[ticker]:
            matches = statements.get(acc, {}).get((kind, 4), set())
            distinct = {item[0] for item in matches}
            if len(distinct) == 1:
                amounts[kind], = distinct
            for value, tag, label in sorted(matches):
                detail.append({"month": month, "ticker": ticker, "accession": acc, "kind": kind,
                               "fsds_tag": tag, "as_reported_label": label, "usd": str(value),
                               "unique_value": len(distinct) == 1, "source": "SEC Financial Statement Data Sets"})
        computed = {name: amounts["revenue"] - sum(amounts[k] for k in cost_names)
                    for name, cost_names in POLICIES[ticker].items()
                    if "revenue" in amounts and all(k in amounts for k in cost_names)}
        if "direct_gross" in amounts:
            computed["statement_gross_line"] = amounts["direct_gross"]
        if ticker == "SIRI" and acc == "0000908937-24-000008":
            # Segment reconciliation and consolidated cost of services, in USD millions.
            primary = "https://www.sec.gov/Archives/edgar/data/908937/000090893724000008/siri-20231231.htm"
            reported_costs = {
                "segment_cost_of_services_excluding_share_based_payments": 4164000000,
                "consolidated_cost_of_services": 4209000000,
                "share_based_payments_in_cost_of_services": 45000000,
            }
            if reported_costs["consolidated_cost_of_services"] - reported_costs["segment_cost_of_services_excluding_share_based_payments"] != reported_costs["share_based_payments_in_cost_of_services"]:
                raise ValueError("SIRI segment reconciliation failed")
            for label, value in reported_costs.items():
                detail.append({"month": month, "ticker": ticker, "accession": acc, "kind": label,
                               "fsds_tag": "", "as_reported_label": label, "usd": str(value),
                               "unique_value": True, "source": primary})
            computed["segment_gross_excludes_share_based_payments"] = amounts["revenue"] - reported_costs["segment_cost_of_services_excluding_share_based_payments"]
            computed["consolidated_gross_includes_share_based_payments"] = amounts["revenue"] - reported_costs["consolidated_cost_of_services"]
        if ticker in supplemental_amounts:
            tag, public_source = SUPPLEMENTAL[ticker]
            amount = supplemental_amounts[ticker]
            detail.append({"month": month, "ticker": ticker, "accession": acc, "kind": "companyfacts_supplemental",
                           "fsds_tag": tag, "as_reported_label": "", "usd": str(amount),
                           "unique_value": True, "source": public_source})
            if ticker == "RGLD":
                computed["reported_segment_gross_includes_depletion"] = amount
            elif ticker == "SOFI":
                computed["contract_revenue_subset_minus_consolidated_cost_of_operations"] = amount - amounts["base_cost"]
            else:
                computed["consolidated_revenue_minus_separately_tagged_cost"] = amounts["revenue"] - amount
        public_gross, vendor_gross = Fraction(row["sec_gross_profit_usd"]), Fraction(row["vendor_gross_profit_native"])
        public_basis = [name for name, value in computed.items() if value == public_gross]
        vendor_basis = [name for name, value in computed.items() if value == vendor_gross]
        archived_revenue = Fraction(vendor["same_row_revenue_native"])
        archived_cost = Fraction(vendor["same_row_cost_native"])
        if archived_revenue - archived_cost != vendor_gross:
            raise ValueError(f"Vendor amounts do not reproduce archived annual gross for {ticker}")
        revenue_agrees = amounts.get("revenue") == archived_revenue
        status = ("BOTH_AMOUNTS_REPRODUCED" if public_basis and vendor_basis and revenue_agrees
                  else "PUBLIC_AMOUNT_ONLY" if public_basis else
                  "VENDOR_AMOUNT_ONLY" if vendor_basis and revenue_agrees else "UNRESOLVED")
        results.append({
            "month": month, "ticker": ticker, "accession": acc, "status": status, "sec_gross_usd": str(public_gross),
            "vendor_gross_usd": str(vendor_gross), "vendor_revenue_usd": str(archived_revenue),
            "vendor_cost_usd": str(archived_cost), "source_statement_revenue_matches_vendor": revenue_agrees,
            "public_matched_formulas": "|".join(public_basis), "vendor_matched_formulas": "|".join(vendor_basis),
            "evaluated_formulas_usd": json.dumps({name: str(value) for name, value in computed.items()}, sort_keys=True),
        })
    report = {
        "annual_conflicts": len(results), "counts": Counter(r["status"] for r in results),
        "source_sha256": {path.name: sha(path) for path in sorted(archive_to_accessions)},
        "submissions_sha256": sha(source), "companyfacts_sha256": sha(companyfacts), "input_sha256": prior["output_sha256"],
        "qualification": "Tested specified statement, note and accession-bound Company Facts values. An exact match is arithmetic evidence. "
                         "No substitute source amount was adopted for the frozen rule.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".annual-cost-", dir=destination) as work:
        stage = Path(work)
        write_csv(stage / "年度费用科目.csv", detail)
        write_csv(stage / "年度差异对账.csv", results)
        report["output_sha256"] = {file.name: sha(file) for file in sorted(stage.iterdir())}
        (stage / "验收.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        for name in ("年度费用科目.csv", "年度差异对账.csv", "验收.json"):
            (stage / name).replace(destination / name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
