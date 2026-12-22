"""Trace differing historical SEC ratios to unreduced vendor amounts."""

from collections import Counter, defaultdict
from fractions import Fraction
from functools import cache
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from history import archive, sha, write_csv
from pilot_checks import OUT
from pilot_filing_date_gaps import read_csv
from vendor_filing_bridge import SOURCE, require_external_output


def reconcile(month, security, fields, archive_row, public, parquet_group):
    fields_by_key = {(f["report_dimension"], f["report_period"], f["component_field"],
                      f["vendor_source_ordinal"]): f for f in fields}
    amounts = defaultdict(list)
    detail = []
    for ref in archive_row["used"]:
        field = ref["field"]
        if not field:
            continue
        dim, period = ref["dimension"], ref["reportperiod"]
        for v in ref["source_ref"]["used_versions"]:
            ordinal = str(v["parquet_physical_ordinal"])
            match = fields_by_key.pop((dim, period, field, ordinal))
            locator = v["source_key_locator"]
            if locator["physical_ordinal"] != int(ordinal) or v["decoded_native_id"] != security:
                raise ValueError(f"Vendor row identity mismatch for {security}")
            group = parquet_group(v["raw_source_row_group"])
            row, = group.slice(v["raw_source_row_offset"], 1).to_pylist()
            if (row["ticker"], row["dimension"], row["date"], row["reportperiod"]) != (
                locator["k0"], dim, match["vendor_selected_filing_day"], period
            ):
                raise ValueError(f"Vendor row coordinate mismatch for {security}")
            value = Fraction(row[field])
            amounts[field].append(value)
            detail.append({"month": month, "security_id": security, "ticker": public["ticker"],
                           "dimension": dim, "period": period, "field": field, "amount_native": str(value),
                           "fxusd": row["fxusd"], "reporting_currency_snapshot": v.get("reporting_currency_snapshot"),
                           "source_ordinal": ordinal,
                           "same_row_revenue_native": row["revenue"] if field == "gp" else "",
                           "same_row_cost_native": row["cor"] if field == "gp" else "",
                           "filing_candidate": match["sec_accessions"], "vendor_date": row["date"]})
    if fields_by_key:
        raise ValueError(f"Archived fields were not accounted for for {security}")
    assets, = amounts["assets"]
    if "gp" in amounts:
        gross, = amounts["gp"]
        if set(amounts) != {"gp", "assets"}:
            raise ValueError(f"Unexpected annual formula for {security}")
    else:
        gross = sum(amounts["revenue"]) - sum(amounts["cor"])
    if gross / assets != Fraction(public["archive_gp_at"]):
        raise ValueError(f"Raw vendor amounts do not reproduce the frozen ratio for {security}")
    comparable_currency = all(r["reporting_currency_snapshot"] == "USD"
                              and r["fxusd"] and Fraction(r["fxusd"]) == 1 for r in detail)
    public_gross, public_assets = Fraction(public["sec_gross_profit_usd"]), Fraction(public["sec_assets_usd"])
    if comparable_currency:
        delta_gross, delta_assets = public_gross - gross, public_assets - assets
        # Compare the numerator first at the vendor denominator, then replace the denominator.
        gross_effect = delta_gross / assets
        asset_effect = public_gross / public_assets - public_gross / assets
        if not delta_gross:
            reason = "ASSETS_ONLY"
        elif not delta_assets:
            reason = "GROSS_PROFIT_ONLY"
        else:
            reason = "BOTH_AMOUNTS"
    else:
        delta_gross = delta_assets = gross_effect = asset_effect = None
        reason = "VENDOR_USD_BASIS_UNVERIFIED"
    row = {**public, "vendor_gross_profit_native": gross, "vendor_assets_native": assets,
           "difference_class": reason, "sec_minus_vendor_gross_usd": delta_gross,
           "sec_minus_vendor_assets_usd": delta_assets,
           "gross_effect_on_ratio_bps": gross_effect * 10000 if gross_effect is not None else None,
           "assets_effect_on_ratio_bps": asset_effect * 10000 if asset_effect is not None else None,
           "total_ratio_difference_bps": 10000 * (Fraction(public["sec_gp_at"]) - Fraction(public["archive_gp_at"]))}
    return row, detail


def reviewed_annual_examples(output, details):
    # Values transcribed from the indicated consolidated statements or segment note,
    # converted to USD before comparing against the exact archived field version.
    examples = (
        ("2021-02", "CLSK", "0001663577-20-000499",
         "https://www.sec.gov/Archives/edgar/data/827876/000166357720000499/clsk10k.htm",
         10028701, {"cost_of_revenues": 7907849}, {"operating_depreciation_and_amortization": 2672331}),
        ("2024-04", "SEIC", "0000350894-24-000024",
         "https://www.sec.gov/Archives/edgar/data/350894/000035089424000024/seic-20231231.htm",
         1919793000, {"segment_expenses": 1363028000}, {"remove_segment_expenses": -1363028000}),
        ("2024-04", "WEN", "0000030697-24-000004",
         "https://www.sec.gov/Archives/edgar/data/30697/000003069724000004/wen-20231231.htm",
         2181578000, {"company_operated_restaurant_cost_of_sales": 794493000},
         {"franchise_rental_expense": 125371000, "advertising_funds_expense": 428003000}),
    )
    checked = []
    for month, ticker, accession, source, revenue, public_cost_lines, vendor_adjustments in examples:
        public, = (r for r in output if (r["month"], r["ticker"]) == (month, ticker))
        archive_field, = (r for r in details if (r["month"], r["ticker"], r["field"]) == (month, ticker, "gp"))
        public_cost = sum(public_cost_lines.values())
        vendor_cost = public_cost + sum(vendor_adjustments.values())
        if (archive_field["filing_candidate"] != accession
                or Fraction(archive_field["same_row_revenue_native"]) != revenue
                or Fraction(archive_field["same_row_cost_native"]) != vendor_cost
                or revenue - public_cost != Fraction(public["sec_gross_profit_usd"])
                or revenue - vendor_cost != public["vendor_gross_profit_native"]):
            raise ValueError(f"Transcribed {ticker} statement does not match both archived versions")
        checked.append({
            "month": month, "ticker": ticker, "filing_accession": accession, "source": source, "revenue_usd": revenue,
            "public_cost_components_usd": public_cost_lines, "adjustments_to_reproduce_vendor_usd": vendor_adjustments,
            "public_gross_usd": revenue - public_cost, "vendor_gross_usd": revenue - vendor_cost,
        })
    return checked


def main():
    base = OUT / "试点月SEC归档版本公开比率复算"
    component_base = OUT / "试点月SEC申报时点与财报版本匹配"
    destination = OUT / "试点月SEC与归档金额差异"
    require_external_output(destination)
    sec_receipt = json.loads((base / "验收.json").read_text())
    component_receipt = json.loads((component_base / "验收.json").read_text())
    recalc = base / "逐股公开比率复算.csv"
    fields = component_base / "逐字段申报匹配.csv"
    paths = {"sec": recalc, "fields": fields, "vendor": SOURCE}
    digests = {name: sha(path) for name, path in paths.items()}
    if digests["sec"] != sec_receipt["detail_sha256"] or digests["fields"] != sec_receipt["input_sha256"]["fields"]:
        raise ValueError("Previous comparison inputs fail digest check")
    public = {(r["month"], r["security_id"]): r for r in read_csv(recalc) if r["status"] == "BOUND_SEC_RATIO_DIFFERS"}
    groups = defaultdict(list)
    for r in read_csv(fields):
        identity = r["month"], r["security_id"]
        if identity in public:
            groups[identity].append(r)
    if public.keys() != groups.keys() or len(public) != sec_receipt["totals"]["BOUND_SEC_RATIO_DIFFERS"]:
        raise ValueError("Comparison cohort differs from the original evidence")

    revisions = pq.ParquetFile(SOURCE)

    @cache
    def parquet_group(index):
        return revisions.read_row_group(index, columns=["ticker", "dimension", "date", "reportperiod",
                                                       "fxusd", "revenue", "cor", "gp", "assets"])

    output, detail = [], []
    months = defaultdict(Counter)
    for month in sorted({m for m, _ in public}):
        _, fiscal, _, archive_digests = archive(month)
        expected = component_receipt["source_digests"]["original_panels"]
        if any(expected.get(path) != digest for path, digest in archive_digests.items()):
            raise ValueError("Original historical archive digest has changed")
        for identity in sorted(key for key in public if key[0] == month):
            security = identity[1]
            row, field_rows = reconcile(month, security, groups[identity], fiscal[security], public[identity], parquet_group)
            months[month][row["difference_class"]] += 1
            output.append(row)
            detail.extend(field_rows)
    example, = (row for row in output if (row["month"], row["security_id"]) == ("2024-04", "SHARADAR:191952"))
    # Consolidated 2023 income statement, original 10-K, amounts in USD thousands.
    revenue, food, labor, other = 4671470, 1409649, 1325339, 1126123
    standard_tag_gross = 1000 * (revenue - food)
    three_line_gross = 1000 * (revenue - food - labor - other)
    if (standard_tag_gross != Fraction(example["sec_gross_profit_usd"])
            or three_line_gross != example["vendor_gross_profit_native"]):
        raise ValueError("BLMN statement costs no longer reproduce both gross-profit values")
    result = {
        "compared_ratios": len(output), "vendor_field_rows": len(detail), "source_sha256": digests,
        "by_month": months, "counts": Counter(r["difference_class"] for r in output),
        "blmn_2024_04_statement_example": {
            "source": "https://www.sec.gov/Archives/edgar/data/1546417/000154641724000037/blmn-20231231.htm",
            "revenue_minus_food_usd": standard_tag_gross,
            "revenue_minus_food_labor_and_other_restaurant_operating_usd": three_line_gross,
            "difference_usd": 1000 * (labor + other),
        },
        "additional_reviewed_annual_examples": reviewed_annual_examples(output, detail),
        "note": "Historical reporting currency is assessed from the vendor metadata snapshot and raw FX field. "
                "Attribution shows which amount differs, without determining whose accounting treatment is correct. "
                "Reported component effects replace numerator first and denominator second.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".ratio-conflicts-", dir=destination) as temp:
        stage = Path(temp)
        write_csv(stage / "逐股差异分解.csv", output)
        write_csv(stage / "归档字段来源.csv", detail)
        result["output_sha256"] = {path.name: sha(path) for path in sorted(stage.iterdir())}
        (stage / "验收.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        for name in ("逐股差异分解.csv", "归档字段来源.csv", "验收.json"):
            (stage / name).replace(destination / name)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
