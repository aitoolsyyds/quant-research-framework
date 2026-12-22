"""Reconcile the 19 disputed cost rows against explicit lines in rendered SEC filings."""

from collections import Counter
from datetime import datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from fiscal_clock import NY
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output, sec_filings, sha, write_csv

ROOT = "https://www.sec.gov/Archives/edgar/data/"
RGLD_2024FY = ROOT + "85535/000008553525000012/rgld-20241231.htm"
RGLD_2025Q3 = ROOT + "85535/000008553525000165/rgld-20250930.htm"
RGLD_2025FY = ROOT + "85535/000008553526000008/rgld-20251231.htm"
AEP_2025FY = ROOT + "6879/000000490426000013/aep-20251231.htm"
ECHO_2024FY = ROOT + "1415404/000155837025001663/tmb-20241231x10k.htm"
ECHO_2025FY = ROOT + "1415404/000110465926021817/tmb-20251231x10k.htm"
ECHO_2025Q3 = ROOT + "1415404/000110465925107277/tmb-20250930x10q.htm"


def bridge(annual, current, earlier):
    return tuple(a + c - e for a, c, e in zip(annual, current, earlier, strict=True))


def case_details():
    # RGLD inputs are in thousands: revenue, primary COGS, production tax, segment depletion.
    gold24 = (719395, 97514, 6622, 144085)
    gold25 = (1030471, 130926, 8605, 176610)
    # AEP inputs in millions: revenue, fuel and purchased power, other O&M, non-income taxes.
    utility25 = (21876, 7031, 4449, 1631)
    # EchoStar inputs in thousands: revenue, cost of services, equipment and other cost of sales.
    echo24 = (15825516, 10135622, 1636955)
    return {
        "0000085535-25-000165": (4465100, "USD thousands", bridge(
            gold24, (655148, 80077, 6381, 96807), (516835, 73116, 4550, 110433)
        ), ("production_taxes", "segment_depletion"), (RGLD_2024FY, RGLD_2025Q3)),
        "0000085535-26-000008": (9537524, "USD thousands", gold25,
                                 ("production_taxes", "segment_depletion"), (RGLD_2025FY,)),
        "0000085535-26-000028": (9489706, "USD thousands", bridge(
            gold25, (469125, 60337, 3291, 90603), (193436, 24506, 1761, 32915)
        ), ("production_taxes", "segment_depletion"),
            (RGLD_2025FY, ROOT + "85535/000008553526000028/rgld-20260331.htm")),
        "0000085535-26-000041": (9449308, "USD thousands", bridge(
            gold25, (919664, 120431, 6729, 186531), (403080, 48685, 3962, 63986)
        ), ("production_taxes", "segment_depletion"),
            (RGLD_2025FY, ROOT + "85535/000008553526000041/rgld-20260630.htm")),
        "0000004904-26-000013": (114460, "USD millions", utility25,
                                  ("other_operation_and_maintenance", "taxes_other_than_income"), (AEP_2025FY,)),
        "0000004904-26-000034": (117776, "USD millions", bridge(
            utility25, (6020, 2118, 750 + 411, 443), (5463, 1853, 752 + 319, 422)
        ), ("other_operation_and_maintenance", "taxes_other_than_income"),
            (AEP_2025FY, ROOT + "4904/000000490426000034/aep-20260331.htm")),
        "0000004904-26-000059": (121570, "USD millions", bridge(
            utility25, (11465, 3721, 2419, 870), (10550, 3394, 1999, 787)
        ), ("other_operation_and_maintenance", "taxes_other_than_income"),
            (AEP_2025FY, ROOT + "4904/000000490426000059/aep-20260630.htm")),
        "0001104659-25-107277": (45271366, "USD thousands", bridge(
            echo24, (11208975, 7264192, 1185219), (11858578, 7602809, 1164200)
        ), ("equipment_and_other_cost_of_sales",), (ECHO_2024FY, ECHO_2025Q3)),
        "0001104659-26-021817": (43016355, "USD thousands", (15004989, 9445223, 1685099),
                                 ("equipment_and_other_cost_of_sales",), (ECHO_2025FY,)),
    }


def main():
    require_external_output(OUT)
    rows, source = bound_rows(
        ("2026主表单列折旧成本逐股补证", "2026主表单列折旧成本覆盖"), "evidence_sha256"
    )
    if source["frozen_rule_sha256"] != sha(RULE_FILE):
        raise ValueError("Disputed values refer to a different frozen rule")
    with ZipFile(RAW / "submissions.zip") as book:
        filings = {cik: sec_filings(book, cik, "2024", "2026")
                   for cik in ("0000085535", "0000004904", "0001415404")}
    cases, result, statuses = case_details(), [], Counter()
    for key, row in sorted(rows.items()):
        vendor_value = row["vendor_ratio_candidate"]
        candidate = row["expanded_face_ratio_candidate"]
        conflict = row["expanded_face_differs_from_prior"] == "True" or (
            row["additional_attributed_candidate"] == "True" and vendor_value and Fraction(candidate) != Fraction(vendor_value)
        )
        if not conflict:
            continue
        accessions = row["filing_accessions"].split("|")
        anchor = accessions[-1]
        filing_map = filings[row["issuer_cik_candidate"]]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        assets, unit, values, cost_labels, sources = cases[anchor]
        source_accessions = []
        for url in sources:
            packed = url.split("/")[-2]
            source_accessions.append(f"{packed[:10]}-{packed[10:12]}-{packed[12:]}")
        if any(filing_map[a][3] >= cutoff or filing_map[a][2] >= cutoff.astimezone(NY).date().isoformat()
               for a in set(accessions + source_accessions)):
            raise ValueError(f"Later filing used: {key}")
        revenue, narrow_cost, *other = values
        narrow_gross = revenue - narrow_cost
        # Royal Gold's vendor comparator also subtracts production taxes; its published
        # segment gross subtotal additionally subtracts depletion, separately rendered.
        take = 1 if row["ticker"] == "RGLD" else len(other)
        vendor_gross = narrow_gross - sum(other[:take])
        primary_gross = narrow_gross - sum(other) if row["ticker"] == "RGLD" else None
        difference = vendor_gross - Fraction(vendor_value) * assets
        primary_difference = primary_gross - Fraction(row["prior_public_ratio"]) * assets if primary_gross is not None else None
        primary_bound = 1 if unit == "USD millions" else 2
        if (abs(narrow_gross - Fraction(candidate) * assets) > primary_bound or abs(difference) > primary_bound
                or (primary_difference is not None and abs(primary_difference) > primary_bound)):
            raise ValueError(f"Displayed amounts do not reconcile for {key}")
        status = ("VENDOR_EXACT" if difference == 0 else "VENDOR_SMALL_DISPLAYED_AMOUNT_DIFFERENCE")
        statuses[status] += 1
        result.append({
            "month": key[0], "security_id": key[1], "ticker": row["ticker"], "as_of_cutoff": row["cutoff_utc"],
            "latest_accession": anchor, "result_unit": unit, "assets": assets, "revenue": revenue,
            "cost_in_narrow_calc": narrow_cost, "additional_cost_labels": "|".join(cost_labels),
            "additional_costs": "|".join(map(str, other)), "narrow_gross": narrow_gross,
            "vendor_gross_reconstructed": vendor_gross, "vendor_gross_remaining_difference": difference,
            "public_gross_reconstructed": primary_gross, "public_gross_remaining_difference": primary_difference,
            "status": status, "official_documents": "|".join(sources),
        })
    if len(result) != 19 or {row["latest_accession"] for row in result} != cases.keys():
        raise ValueError("Did not reconcile the entire disputed sample")
    report = {
        "rows": len(result), "filing_versions": len(cases), "statuses": statuses,
        "tickers": Counter(x["ticker"] for x in result), "outcomes_read": False,
        "frozen_rule_sha256": sha(RULE_FILE), "prior_evidence_sha256": source["evidence_sha256"],
        "scope": "Cost-line reconciliation only. Differing definitions remain explicit and no alternative is applied to ranking.",
    }
    with TemporaryDirectory(prefix=".cost-reconcile-", dir=OUT) as d:
        table = Path(d) / "2026毛利冲突原报逐股对账.csv"
        receipt = Path(d) / "2026毛利冲突成本差额汇总.json"
        write_csv(table, result)
        report["evidence_sha256"] = sha(table)
        receipt.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        table.replace(OUT / table.name)
        receipt.replace(OUT / receipt.name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
