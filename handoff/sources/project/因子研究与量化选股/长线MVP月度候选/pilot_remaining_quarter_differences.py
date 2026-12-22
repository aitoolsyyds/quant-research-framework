"""Localize still-unexplained historical gross-profit differences to their source quarters."""

from collections import Counter, defaultdict
from datetime import date, datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fiscal_clock import COST, REVENUE, facts_by_filing, quarter_value, unique_period
from history import sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings
from pilot_filing_date_gaps import read_csv
from vendor_filing_bridge import require_external_output


def identity(row):
    return row["month"], row["ticker"]


def checked_files(root):
    report = json.loads((root / "验收.json").read_text())
    digests = report["output_sha256"]
    for name, digest in digests.items():
        if sha(root / name) != digest:
            raise ValueError(f"Evidence digest mismatch {root.name}/{name}")
    return report, digests


def audit_case(row, fields, filings, facts):
    case = identity(row)
    bound = defaultdict(set)
    amounts = defaultdict(dict)
    cutoff = datetime.fromisoformat(row["cutoff_utc"])
    cutoff_day = cutoff.astimezone(NY).date().isoformat()
    for field in fields:
        if field["dimension"] != "ARQ" or field["reporting_currency_snapshot"] != "USD" or Fraction(field["fxusd"]) != 1:
            raise ValueError(f"Unsupported archival currency or dimension {case}")
        period, kind = field["period"], field["field"]
        if kind in amounts[period]:
            raise ValueError(f"Duplicate field {case} {period} {kind}")
        amounts[period][kind] = Fraction(field["amount_native"])
        bound[period].add(field["filing_candidate"])
    selected = {}
    for period, candidates in bound.items():
        accession, = candidates
        filing = filings[accession]
        if filing[1] != period or filing[2] >= cutoff_day or filing[3] >= cutoff:
            raise ValueError(f"Wrong period or late filing {case} {period}")
        selected[period] = accession, filing
    expected_periods = {pair.split(":")[1] for pair in row["archived_periods"].split("|")}
    if set(selected) != expected_periods or len(selected) != 4:
        raise ValueError(f"Expected four bound original periods {case}")
    detail = []
    for period in sorted(selected):
        end = date.fromisoformat(period)
        native = amounts[period]
        accession, _ = selected[period]
        start, public, used = quarter_value(end, selected, facts)
        vendor = native["revenue"] - native["cor"]
        values = facts.get(accession, {})
        gross_facts = {(s, val) for s, val in unique_period(values, ("GrossProfit",), end, 70, 112)
                       if (s, val) == (start, public)}
        calc_path = "DIRECT_GROSS_TAG" if gross_facts else "DIRECT_REVENUE_MINUS_COST_TAGS" if len(used) == 1 else "ACCUMULATED_GROSS_MINUS_PRIOR_ACCUMULATED_GROSS"
        sec_revenue = {v for s, v in unique_period(values, REVENUE, end, 70, 112) if s == start}
        sec_cost = {v for s, v in unique_period(values, COST, end, 70, 112) if s == start}
        detail.append({
            "month": case[0], "ticker": case[1], "security_id": row["security_id"], "quarter_end": period,
            "quarter_start": start, "filing_accession": accession, "calculation_path": calc_path,
            "underlying_accessions": "|".join(used), "vendor_revenue_usd": str(native["revenue"]),
            "vendor_cost_usd": str(native["cor"]), "vendor_gross_usd": str(vendor), "sec_gross_usd": str(public),
            "sec_minus_vendor_gross_usd": str(public - vendor),
            "quarter_revenue_tag_values_usd": "|".join(str(v) for v in sorted(sec_revenue)),
            "quarter_cost_tag_values_usd": "|".join(str(v) for v in sorted(sec_cost)),
        })
    sec_total = sum(Fraction(r["sec_gross_usd"]) for r in detail)
    vendor_total = sum(Fraction(r["vendor_gross_usd"]) for r in detail)
    if sec_total != Fraction(row["sec_gross_profit_usd"]) or vendor_total != Fraction(row["vendor_gross_profit_native"]):
        raise ValueError(f"Quarter total differs from binding evidence {case}")
    nonzero = [r for r in detail if Fraction(r["sec_minus_vendor_gross_usd"]) != 0]
    largest = max(nonzero, key=lambda r: abs(Fraction(r["sec_minus_vendor_gross_usd"])))
    return detail, {
        "month": case[0], "ticker": case[1], "security_id": row["security_id"],
        "different_quarters": len(nonzero), "net_difference_usd": str(sec_total - vendor_total),
        "sum_absolute_quarter_differences_usd": str(sum(abs(Fraction(r["sec_minus_vendor_gross_usd"])) for r in nonzero)),
        "largest_difference_quarter": largest["quarter_end"], "largest_difference_filing": largest["filing_accession"],
        "largest_difference_usd": largest["sec_minus_vendor_gross_usd"],
        "largest_calculation_path": largest["calculation_path"],
    }


def product_revenue_reconciliations(detail):
    # Product-only gross profit appears in each annual report. The original Q4 release
    # identifies product sales, total revenue and the shared cost of sales.
    sources = {
        "AMGN": (5881, 6197, 1253,
                 "https://www.sec.gov/Archives/edgar/data/318154/000031815420000017/amgn-12312019x10kq42019.htm",
                 "https://www.sec.gov/Archives/edgar/data/318154/000031815420000012/amgn-20191231xq4ex991.htm"),
        "GILD": (5796, 5879, 1683,
                 "https://www.sec.gov/Archives/edgar/data/882095/000088209520000006/a2019form10-k.htm",
                 "https://www.sec.gov/Archives/edgar/data/882095/000088209520000003/exhibit991earningspres.htm"),
    }
    output = []
    for ticker, (product, total, cost, annual, release) in sources.items():
        target, = (r for r in detail if identity(r) == ("2021-02", ticker) and r["quarter_end"] == "2019-12-31")
        public = (product - cost) * 1000000
        archived = (total - cost) * 1000000
        if (Fraction(target["sec_gross_usd"]) != public or Fraction(target["vendor_gross_usd"]) != archived
                or Fraction(target["vendor_cost_usd"]) != cost * 1000000):
            raise ValueError(f"{ticker} original product scope does not reconcile the archived dollar values")
        output.append({
            "month": target["month"], "ticker": ticker, "quarter_end": target["quarter_end"],
            "annual_accession": target["filing_accession"], "product_revenue_usd": product * 1000000,
            "total_revenue_usd": total * 1000000, "shared_cost_of_sales_usd": cost * 1000000,
            "product_gross_usd": public, "total_revenue_less_product_cost_usd": archived,
            "annual_filing": annual, "quarterly_release": release,
        })
    return output


def disclosed_quarter_adjustments(detail, summary):
    sec = "https://www.sec.gov/Archives/edgar/data/"
    siri_q3 = sec + "908937/000090893721000035/siri-20210930.htm"
    siri_annual = sec + "908937/000090893722000007/siri-20211231.htm"
    examples = [
        ("EXAS", "2021-12-31", -21216000, "Acquired intangible amortization is included in reported quarterly gross profit.",
         [sec + "1124140/000112414022000022/exas-20211231.htm"], "Quarterly footnote expense: USD 21,216,000."),
        ("UTHR", "2022-03-31", -10000000, "Tagged product gross profit excludes other revenue from an upfront distributor payment.",
         [sec + "1082554/000108255422000012/uthr-20220331.htm"], "Upfront international distributor payment: USD 10,000,000."),
        ("SIRI", "2021-09-30", 11000000, "Segment costs exclude share-based compensation included in consolidated service costs.",
         [siri_q3], "September quarter exclusion: USD 11,000,000."),
        ("SIRI", "2021-12-31", 45000000 - 33000000, "Segment costs exclude share-based compensation included in consolidated service costs.",
         [siri_annual, siri_q3], "Full fiscal year exclusion USD 45,000,000 less nine-month exclusion USD 33,000,000."),
        ("SIRI", "2022-03-31", 10000000, "Segment costs exclude share-based compensation included in consolidated service costs.",
         [sec + "908937/000090893722000013/siri-20220331.htm"], "March quarter exclusion: USD 10,000,000."),
        ("SIRI", "2022-06-30", 11000000, "Segment costs exclude share-based compensation included in consolidated service costs.",
         [sec + "908937/000090893722000025/siri-20220630.htm"], "June quarter exclusion: USD 11,000,000."),
    ]
    output = []
    by_case = defaultdict(int)
    for ticker, period, expected, reason, sources, amounts in examples:
        case = ("2022-10", ticker)
        row, = (r for r in detail if identity(r) == case and r["quarter_end"] == period)
        if Fraction(row["sec_minus_vendor_gross_usd"]) != expected:
            raise ValueError(f"{ticker} original statement amount does not reproduce the difference for {period}")
        by_case[case] += expected
        output.append({
            "month": case[0], "ticker": ticker, "quarter_end": period, "filing_accession": row["filing_accession"],
            "sec_minus_vendor_gross_usd": expected, "reason": reason, "original_amounts": amounts,
            "sources": "|".join(sources),
        })
    for case, total in by_case.items():
        row, = (r for r in summary if identity(r) == case)
        if total != Fraction(row["net_difference_usd"]):
            raise ValueError(f"Only part of the original difference is explained for {case}")
    return output, len(by_case)


def amended_and_segment_revenues(detail, summary):
    sec = "https://www.sec.gov/Archives/edgar/data/"
    aspen_original_q1_q3 = sum((134091, 124732, 132027))
    aspen_adjusted_q1_q3 = sum((140177, 126012, 130588))
    aspen_fiscal_revenue = 598717
    examples = [
        ("AZPN1", "2020-06-30", aspen_fiscal_revenue - aspen_adjusted_q1_q3, 186782,
         aspen_fiscal_revenue - aspen_original_q1_q3, 15158, "BOTH_AMOUNTS_REPRODUCED",
         "Using previously reported first-three-quarter revenues in the annual residual reproduces the archive. "
         "Using adjusted quarter revenues gives the disclosed fourth quarter.",
         [sec + "929940/000092994020000069/azpn-20200630x10k.htm"]),
        ("NSTGQ", "2019-12-31", 33645, 18845, 36931, 14800, "BOTH_AMOUNTS_REPRODUCED",
         "The filing gross-profit tag covers products and services. Total revenue adds collaboration revenue.",
         [sec + "1401708/000140170820000039/R82.htm",
          sec + "1401708/000140170820000032/nstg-4q8kex991earningsrele.htm"]),
        ("APPN", "2019-12-31", 68618, 45845, None, 22773, "PUBLIC_AMOUNT_CONFIRMED_VENDOR_REVENUE_UNEXPLAINED",
         "The quarterly statement confirms both the public gross profit and the archived cost; the archived revenue amount is not present in that table.",
         [sec + "1441683/000144168320000020/appn-20191231.htm"]),
        ("PLUG", "2019-12-31", 91664, 12782, None, 78882, "PUBLIC_AMOUNT_CONFIRMED_VENDOR_REVENUE_UNEXPLAINED",
         "The original annual quarterly table and release reproduce the original public amount. The origin of the archived revenue is unverified.",
         [sec + "1093691/000155837020002267/plug-20191231x10k.htm",
          sec + "1093691/000110465920029481/tm2011804d1_ex99-1.htm"]),
        ("CRON", "2019-12-31", 7308, -20375, None, None, "PUBLIC_AMOUNT_CONFIRMED_VENDOR_BASIS_UNEXPLAINED",
         "The fiscal report confirms reporting currency and the quarterly public amount; the archived revenue and cost have not been tied to that disclosure.",
         [sec + "1656472/000165647220000033/cronosdraftfy2019fsdocvers.htm"]),
    ]
    output = []
    for ticker, period, public_revenue, gross, matching_vendor_revenue, matching_cost, status, note, urls in examples:
        case = ("2021-02", ticker)
        row, = (r for r in detail if identity(r) == case and r["quarter_end"] == period)
        total, = (r for r in summary if identity(r) == case)
        vendor_revenue, vendor_cost, vendor_gross = (Fraction(row[k]) for k in
                                                     ("vendor_revenue_usd", "vendor_cost_usd", "vendor_gross_usd"))
        if 1000 * gross != Fraction(row["sec_gross_usd"]) or total["different_quarters"] != 1:
            raise ValueError(f"Public quarterly amount differs from the bound comparison: {ticker}")
        if matching_cost is not None and (vendor_cost != matching_cost * 1000 or public_revenue - gross != matching_cost):
            raise ValueError(f"Specific quarterly expense disclosure fails reconciliation: {ticker}")
        if matching_vendor_revenue is not None and (vendor_revenue != matching_vendor_revenue * 1000
                                                    or vendor_revenue - vendor_cost != vendor_gross):
            raise ValueError(f"Reconstruction of the vendor amount failed: {ticker}")
        output.append({
            "month": case[0], "ticker": ticker, "quarter_end": period, "filing_accession": row["filing_accession"],
            "status": status, "public_revenue_basis_usd": public_revenue * 1000,
            "public_gross_usd": gross * 1000, "vendor_revenue_usd": str(vendor_revenue),
            "vendor_cost_usd": str(vendor_cost), "vendor_gross_usd": str(vendor_gross),
            "sec_minus_vendor_gross_usd": row["sec_minus_vendor_gross_usd"],
            "explanation": note, "sources": "|".join(urls),
        })
    return output


def net_sales_and_published_totals(detail, summary):
    sec = "https://www.sec.gov/Archives/edgar/data/"
    dltr_nine_months = sec + "935703/000093570321000058/dltr-20211030.htm"
    wba_annual = sec + "1618921/000161892121000085/wba-20210831.htm"
    pton_2020 = sec + "1639825/000163982520000122/pton-20200630.htm"
    # Integer USD amounts preserve the displayed precision of each public filing.
    # Archived arithmetic uses the consolidated revenue and corresponding cost columns.
    samples = [
        ("2022-10", "DLTR", "2021-07-31", 6343200000, 4479200000, 6340200000 - 4479200000,
         "NET_SALES_VERSUS_TOTAL_REVENUE", "Other revenue excluded from the published gross-profit calculation.",
         [sec + "935703/000093570321000043/R2.htm"]),
        ("2022-10", "DLTR", "2021-10-30", 6417700000, 4651700000, 6415400000 - 4651700000,
         "NET_SALES_VERSUS_TOTAL_REVENUE", "Other revenue excluded from the published gross-profit calculation.", [dltr_nine_months]),
        ("2022-10", "DLTR", "2022-01-29", 26321200000 - 19240600000, 18583900000 - 13643600000,
         (26309800000 - 19232400000) - (18583900000 - 13643600000),
         "NET_SALES_VERSUS_TOTAL_REVENUE", "Both fourth-quarter revenue scopes and cost are fiscal-year less nine-month values.",
         [sec + "935703/000093570322000020/dltr-20220129.htm", dltr_nine_months]),
        ("2022-10", "DLTR", "2022-04-30", 6902600000, 4559600000, 6900100000 - 4559600000,
         "NET_SALES_VERSUS_TOTAL_REVENUE", "Other revenue excluded from the published gross-profit calculation.",
         [sec + "935703/000093570322000045/dltr-20220430.htm"]),
        ("2022-10", "WBA", "2021-08-31", 34262000000, 104442000000 - 77684000000, 7503000000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "Archived cost matches fiscal-year less nine-month cost. Standalone quarterly release gives cost USD 26,759 million.",
         [wba_annual, sec + "1618921/000161892121000056/wba-20210531.htm",
          sec + "1618921/000119312521298308/d97976dex991.htm"]),
        ("2022-10", "WBA", "2021-11-30", 33901000000, 26326000000, 7574000000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "The rounded sales and cost lines subtract to USD 7,575 million. The filing reports USD 7,574 million directly.",
         [sec + "1618921/000161892122000004/wba-20211130.htm"]),
        ("2022-10", "WBA", "2022-02-28", 33756000000, 26047000000, 7708000000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "The rounded sales and cost lines subtract to USD 7,709 million. The filing reports USD 7,708 million directly.",
         [sec + "1618921/000161892122000024/wba-20220228.htm"]),
        ("2021-02", "PTON", "2019-12-31", 466300000, 269100000, 197100000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "The rounded revenue and cost lines subtract to USD 197.2 million. Reported gross profit is USD 197.1 million.",
         [sec + "1639825/000163982520000011/pton-20191231.htm"]),
        ("2021-02", "PTON", "2020-06-30", 607100000, 989100000 - 670900000, 288800000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "Archived cost matches fiscal-year less nine-month cost. Standalone quarterly release gives cost USD 318.3 million.",
         [pton_2020, sec + "1639825/000163982520000068/pton-20200331.htm",
          sec + "1639825/000163982520000119/shareholderletter2020q4.htm"]),
        ("2024-04", "PTON", "2023-06-30", 642100000, 441100000, 201100000,
         "PUBLISHED_TOTAL_VERSUS_ROUNDED_COMPONENT_ARITHMETIC",
         "Rounded standalone revenue and cost subtract to USD 201.0 million. The quarterly letter reports USD 201.1 million.",
         [sec + "1639825/000163982523000128/q42023shareholderletter.htm"]),
    ]
    result = []
    totals = defaultdict(int)
    for month, ticker, period, revenue, cost, disclosed, classification, note, urls in samples:
        case = month, ticker
        row, = (r for r in detail if identity(r) == case and r["quarter_end"] == period)
        archive_values = tuple(Fraction(row[k]) for k in ("vendor_revenue_usd", "vendor_cost_usd", "vendor_gross_usd"))
        if archive_values != (revenue, cost, revenue - cost) or Fraction(row["sec_gross_usd"]) != disclosed:
            raise ValueError(f"Published values do not reproduce the comparison for {case} {period}")
        totals[case] += disclosed - (revenue - cost)
        result.append({
            "month": month, "ticker": ticker, "quarter_end": period, "filing_accession": row["filing_accession"],
            "classification": classification, "published_or_reconstructed_revenue_usd": revenue,
            "published_or_reconstructed_cost_usd": cost, "archive_gross_reproduced_usd": revenue - cost,
            "disclosed_gross_usd": disclosed, "sec_minus_vendor_gross_usd": disclosed - (revenue - cost),
            "explanation": note, "sources": "|".join(urls),
        })
    for case, total in totals.items():
        row, = (r for r in summary if identity(r) == case)
        if total != Fraction(row["net_difference_usd"]):
            raise ValueError(f"Disclosed statement basis explains only part of the difference for {case}")
    return result, len(totals)


def main():
    underlying = OUT / "试点月SEC与归档金额差异"
    quarterly = OUT / "试点月季度成本口径核对"
    annual = OUT / "试点月年度成本口径核对"
    destination = OUT / "试点月剩余差异定位到单季"
    require_external_output(destination)
    _, base_digests = checked_files(underlying)
    _, quarter_digests = checked_files(quarterly)
    _, annual_digests = checked_files(annual)
    file = underlying / "逐股差异分解.csv"
    all_rows = read_csv(file)
    accounted = {identity(r) for r in read_csv(quarterly / "逐股季度对账.csv")
                 if r["reproduced_prior_sec"] == r["reproduced_vendor"] == "True"
                 and r["reproduced_archive_quarters"] == "4"}
    annual_cases = {identity(r) for r in read_csv(annual / "年度差异对账.csv") if r["status"] == "BOTH_AMOUNTS_REPRODUCED"}
    known_annual = {("2021-02", "CLSK"), ("2024-04", "BLMN"), ("2024-04", "SEIC"), ("2024-04", "WEN")}
    resolved = accounted | annual_cases | known_annual
    by_issuer = defaultdict(list)
    for r in all_rows:
        if identity(r) not in resolved:
            by_issuer[r["cik_candidate"]].append(r)
    cohort = {identity(r) for group in by_issuer.values() for r in group}
    if len(resolved) != 30 or len(cohort) != 24 or len(all_rows) != 54:
        raise ValueError("Unexpected remaining investigation population")
    vendor = defaultdict(list)
    for r in read_csv(underlying / "归档字段来源.csv"):
        if identity(r) in cohort:
            vendor[identity(r)].append(r)
    submissions, companyfacts = RAW / "submissions.zip", RAW / "companyfacts.zip"
    output, detail = [], []
    with ZipFile(submissions) as sec_zip, ZipFile(companyfacts) as facts_zip:
        for cik, group in sorted(by_issuer.items()):
            earliest = str(min(int(r["month"][:4]) for r in group) - 2)
            latest = max(r["month"][:4] for r in group)
            filings = sec_filings(sec_zip, cik, earliest, latest)
            required = {a for row in group for a in row["archive_bound_accessions"].split("|")}
            facts = facts_by_filing(facts_zip, cik, {a: filings[a] for a in required})
            for row in group:
                quarterly_rows, summary = audit_case(row, vendor[identity(row)], filings, facts)
                detail.extend(quarterly_rows)
                output.append(summary)
    output.sort(key=identity)
    detail.sort(key=lambda r: (*identity(r), r["quarter_end"]))
    scope_examples = product_revenue_reconciliations(detail)
    disclosure_examples, disclosure_cases = disclosed_quarter_adjustments(detail, output)
    revenue_examples = amended_and_segment_revenues(detail, output)
    statement_totals_examples, statement_totals_cases = net_sales_and_published_totals(detail, output)
    report = {
        "securities_months": len(output), "quarters": len(detail),
        "quarters_with_differences": sum(Fraction(r["sec_minus_vendor_gross_usd"]) != 0 for r in detail),
        "cases_by_number_of_different_quarters": Counter(r["different_quarters"] for r in output),
        "cases_with_all_individual_differences_at_most_1000_usd": sum(
            abs(Fraction(r["largest_difference_usd"])) <= 1000 for r in output),
        "new_product_scope_reconciliations": len(scope_examples),
        "additional_disclosure_reconciliations": disclosure_cases,
        "revenue_disclosure_comparisons": Counter(r["status"] for r in revenue_examples),
        "net_sales_and_published_total_cases": statement_totals_cases,
        "input_sha256": {"prior": base_digests, "quarterly": quarter_digests, "annual": annual_digests,
                         "submissions": sha(submissions), "companyfacts": sha(companyfacts)},
        "limits": "Dollar thresholds describe magnitude only. No cause is inferred from magnitude or concentration.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".remaining-quarters-", dir=destination) as temp:
        stage = Path(temp)
        write_csv(stage / "逐季度毛利差异.csv", detail)
        write_csv(stage / "逐股差异集中度.csv", output)
        write_csv(stage / "产品收入范围原报对账.csv", scope_examples)
        write_csv(stage / "附注调整原报对账.csv", disclosure_examples)
        write_csv(stage / "营收修订与分部对账.csv", revenue_examples)
        write_csv(stage / "净销售与披露总额对账.csv", statement_totals_examples)
        report["output_sha256"] = {f.name: sha(f) for f in sorted(stage.iterdir())}
        (stage / "验收.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        for name in ("逐季度毛利差异.csv", "逐股差异集中度.csv", "产品收入范围原报对账.csv",
                     "附注调整原报对账.csv", "营收修订与分部对账.csv", "净销售与披露总额对账.csv", "验收.json"):
            (stage / name).replace(destination / name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
