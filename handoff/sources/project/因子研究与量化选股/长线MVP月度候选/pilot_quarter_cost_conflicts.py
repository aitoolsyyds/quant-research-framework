"""Replay the annual cost interpretation on original quarterly statement lines."""

from collections import defaultdict
from datetime import date, datetime
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from fsds_coverage import month_end, records
from history import sha, write_csv
from pilot_checks import NY, OUT, RAW, sec_filings
from pilot_filing_date_gaps import read_csv
from vendor_filing_bridge import require_external_output

CASES = {
    ("2021-02", "WEN"), ("2022-10", "WEN"), ("2022-10", "BLMN"),
    ("2022-10", "SABR"), ("2022-10", "ONEM"), ("2024-04", "CLSK"),
    ("2022-10", "ALNY"), ("2022-10", "LNT"), ("2022-10", "OLED"),
    ("2022-10", "PAA"), ("2022-10", "PAGP"),
    ("2021-02", "HALO"), ("2022-10", "LBTYA"),
}
ADDITIONAL_Q3 = {
    ("2021-02", "WEN"): "0000030697-19-000012",
    ("2021-02", "HALO"): "0001159036-19-000060",
}
SEIC_CASE = ("2022-10", "SEIC")
RGLD_CASE = ("2021-02", "RGLD")
LABELS = {
    "BLMN": {
        "revenue": {"total revenues", "restaurant sales, franchise and other revenues"},
        "reported_cost": {"food and beverage", "food and beverage cost", "food and beverage costs"},
        "labor": {"labor and other related", "labor and other related expense"},
        "restaurant_operating": {"other restaurant operating", "other restaurant operating expense"},
    },
    "WEN": {
        "revenue": {"total revenues", "total revenue", "revenues"},
        "reported_cost": {"cost of sales"},
        "franchise_rent": {"franchise rental expense"},
        "advertising_funds": {"advertising funds expense"},
    },
    "SABR": {
        "revenue": {"revenue"},
        "reported_cost": {"cost of revenue, excluding technology costs"},
        "technology": {"technology costs"},
    },
    "ONEM": {
        "revenue": {"net revenue"},
        "reported_cost": {"cost of care, exclusive of depreciation and amortization shown separately below"},
        "medical_claims": {"medical claims expense"},
    },
    "CLSK": {
        "revenue": {"total revenues, net"},
        "reported_cost": {"cost of revenues (exclusive of depreciation and amortization shown below)"},
        "depreciation_amortization": {"depreciation and amortization"},
    },
    "ALNY": {
        "revenue": {"total revenues"},
        "reported_cost": {"cost of goods sold"},
        "collaborations_royalties": {"cost of collaborations and royalties"},
    },
    "LNT": {
        "revenue": {"total revenues"},
        "reported_cost": {"electric transmission service"},
        "fuel_and_power": {"electric production fuel and purchased power"},
        "gas": {"cost of gas sold"},
        "operation_and_maintenance": {"other operation and maintenance"},
        "other_taxes": {"taxes other than income taxes"},
    },
    "OLED": {
        "revenue": {"total revenue"},
        "reported_cost": {"cost of sales"},
        "royalty_and_license": {"royalty and license expense"},
    },
    "PAA": {
        "revenue": {"total revenues"},
        "reported_cost": {"purchases and related costs"},
        "field_operating_costs": {"field operating costs"},
    },
    "HALO": {
        "revenue": {"total revenues"},
        "reported_cost": {"cost of product sales"},
    },
    "LBTYA": {
        "revenue": {"revenue"},
        "reported_cost": {"programming and other direct costs of services"},
        "other_operating": {"other operating"},
    },
}
LABELS["PAGP"] = LABELS["PAA"]


def read_lines(path, wanted, line_labels=LABELS):
    results = defaultdict(lambda: defaultdict(set))
    with ZipFile(path) as book:
        suffix = "tsv" if "sub.tsv" in book.namelist() else "txt"
        dimension_column = "dimh" if suffix == "tsv" else "segments"
        empty = "0x00000000" if suffix == "tsv" else ""
        if suffix == "tsv":
            dim = next(r for r in records(book, "dim.tsv") if r["dimhash"] == empty)
            if dim["segments"]:
                raise ValueError("FSDS empty dimension is segmented")
        submissions = {}
        for sub in records(book, f"sub.{suffix}"):
            acc = sub["adsh"]
            if acc not in wanted:
                continue
            ticker, filing = wanted[acc]
            if sub["form"] != filing[0] or sub["period"] != month_end(filing[1]):
                raise ValueError(f"FSDS filing metadata disagrees for {acc}")
            submissions[acc] = (ticker, sub["period"], sub["fy"], sub["fp"])
        tags = defaultdict(dict)
        for r in records(book, f"pre.{suffix}"):
            acc = r["adsh"]
            if acc not in submissions or r["stmt"] != "IS" or r["inpth"] != "0":
                continue
            label = " ".join(r["plabel"].casefold().split()).rstrip(":")
            ticker = submissions[acc][0]
            if ticker == "LBTYA":
                label = label.split(" (note", 1)[0]
            for kind, labels in line_labels[ticker].items():
                if label in labels:
                    tags[acc][(r["tag"], r["version"])] = (kind, r["plabel"])
        with book.open(f"num.{suffix}") as stream:
            columns = stream.readline().decode("utf-8").rstrip("\r\n").split("\t")
            needed = ("tag", "version", "ddate", "qtrs", "uom", dimension_column, "coreg", "value")
            indexes = [columns.index(key) for key in needed]
            active = {a.encode(): a for a in submissions}
            for binary in stream:
                key = binary.partition(b"\t")[0]
                if key not in active:
                    continue
                acc = active[key]
                columns = binary.decode("utf-8").rstrip("\r\n").split("\t")
                tag, version, period, qtrs, uom, dimension, coreg, value = [columns[i] for i in indexes]
                if period != submissions[acc][1] or uom != "USD" or dimension != empty or coreg or not value:
                    continue
                line = tags[acc].get((tag, version))
                if line:
                    kind, label = line
                    results[acc][kind, int(qtrs)].add((Fraction(value), tag, label))
    return results, submissions


def seic_segment_reconciliation(prior, vendor):
    row, = (r for r in prior if (r["month"], r["ticker"]) == SEIC_CASE)
    basis = {(r["period"], r["field"]): r for r in vendor if (r["month"], r["ticker"]) == SEIC_CASE}
    sec = "https://www.sec.gov/Archives/edgar/data/350894/"
    # Segment-note totals in USD thousands. Fourth quarter is FY less nine months.
    periods = [
        ("2021-09-30", "0000350894-21-000053", 485322, 162479, ["000035089421000053/seic-20210930.htm"]),
        ("2021-12-31", "0000350894-22-000007", 1918309 - 1416659, 645235 - 475175,
         ["000035089422000007/seic-20211231.htm", "000035089421000053/seic-20210930.htm"]),
        ("2022-03-31", "0000350894-22-000021", 581443, 238823, ["000035089422000021/seic-20220331.htm"]),
        ("2022-06-30", "0000350894-22-000037", 1063113 - 581443, 139659,
         ["000035089422000037/seic-20220630.htm", "000035089422000021/seic-20220331.htm"]),
    ]
    details = []
    for period, accession, revenue, segment_profit, sources in periods:
        archived_revenue, cost = (basis[period, field] for field in ("revenue", "cor"))
        if any(r["filing_candidate"] != accession for r in (archived_revenue, cost)):
            raise ValueError("SEIC segment example filing differs from archived accession")
        if Fraction(archived_revenue["amount_native"]) != revenue * 1000 or Fraction(cost["amount_native"]) != 0:
            raise ValueError("SEIC segment example differs from archived revenue or zero cost")
        for kind, amount in (("revenue", revenue), ("segment_operating_profit", segment_profit)):
            details.append({"month": SEIC_CASE[0], "ticker": SEIC_CASE[1], "period": period, "line": kind,
                            "usd": str(amount * 1000), "source_amounts": json.dumps([sec + s for s in sources])})
    public = sum(profit for _, _, _, profit, _ in periods) * 1000
    archived = sum(revenue for _, _, revenue, _, _ in periods) * 1000
    if public != Fraction(row["sec_gross_profit_usd"]) or archived != Fraction(row["vendor_gross_profit_native"]):
        raise ValueError("SEC segment total fails reproduction of paired ratios")
    return {
        "month": SEIC_CASE[0], "ticker": SEIC_CASE[1], "public_standard_gross": str(public),
        "broader_statement_cost_gross": "", "vendor_gross": str(archived),
        "reproduced_prior_sec": True, "reproduced_vendor": True, "reproduced_vendor_revenue": True,
        "total_cost_lines": "", "reproduced_archive_quarters": 4,
        "explanation": "Public GrossProfit-tagged values equal segment operating profit. The archived cost fields are zero.",
    }, details


def rgld_segment_reconciliation(prior, vendor):
    row, = (r for r in prior if (r["month"], r["ticker"]) == RGLD_CASE)
    basis = {(r["period"], r["field"]): r for r in vendor if (r["month"], r["ticker"]) == RGLD_CASE}
    sec = "https://www.sec.gov/Archives/edgar/data/85535/"
    march = "000155837020005470/rgld-20200506x10q.htm"
    # Columns from the original segment notes, in USD thousands.
    quarters = [
        ("2019-12-31", "0001558370-20-000537", (123643, 21077, 984, 39982, 61600),
         ["000155837020000537/rgld-20191231x10qc4c6f1.htm"]),
        ("2020-03-31", "0001558370-20-005470", (136437, 21961, 851, 51115, 62510), [march]),
        ("2020-06-30", "0001558370-20-009452",
         tuple(a - b for a, b in zip((498819, 83890, 3824, 175047, 236058),
                                      (378853, 63149, 2934, 129758, 183012), strict=True)),
         ["000155837020009452/rgld-20200630x10k.htm", march]),
        ("2020-09-30", "0001558370-20-012623", (146880, 21902, 1355, 46214, 77409),
         ["000155837020012623/R17.htm"]),
    ]
    details = []
    public_total = vendor_total = 0
    totals = defaultdict(int)
    labels = ("revenue", "reported_cost", "production_taxes", "depletion", "segment_gross_profit")
    for period, accession, amounts, sources in quarters:
        revenue, sales_cost, taxes, depletion, gross = amounts
        if revenue - sales_cost - taxes - depletion != gross:
            raise ValueError("RGLD segment note does not reconcile")
        archived_revenue, archived_cost = (basis[period, field] for field in ("revenue", "cor"))
        if any(field["filing_candidate"] != accession for field in (archived_revenue, archived_cost)):
            raise ValueError("RGLD source differs from bound accession")
        if Fraction(archived_revenue["amount_native"]) != 1000 * revenue or Fraction(archived_cost["amount_native"]) != 1000 * (sales_cost + taxes):
            raise ValueError("RGLD archived quarterly amounts did not reproduce")
        public_total += 1000 * gross
        vendor_total += 1000 * (revenue - sales_cost - taxes)
        for kind, amount in zip(labels, amounts, strict=True):
            totals[kind] += 1000 * amount
            details.append({"month": RGLD_CASE[0], "ticker": RGLD_CASE[1], "period": period, "line": kind,
                            "usd": str(amount * 1000), "source_amounts": json.dumps([sec + s for s in sources])})
    if public_total != Fraction(row["sec_gross_profit_usd"]) or vendor_total != Fraction(row["vendor_gross_profit_native"]):
        raise ValueError("RGLD original segment totals do not reproduce the two historical gross profits")
    return {
        "month": RGLD_CASE[0], "ticker": RGLD_CASE[1], "public_standard_gross": str(public_total),
        "broader_statement_cost_gross": "", "vendor_gross": str(vendor_total),
        "reproduced_prior_sec": True, "reproduced_vendor": True, "reproduced_vendor_revenue": True,
        "total_cost_lines": json.dumps({name: str(totals[name]) for name in ("reported_cost", "production_taxes", "depletion")}),
        "reproduced_archive_quarters": 4,
        "explanation": "The SEC segment gross profit includes depletion. The archived cost includes sales cost and production taxes.",
    }, details


def main():
    root = OUT / "试点月SEC与归档金额差异"
    destination = OUT / "试点月季度成本口径核对"
    require_external_output(destination)
    base = json.loads((root / "验收.json").read_text())
    paths = {name: root / name for name in base["output_sha256"]}
    if any(sha(path) != base["output_sha256"][name] for name, path in paths.items()):
        raise ValueError("Prior attribution receipt does not match its outputs")
    source = RAW / "submissions.zip"
    all_cases = CASES | {SEIC_CASE, RGLD_CASE}
    source_rows = [r for r in read_csv(paths["逐股差异分解.csv"]) if (r["month"], r["ticker"]) in all_cases]
    prior = [r for r in source_rows if (r["month"], r["ticker"]) in CASES]
    vendor = [r for r in read_csv(paths["归档字段来源.csv"]) if (r["month"], r["ticker"]) in all_cases]
    if {(r["month"], r["ticker"]) for r in prior} != CASES:
        raise ValueError("Historical cases differ")
    wanted = defaultdict(dict)
    accession_by_case = {}
    with ZipFile(source) as book:
        for row in prior:
            case = row["month"], row["ticker"]
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filings = sec_filings(book, row["cik_candidate"], str(cutoff.year - 2), str(cutoff.year))
            accessions = row["archive_bound_accessions"].split("|")
            if case in ADDITIONAL_Q3:
                accessions.append(ADDITIONAL_Q3[case])
            accession_by_case[case] = accessions
            for acc in accessions:
                filing = filings[acc]
                filing_day = date.fromisoformat(filing[2])
                if filing_day >= cutoff.astimezone(NY).date() or filing[3] >= cutoff:
                    raise ValueError(f"Late filing for {case}")
                path = RAW / "fsds" / f"{filing_day.year}q{(filing_day.month - 1) // 3 + 1}.zip"
                wanted[path][acc] = (row["ticker"], filing)
    statements, metadata = {}, {}
    for path, accessions in sorted(wanted.items()):
        amounts, filing_rows = read_lines(path, accessions)
        statements.update(amounts)
        metadata.update(filing_rows)
    field_rows, security_rows = [], []
    for row in prior:
        case = row["month"], row["ticker"]
        archived = {(r["period"], r["field"]): Fraction(r["amount_native"])
                    for r in vendor if (r["month"], r["ticker"]) == case}
        filings = {acc: next(values[acc][1] for values in wanted.values() if acc in values)
                   for acc in accession_by_case[case]}
        totals = defaultdict(Fraction)
        reproduced_quarters = 0
        for acc, filing in sorted(filings.items(), key=lambda x: x[1][1]):
            report_period = filing[1]
            if (report_period, "revenue") not in archived:
                continue
            ticker = row["ticker"]
            quarter = {}
            for kind in LABELS[ticker]:
                sources = [(acc, 1, 1)]
                if filing[0] == "10-K":
                    _, _, fy, _ = metadata[acc]
                    older, = [a for a in filings if a in metadata and metadata[a][2:] == (fy, "Q3")]
                    if not 70 <= (date.fromisoformat(report_period) - date.fromisoformat(filings[older][1])).days <= 112:
                        raise ValueError("Annual and nine-month reports do not align")
                    sources = [(acc, 4, 1), (older, 3, -1)]
                amount = Fraction()
                citations = []
                for accession, qtrs, sign in sources:
                    values = statements.get(accession, {}).get((kind, qtrs), set())
                    distinct = {item[0] for item in values}
                    if len(distinct) != 1:
                        raise ValueError(f"{case} {accession} {kind}/{qtrs} has values {sorted(values)}")
                    value, = distinct
                    amount += sign * value
                    citations.extend((accession, qtrs, sign, tag, label, str(value)) for _, tag, label in sorted(values))
                totals[kind] += amount
                quarter[kind] = amount
                field_rows.append({"month": case[0], "ticker": ticker, "period": report_period, "line": kind,
                                   "usd": str(amount), "source_amounts": json.dumps(citations, ensure_ascii=False)})
            quarter_revenue = quarter.pop("revenue")
            reproduced_quarters += (quarter_revenue == archived[report_period, "revenue"]
                                    and sum(quarter.values()) == archived[report_period, "cor"])
        if len([r for r in field_rows if (r["month"], r["ticker"]) == case and r["line"] == "revenue"]) != 4:
            raise ValueError("Case did not reconstruct all four quarters")
        revenue = totals.pop("revenue")
        public = revenue - totals["reported_cost"]
        wider = revenue - sum(totals.values())
        explanation = "The vendor cost equals the sum of the listed statement cost lines."
        if case == ("2021-02", "HALO"):
            # The original annual filing shows product-only profit separately in Note 12.
            q4_revenue = archived["2019-12-31", "revenue"]
            q4_cost = archived["2019-12-31", "cor"]
            note_source = "https://www.sec.gov/Archives/edgar/data/1159036/000115903620000013/halo2019-10k.htm"
            if reproduced_quarters != 4 or q4_revenue != 53665000:
                raise ValueError("HALO quarterly primary statement does not reproduce archived revenue and cost")
            public = wider - (q4_revenue - q4_cost) + 6006000
            field_rows.append({"month": case[0], "ticker": case[1], "period": "2019-12-31",
                               "line": "product_only_gross", "usd": "6006000", "source_amounts": json.dumps([note_source])})
            explanation = "Prior SEC rebuild used Q4 product-only gross profit from Note 12. The archive used total revenue minus product costs."
        security_rows.append({"month": case[0], "ticker": case[1], "public_standard_gross": str(public),
                              "broader_statement_cost_gross": str(wider), "vendor_gross": row["vendor_gross_profit_native"],
                              "reproduced_prior_sec": public == Fraction(row["sec_gross_profit_usd"]),
                              "reproduced_vendor": wider == Fraction(row["vendor_gross_profit_native"]),
                              "reproduced_vendor_revenue": revenue == sum(value for (_, kind), value in archived.items() if kind == "revenue"),
                              "total_cost_lines": json.dumps({k: str(v) for k, v in totals.items()}),
                              "reproduced_archive_quarters": reproduced_quarters,
                              "explanation": explanation})
    for reconcile in (seic_segment_reconciliation, rgld_segment_reconciliation):
        segment, fields = reconcile(source_rows, vendor)
        security_rows.append(segment)
        field_rows.extend(fields)
    status = {
        "cases": security_rows, "source_sha256": {str(path.name): sha(path) for path in sorted(wanted)},
        "submissions_sha256": sha(source), "prior_output_sha256": base["output_sha256"],
        "release_scope": "Public consolidated USD income statement lines and cited statement notes. "
                         "Annual fourth quarter is full year less nine months.",
        "prospective_outcomes_read": False,
    }
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix=".quarter-cost-", dir=destination) as temp:
        stage = Path(temp)
        write_csv(stage / "原报逐季科目.csv", field_rows)
        write_csv(stage / "逐股季度对账.csv", security_rows)
        status["output_sha256"] = {path.name: sha(path) for path in sorted(stage.iterdir())}
        (stage / "验收.json").write_text(json.dumps(status, ensure_ascii=False, indent=2) + "\n")
        require_external_output(destination)
        for name in ("原报逐季科目.csv", "逐股季度对账.csv", "验收.json"):
            (stage / name).replace(destination / name)
    print(json.dumps(status, ensure_ascii=False))


if __name__ == "__main__":
    main()
