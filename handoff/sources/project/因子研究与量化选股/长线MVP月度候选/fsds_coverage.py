"""Check incremental historical GP/AT coverage from locally archived SEC face statements."""

import argparse
import calendar
from collections import Counter, defaultdict
import csv
import re
from datetime import date, datetime, timedelta
from fractions import Fraction
from io import TextIOWrapper
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow.parquet as pq

from fiscal_clock import anchor, COST, OUT, RAW, REVENUE, sec_filings
from history import INPUTS, PROJECT, inputs, sha, write_csv
from research import POLICY, RULE_FILE

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import external_output_lock, require_external_output

GROSS = {"GrossProfit"}
VALID_FORMS = {"10-Q": {"Q1", "Q2", "Q3"}, "10-K": {"FY"}}
DATE_STEPS = (70, 112)


def records(book, table):
    with TextIOWrapper(book.open(table), "utf-8", newline="") as stream:
        yield from csv.DictReader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)


def month_end(day):
    d = date.fromisoformat(day)
    same = d.replace(day=calendar.monthrange(d.year, d.month)[1])
    previous = d.replace(day=1) - timedelta(days=1)
    return min((previous, same), key=lambda end: abs(d - end)).strftime("%Y%m%d")


def load_statements(paths, wanted, *, custom_line_kinds=None, extra_cost_tags=(), paired_cost_labels=None):
    output, source_digests = {}, {}
    for path in paths:
        submissions = {}
        with ZipFile(path) as book:
            suffix = "tsv" if "sub.tsv" in book.namelist() else "txt"
            dimension_column = "dimh" if suffix == "tsv" else "segments"
            unsegmented = ""
            if suffix == "tsv":
                unsegmented = "0x00000000"
                empty_dimension = next((r for r in records(book, "dim.tsv")
                                        if r["dimhash"] == unsegmented), None)
                if empty_dimension is None or empty_dimension["segments"]:
                    raise ValueError(f"Could not identify unsegmented facts in {path.name}")
            for r in records(book, f"sub.{suffix}"):
                acc = r["adsh"]
                if acc not in wanted:
                    continue
                cik, form, period = wanted[acc]
                # SUB uses the period rounded to month-end. The full EDGAR date comes from Submissions.
                if (int(r["cik"]) == int(cik) and r["form"] == form
                        and r["period"] == month_end(period)
                        and r["fp"] in VALID_FORMS.get(form.removesuffix("/A"), ())
                        and r["fy"].isdigit()):
                    submissions[acc] = (r["fp"], int(r["fy"]), r["period"])
            if not submissions:
                continue
            tags = defaultdict(dict)
            components = defaultdict(lambda: defaultdict(set))
            for r in records(book, f"pre.{suffix}"):
                acc, tag, version = r["adsh"], r["tag"], r["version"]
                if acc not in submissions or r.get("inpth") != "0":
                    continue
                label = " ".join(r["plabel"].casefold().replace("-", " ").split())
                kind = ""
                if r["stmt"] == "BS" and tag == "Assets":
                    kind = "assets"
                elif r["stmt"] == "IS":
                    if tag in GROSS or (version == acc and label == "gross profit"):
                        kind = "gross"
                    elif tag in REVENUE:
                        kind = "revenue"
                    elif tag in COST or tag in extra_cost_tags:
                        kind = "cost"
                    elif custom_line_kinds is not None and version == acc:
                        kind = custom_line_kinds.get(label, "")
                    if paired_cost_labels:
                        normalized = " ".join(re.findall(r"[a-z0-9]+", label))
                        component = paired_cost_labels.get(normalized)
                        if component and (tag.startswith(("CostOf", "OtherCost")) or version == acc):
                            components[(acc, r["report"])][component].add((tag, version))
                if kind:
                    tags[acc][(tag, version)] = kind
            paired = defaultdict(set)
            for (acc, _), sections in components.items():
                if len(sections["goods"]) == len(sections["services"]) == 1:
                    goods, services = next(iter(sections["goods"])), next(iter(sections["services"]))
                    if goods != services:
                        paired[acc].add((goods, services))
            for acc, candidates in paired.items():
                if len(candidates) == 1:
                    goods, services = next(iter(candidates))
                    tags[acc][goods] = "paired_goods"
                    tags[acc][services] = "paired_services"
            values = defaultdict(lambda: defaultdict(set))
            # This is the largest table. Split only rows for the bound accessions.
            with book.open(f"num.{suffix}") as stream:
                columns = stream.readline().decode("utf-8").strip().split("\t")
                index = {name: columns.index(name) for name in
                         ("tag", "version", "ddate", "qtrs", "uom", dimension_column, "coreg", "value")}
                selected = {a.encode(): a for a in tags}
                for line in stream:
                    acc_raw, _, _ = line.partition(b"\t")
                    acc = selected.get(acc_raw)
                    if acc is None:
                        continue
                    fields = line.decode("utf-8").rstrip("\r\n").split("\t")
                    if len(fields) != len(columns):
                        raise ValueError(f"Malformed NUM row from {path.name}")
                    def get(name):
                        return fields[index[name]]
                    if (get("uom") != "USD" or get(dimension_column) != unsegmented
                            or get("coreg") or get("value") == ""
                            or get("ddate") != submissions[acc][2]):
                        continue
                    kind = tags[acc].get((get("tag"), get("version")))
                    if kind:
                        values[acc][(kind, int(get("qtrs")))].add(Fraction(get("value")))
            for acc, (fp, fy, _) in submissions.items():
                statement = (fp, fy, dict(values[acc]))
                if acc in output and output[acc] != statement:
                    raise ValueError(f"Conflicting duplicate accession across quarterly files: {acc}")
                output[acc] = statement
        source_digests[path.name] = sha(path)
    return output, source_digests


def gross(statement, qtrs):
    values = statement[2]
    direct = values.get(("gross", qtrs), set())
    if direct:
        return next(iter(direct)) if len(direct) == 1 else None
    revenue = values.get(("revenue", qtrs), set())
    cost = values.get(("cost", qtrs), set())
    goods = values.get(("paired_goods", qtrs), set())
    services = values.get(("paired_services", qtrs), set())
    if goods or services:
        if len(revenue) != 1 or len(goods) != 1 or len(services) != 1:
            return None
        goods_value, services_value = next(iter(goods)), next(iter(services))
        total = goods_value + services_value
        if min(goods_value, services_value) < 0 or (cost and cost != {total}):
            return None
        return next(iter(revenue)) - total
    if len(revenue) == len(cost) == 1:
        return next(iter(revenue)) - next(iter(cost))
    return None


def adjacent(older, newer):
    return DATE_STEPS[0] <= (date.fromisoformat(newer) - date.fromisoformat(older)).days <= DATE_STEPS[1]


def standalone(period, latest, statements):
    accession, _ = latest[period]
    if accession not in statements:
        return None, ()
    record = statements[accession]
    instant = gross(record, 1)
    if instant is not None:
        return instant, (accession,)
    fp, fy, _ = record
    previous_fp, count = {"Q2": ("Q1", 2), "Q3": ("Q2", 3), "FY": ("Q3", 4)}.get(fp, ("", 0))
    if not previous_fp or (ytd := gross(record, count)) is None:
        return None, ()
    prior = [other for day, (other, _) in latest.items()
             if adjacent(day, period) and other in statements and statements[other][:2] == (previous_fp, fy)]
    if len(prior) != 1 or (prior_ytd := gross(statements[prior[0]], count - 1)) is None:
        return None, ()
    return ytd - prior_ytd, (prior[0], accession)


def ratio(latest, same_day, statements, filings):
    if not latest:
        return "MISSING_TIMELY_FILING", (), None
    periods = sorted(latest)
    end = periods[-1]
    acc, filing = latest[end]
    if any(f[1] >= end for _, f in same_day):
        return "CURRENT_DAY_FILING_NOT_CERTIFIED", (), None
    if acc not in statements:
        return "MISSING_LATEST_FACE_STATEMENT", (acc,), None
    asset = statements[acc][2].get(("assets", 0), set())
    if len(asset) != 1 or next(iter(asset)) <= 0:
        return "MISSING_OR_AMBIGUOUS_BALANCE_SHEET", (acc,), None
    if filing[0].removesuffix("/A") == "10-K":
        numerator, used = gross(statements[acc], 4), (acc,)
    else:
        periods = periods[-4:]
        if len(periods) != 4 or not all(adjacent(a, b) for a, b in zip(periods[:-1], periods[1:], strict=True)):
            return "MISSING_CONTIGUOUS_FISCAL_QUARTERS", (), None
        components = [standalone(period, latest, statements) for period in periods]
        if any(value is None for value, _ in components):
            return "MISSING_OR_AMBIGUOUS_INCOME_STATEMENT", (acc,), None
        numerator = sum(value for value, _ in components)
        used = tuple(dict.fromkeys(a for _, path in components for a in path))
    if numerator is None:
        return "MISSING_OR_AMBIGUOUS_INCOME_STATEMENT", (acc,), None
    if any(f[1] in {filings[a][1] for a in used} for _, f in same_day):
        return "CURRENT_DAY_FILING_NOT_CERTIFIED", (), None
    return "RECONSTRUCTED_FROM_PRIMARY_STATEMENTS", used, numerator / next(iter(asset))


def coverage_bounds(by_month, key):
    values = [r[key] / r["roster"] for r in by_month.values()]
    return {"min": min(values), "max": max(values), "months_80pct_or_more": sum(v >= 0.8 for v in values)}


def newest_input_status():
    source = inputs.store_manifest()["source"]
    stocks = pq.ParquetFile(source["path"])
    col = stocks.schema_arrow.names.index("date")
    latest_quote = max(stocks.metadata.row_group(i).column(col).statistics.max
                       for i in range(stocks.metadata.num_row_groups))
    calendar_rows = inputs.calendar()
    target = max(d for d in calendar_rows if d.isoformat().startswith("2026-11"))
    eligible = pq.ParquetFile(INPUTS["datasets"]["eligibility"])
    col = eligible.schema_arrow.names.index("score_month")
    latest_month = max(eligible.metadata.row_group(i).column(col).statistics.max
                       for i in range(eligible.metadata.num_row_groups))
    return {"requested_month": "2026-11", "required_final_session": target.isoformat(),
            "required_session_close_utc": calendar_rows[target][1].isoformat(),
            "latest_full_market_quote_date": latest_quote, "latest_qualification_month": latest_month,
            "market_snapshot": inputs.store_manifest()["snapshot_id"],
            "source_max_dates_from": "Field statistics in the complete share-price and historical eligibility stores",
            "latest_output_covered": latest_quote >= target.isoformat() and latest_month >= 202611}


def read_input(year):
    if year == 2026:
        prior_file = OUT / "2026独立期逐股输入.csv"
        prior = json.loads((OUT / "2026独立期输入验收.json").read_text())
        key = "evidence_sha256"
    else:
        prior_file = OUT / "财报时点逐股补证.csv"
        prior = json.loads((OUT / "财报时点覆盖.json").read_text())
        key = "evidence_csv_sha256"
    if sha(prior_file) != prior[key]:
        raise ValueError("Prior SEC evidence digest mismatch")
    if year == 2026 and (prior["rule_sha256"] != sha(RULE_FILE) or not prior["no_forward_return_or_opening_price_read"]):
        raise ValueError("The untouched window's accepted input contract differs")
    with prior_file.open(encoding="utf-8-sig", newline="") as stream:
        rows = [r for r in csv.DictReader(stream) if r["month"].startswith(f"{year}-")]
    if year == 2026:
        rows = [{**r, "metadata_cik_candidate": r["issuer_cik_candidate"],
                 "sec_rebuild_gp_at": r["fiscal_ratio"], "sec_rebuild_status": r["fiscal_status"],
                 "historical_ticker": r["ticker"]} for r in rows]
        expected = sum(m["roster"] for m in prior["months"].values())
    else:
        expected = 4800
    if len(rows) != len({(r["month"], r["security_id"]) for r in rows}) or len(rows) != expected:
        raise ValueError("Expected unique historical security-month input rows")
    return rows, prior[key]


def main():
    require_external_output(OUT)
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, choices=(2025, 2026), default=2025)
    year = parser.parse_args().year
    rows, prior_sha = read_input(year)
    by_cik = {}
    wanted = {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik in sorted({r["metadata_cik_candidate"] for r in rows}):
            try:
                filings = sec_filings(book, cik.zfill(10), str(year - 2), "2026") if cik.isdigit() and int(cik) else {}
            except KeyError:
                filings = {}
            by_cik[cik] = filings
            wanted.update({a: (cik, f[0], f[1]) for a, f in filings.items()})
    paths = sorted((RAW / "fsds").glob("202[3-6]q?.zip"))
    max_quarter = "2026q3" if year == 2026 else "2026q1"
    paths = [path for path in paths if str(year - 2) + "q1" <= path.stem <= max_quarter]
    statements, digests = load_statements(paths, wanted)
    months = defaultdict(Counter)
    statuses = Counter()
    output = []
    for row in rows:
        filings = by_cik[row["metadata_cik_candidate"]]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        latest, same_day = anchor(filings, cutoff, row["month_end"])
        status, used, value = ratio(latest, same_day, statements, filings)
        prior_value = Fraction(row["sec_rebuild_gp_at"]) if row["sec_rebuild_gp_at"] else None
        agrees = prior_value is not None and value is not None and prior_value == value
        conflicts = prior_value is not None and value is not None and prior_value != value
        added = prior_value is None and value is not None
        eligible = bool(row["momentum"])
        m = months[row["month"]]
        m["roster"] += 1
        m["companyfacts_both"] += eligible and prior_value is not None
        m["incremental_fsds_both"] += eligible and added
        m["conflicting_both"] += eligible and conflicts
        m["both_sources_agree"] += eligible and agrees
        m["combined_without_conflict"] += eligible and (value is not None or prior_value is not None) and not conflicts
        statuses[status] += 1
        output.append({"month": row["month"], "security_id": row["security_id"], "ticker": row["historical_ticker"],
                       "cik_candidate": row["metadata_cik_candidate"], "momentum_present": eligible,
                       "cutoff_utc": row["cutoff_utc"], "prior_status": row["sec_rebuild_status"],
                       "companyfacts_ratio": prior_value, "fsds_status": status, "fsds_ratio": value,
                       "fsds_accessions": "|".join(used), "cross_source_exact_match": agrees,
                       "cross_source_conflict": conflicts, "additional_face_statement_value": added})
    result = {"year": year, "rows": len(rows), "frozen_rule_sha256": sha(RULE_FILE), "holdout_outcome_reopened": False,
              "prior_input_sha256": prior_sha, "coverage_threshold": POLICY["minimum_scoreable_fraction"],
              "statement_source_shas": digests, "fsds_matching_accessions": len(statements),
              "coverage_companyfacts": coverage_bounds(months, "companyfacts_both"),
              "coverage_combined_without_conflict": coverage_bounds(months, "combined_without_conflict"),
              "totals": dict(sum(months.values(), Counter())), "months": {k: dict(v) for k, v in months.items()},
              "fsds_statuses": statuses, "november_2026_inputs": newest_input_status(),
              "scope": "Candidate issuer link, original filing known before cutoff, non-segmented USD face statements and exact source agreement when overlapping"}
    with TemporaryDirectory(dir=OUT, prefix=".fsds-") as d:
        prefix = "2026独立期-" if year == 2026 else ""
        csv_path = Path(d) / f"{prefix}SEC主表补证.csv"
        json_path = Path(d) / f"{prefix}SEC主表覆盖.json"
        write_csv(csv_path, output)
        result["evidence_sha256"] = sha(csv_path)
        json_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        csv_path.replace(OUT / csv_path.name)
        json_path.replace(OUT / json_path.name)
    print(json.dumps({k: v for k, v in result.items() if k not in {"months", "statement_source_shas"}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
