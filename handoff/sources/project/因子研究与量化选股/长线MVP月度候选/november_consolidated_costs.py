"""Recover complete costs from identified rows in original consolidated statements."""

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from fractions import Fraction
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import bound_rows
from face_field_audit import normal
from fiscal_clock import NY, anchor, facts_by_filing, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output
from history import sha, write_csv
from november_fiscal_audit import vendor_index
from november_single_gap_trial import checked_text
from research import read_rows

COMPONENTS = {
    "CAI": ("total revenue", "cost of services molecular profiling services",
            "cost of services pharma research and development services"),
    "CDNS": ("total revenue", "cost of product and maintenance", "cost of services"),
    "FISV": ("total revenue", "cost of processing and services", "cost of product"),
    "NTRA": ("total revenues", "cost of product revenues", "cost of licensing and other revenues"),
    "WFRD": ("total revenue", "cost of services", "cost of products"),
    "WMT": ("total revenues", "cost of sales"),
}
REVENUE_TAGS = {"us-gaap:revenues", "us-gaap:revenuefromcontractwithcustomerexcludingassessedtax",
                "us-gaap:revenuefromcontractwithcustomerincludingassessedtax"}
COST_TAGS = {"us-gaap:costofgoodsandservicessold", "us-gaap:costofrevenue"}
OPERATING_RESULTS = {"us-gaap:operatingincomeloss", "us-gaap:netincomeloss", "us-gaap:profitloss"}
PER_SHARE_RESULTS = {"us-gaap:earningspersharebasic", "us-gaap:earningspersharediluted"}


def filing_assets(document, cik, end):
    """Read the issuer's own consolidated assets from a combined registrants' filing."""
    contexts = set()
    for context in document.find_all("xbrli:context"):
        identity, instant = context.find("xbrli:identifier"), context.find("xbrli:instant")
        if (identity and instant and int(identity.get_text(strip=True)) == int(cik)
                and instant.get_text(strip=True) == end
                and context.find(("xbrldi:explicitmember", "xbrldi:typedmember")) is None):
            contexts.add(context["id"])
    usd = {u["id"] for u in document.find_all("xbrli:unit")
           if u.get_text(strip=True).casefold() == "iso4217:usd"}
    values = set()
    for fact in document.find_all("ix:nonfraction"):
        if (fact.get("name", "").casefold() == "us-gaap:assets" and fact.get("contextref") in contexts
                and fact.get("unitref") in usd and not fact.get("sign")):
            row = fact.find_parent("tr")
            label = row.find("td") if row else None
            if not label or not re.fullmatch(r"total assets(?:\s*\([a-z0-9]+\))?",
                                             label.get_text(" ", strip=True), flags=re.IGNORECASE):
                continue
            values.add(Fraction(fact.get_text(strip=True).replace(",", "")) * 10**int(fact.get("scale", 0)))
    return values


def statement_amounts(document, cik, labels, *, additional_revenue_tags=(), additional_cost_tags=(),
                      label_aliases=None):
    contexts = {}
    for context in document.find_all("xbrli:context"):
        issuer = context.find("xbrli:identifier")
        start, end = context.find("xbrli:startdate"), context.find("xbrli:enddate")
        if issuer and int(issuer.get_text(strip=True)) == int(cik) and start and end:
            contexts[context["id"]] = (date.fromisoformat(start.get_text(strip=True)),
                                        date.fromisoformat(end.get_text(strip=True)),
                                        context.find("xbrldi:explicitmember") is None
                                        and context.find("xbrldi:typedmember") is None)
    usd = {u["id"] for u in document.find_all("xbrli:unit")
           if u.get_text(strip=True).casefold() == "iso4217:usd"}
    matching = []
    with_per_share = []
    for table in document.find_all("table"):
        names = {n.get("name", "").casefold() for n in table.find_all("ix:nonfraction")}
        if not names & OPERATING_RESULTS:
            continue
        rows = {}
        for tr in table.find_all("tr"):
            cell = tr.find("td")
            label = re.split(r"\s*\((?:includes?|excludes?)\b", cell.get_text(" ", strip=True),
                             maxsplit=1, flags=re.IGNORECASE)[0] if cell else ""
            label = normal(re.sub(r"\s*\((?:note\s+)?\d+\)$", "", label, flags=re.IGNORECASE))
            label = (label_aliases or {}).get(label, label)
            if labels[0] == "total revenues and income" and label in {
                    "total revenues and other income", "total revenue and income"}:
                label = labels[0]
            if label not in labels:
                continue
            allowed = (REVENUE_TAGS.union(additional_revenue_tags) if label == labels[0]
                       else COST_TAGS.union(additional_cost_tags))
            by_dates = defaultdict(lambda: defaultdict(set))
            for n in tr.find_all("ix:nonfraction"):
                if (n.find_parent("td") is cell or n.get("name", "").casefold() not in allowed
                        or n.get("unitref") not in usd or n.get("contextref") not in contexts):
                    continue
                start, end, consolidated = contexts[n["contextref"]]
                if label == labels[0] and not consolidated:
                    continue
                scale = int(n.get("scale", 0))
                sign = n.get("sign")
                if sign not in (None, "-") or not 0 <= scale <= 6:
                    raise ValueError(f"Invalid revenue or expense on the primary statement: {label}")
                printed = n.get_text(strip=True)
                value = (0 if n.get("format", "").split(":")[-1] in {"zerodash", "fixed-zero"}
                         and printed in {"—", "–", "-"} else Fraction(printed.replace(",", ""))) * 10**scale
                if sign == "-":
                    value = -value
                by_dates[(start, end)][consolidated].add(value)
            if not by_dates:
                continue
            if label in rows:
                break
            rows[label] = {span: values.get(True) or values[False] for span, values in by_dates.items()}
        else:
            if set(rows) != set(labels):
                continue
            if rows not in matching:
                matching.append(rows)
            if names & PER_SHARE_RESULTS and rows not in with_per_share:
                with_per_share.append(rows)
    if len(matching) > 1 and len(with_per_share) == 1:
        matching = with_per_share
    if len(matching) != 1:
        raise ValueError(f"Expected one consolidated income statement for {cik}, found {len(matching)}")
    rows, = matching
    common_spans = set.intersection(*(set(r) for r in rows.values()))
    return {span: tuple(next(iter(rows[label][span])) for label in labels) for span in common_spans
            if all(len(rows[label][span]) == 1 for label in labels)}


def quarter_amounts(day, latest, statements):
    end = date.fromisoformat(day)
    accession, (form, *_) = latest[day]
    inputs = statements[accession]
    if form == "10-Q":
        (start, values), = [(start, amounts) for (start, last), amounts in inputs.items()
                            if last == end and 70 <= (last - start).days + 1 <= 112]
        return start, values, (accession,)
    if form != "10-K":
        raise ValueError(f"Unreviewed filing form for {day}: {form}")
    (start, annual), = [(start, amounts) for (start, last), amounts in inputs.items()
                        if last == end and 345 <= (last - start).days + 1 <= 390]
    (prior, previous), = [(date.fromisoformat(p), a) for p, (a, filing) in latest.items()
                          if 70 <= (end - date.fromisoformat(p)).days <= 112 and filing[0] == "10-Q"]
    first_nine = statements[previous][(start, prior)]
    return prior + timedelta(days=1), tuple(a - b for a, b in zip(annual, first_nine, strict=True)), (accession, previous)


def run_batch(prior, archive, components, panel_path, evidence_path, receipt_prefix, *, tag_extensions=None,
              supplementary_archive=None, comparative_layouts=None, amendment_scopes=None,
              combined_cost_layouts=None, annual_issuers=()):
    require_external_output(OUT)
    original = json.loads(prior.with_suffix(".json").read_text())
    rows = read_rows(prior)
    stem = "2026-11毛利补证含10至11月附注"
    control, bound = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    if (len(rows) != 400 or {(r["month"], r["security_id"]) for r in rows} != control.keys()
            or original["history_csv_sha256"] != sha(prior) or original["frozen_rule_sha256"] != sha(RULE_FILE)
            or original["november_fiscal_evidence_sha256"] != bound["evidence_sha256"]
            or original["outcomes_read"] is not False or bound["outcomes_read"] is not False):
        raise ValueError("The original November trial input or source controls changed")
    archives = (archive, supplementary_archive) if supplementary_archive else (archive,)
    receipts = [source / "RECEIPT.json" for source in archives]
    originals = {accession: (path.parent, entry) for path in receipts
                 for accession, entry in json.loads(path.read_text()).items()}
    candidates = vendor_index(set(components), "2026-12-01")
    evidence, added = [], []
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as facts:
        for ticker, labels in components.items():
            row, = [r for r in rows if r["ticker"] == ticker]
            if row["gp_at_archive"] or not row["momentum"]:
                raise ValueError(f"Only unmatched timely fiscal rows can be proposed: {ticker}")
            cik = row["issuer_cik_candidate"].zfill(10)
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            filings = sec_filings(submissions, cik, "2024", "2026")
            checked_scope = {}
            amended_statements = {}
            for amendment, markers in (amendment_scopes or {}).get(ticker, {}).items():
                amendment_archive, entry = originals[amendment]
                amended_form, period, day, accepted = filings[amendment]
                if (entry["form"], entry["report_period"], entry["filed_date"],
                    datetime.fromisoformat(entry["accepted_utc"])) != (amended_form, period, day, accepted):
                    raise ValueError(f"Amendment receipt differs from the SEC index: {amendment}")
                amendment_document = checked_text(amendment_archive, entry, cutoff, cik)
                original_text = amendment_document.get_text(" ", strip=True)
                if not amended_form.endswith("/A") or any(
                        marker not in normal(original_text) for marker in markers):
                    raise ValueError(f"The amendment changes an unreviewed section: {amendment}")
                checked_scope[amendment] = period
                if amended_form == "10-Q/A":
                    amended_statements[period] = statement_amounts(
                        amendment_document, cik, labels, **(tag_extensions or {}).get(ticker, {}))
            if checked_scope:
                amended, _ = anchor(filings, cutoff, row["month_end"])
                if any(amended[period][0] != acc for acc, period in checked_scope.items()):
                    raise ValueError(f"A different amendment applies before the deadline: {ticker}")
                filings = {a: filing for a, filing in filings.items() if a not in checked_scope}
            latest, intraday = anchor(filings, cutoff, row["month_end"])
            ordered = sorted(latest)
            annual = ticker in annual_issuers
            periods = ordered[-1:] if annual else ordered[-4:]
            end = periods[-1]
            latest_accession, (end_form, *_) = latest[end]
            if annual and end_form != "10-K":
                raise ValueError(f"The latest timely filing is not an annual report for {ticker}")
            active = {a: p for p, (a, _) in latest.items() if p in (periods if annual else ordered[-5:])}
            statements = {}
            primary_assets = None
            comparative_accession = None
            for accession, period in active.items():
                directory, entry = originals[accession]
                form, _, day, accepted = filings[accession]
                if (entry["ticker"], entry["report_period"], entry["form"], entry["filed_date"],
                    datetime.fromisoformat(entry["accepted_utc"])) != (ticker, period, form, day, accepted):
                    raise ValueError(f"Original does not bind to SEC index: {accession}")
                document = checked_text(directory, entry, cutoff, cik)
                if accession == latest_accession:
                    primary_assets = filing_assets(document, cik, end)
                layout = (comparative_layouts or {}).get((ticker, period))
                combined = (combined_cost_layouts or {}).get((ticker, period))
                if layout is not None:
                    comparative_accession = accession
                raw_amounts = statement_amounts(document, cik, layout or combined or labels,
                                               **(tag_extensions or {}).get(ticker, {}))
                statements[accession] = ({span: (amounts[0], sum(amounts[1:]))
                                          for span, amounts in raw_amounts.items()} if combined else raw_amounts)
                if period in amended_statements and amended_statements[period] != statements[accession]:
                    raise ValueError(f"Amounts on the amended statement changed for {ticker} {period}")
            if comparative_accession:
                original_spans = statements[comparative_accession]
                latest_spans = statements[latest_accession]
                prior_end = date.fromisoformat(active[comparative_accession])
                replaced = {span: amounts for span, amounts in latest_spans.items() if span[1] == prior_end}
                if (len(replaced) != 2 or any(
                        (values[0], sum(values[1:])) != (original_spans[span][0], sum(original_spans[span][1:]))
                        for span, values in replaced.items())):
                    raise ValueError(f"Later comparative differs from the prior consolidated statement: {ticker}")
                statements[comparative_accession] = replaced
            if len(periods) != (1 if annual else 4) or any(f[1] in periods or f[1] >= end for _, f in intraday):
                raise ValueError(f"Required statement periods cannot be verified before cutoff: {ticker}")
            if annual:
                end_date = date.fromisoformat(end)
                values = [(start, amounts, (latest_accession,))
                          for (start, last), amounts in statements[latest_accession].items()
                          if last == end_date and 345 <= (last - start).days + 1 <= 390]
                if len(values) != 1:
                    raise ValueError(f"Unique 12-month statement is unavailable for {ticker}")
            else:
                values = [quarter_amounts(p, latest, statements) for p in periods]
            if any(start != date.fromisoformat(end) + timedelta(days=1)
                   for end, (start, _, _) in zip(periods[:-1], values[1:], strict=True)):
                raise ValueError(f"The four quarters are not contiguous: {ticker}")
            per_issuer = []
            matched_vendor = []
            basis = "ARY" if annual else "ARQ"
            for period, (start, amounts, references) in zip(periods, values, strict=True):
                revenue, *components = amounts
                cost = sum(components)
                if revenue < 0 or cost < 0:
                    raise ValueError(f"Consolidated quarter has negative revenue or total cost for {ticker} {period}")
                quarter = (str(revenue), str(cost), str(revenue - cost))
                same_period = [v for (kind, day, _), records in candidates[ticker].items()
                               if kind == basis and day == period for v in records]
                same_value = [v for v in same_period if (v["revenue"], v["cor"], v["gp"]) == quarter]
                matched_vendor.append(same_value)
                if comparative_accession in references:
                    references = (*references, latest_accession)
                if checked_scope:
                    reference_periods = {filings[ref][1] for ref in references}
                    references = (*references, *(a for a, period in checked_scope.items() if period in reference_periods))
                evidence_row = dict(ticker=ticker, security_id=row["security_id"], period=period,
                                       period_start=start, revenue_usd=revenue,
                                       component_labels="|".join(labels[1:]), component_usd="|".join(map(str, components)),
                                       cost_usd=cost, gross_profit_usd=revenue - cost,
                                       accessions="|".join(references),
                                       vendor_gross_profit="|".join(sorted({x["gp"] for x in same_period})))
                if annual_issuers:
                    evidence_row.update(period_basis=basis, matches_vendor_period=bool(same_value))
                else:
                    evidence_row["matches_vendor_quarter"] = bool(same_value)
                    # Keep the established column ordering for earlier evidence files.
                    evidence_row["vendor_gross_profit"] = evidence_row.pop("vendor_gross_profit")
                per_issuer.append(evidence_row)
            indexed_assets = {v for start, v in facts_by_filing(facts, cik, filings)[latest_accession]["Assets"]
                              if start is None and v > 0}
            asset_values = indexed_assets or primary_assets
            if (len(asset_values) != 1 or next(iter(asset_values)) <= 0
                    or (indexed_assets and primary_assets and indexed_assets != primary_assets)):
                raise ValueError(f"Missing or conflicting consolidated assets for {ticker}")
            assets, = asset_values
            ratio = sum(item["gross_profit_usd"] for item in per_issuer) / assets
            candidate = control[(row["month"], row["security_id"])]["vendor_ratio_candidate"]
            candidate_source = "BOUND_NOVEMBER_CONTROL"
            if (not candidate and (checked_scope or not indexed_assets) and all(matched_vendor)
                    and {Fraction(v["assets"]) for v in matched_vendor[-1]} == {assets}
                    and all(Fraction(v["fxusd"]) == 1 for group in matched_vendor for v in group)):
                gross = sum(Fraction(group[0]["gp"]) for group in matched_vendor)
                candidate = str(gross / assets)
                candidate_source = ("REVIEWED_AMENDMENTS_AND_INDEPENDENT_VENDOR_QUARTERS" if checked_scope
                                    else "CONSOLIDATED_BALANCE_SHEET_AND_INDEPENDENT_VENDOR_QUARTERS")
            admitted = bool(candidate) and ratio == Fraction(candidate) and all(matched_vendor)
            for item in per_issuer:
                item.update(public_assets_usd=assets, public_ratio=ratio, vendor_ratio=candidate, admitted=admitted)
                if amendment_scopes:
                    item["vendor_ratio_source"] = candidate_source if candidate else ""
                evidence.append(item)
            if admitted:
                refs = sorted({a for _, _, rr in values for a in rr})
                day = max(date.fromisoformat(filings[a][2]) for a in refs)
                ready = datetime.combine(day + timedelta(days=1), time.min, NY)
                if ready > cutoff:
                    raise ValueError(f"Information was not ready before the input cutoff: {ticker}")
                row.update(fiscal_ratio=str(ratio), gp_at_archive=float(ratio), gp_actual_available_utc="",
                           gp_archive_assumed_utc=ready.isoformat(), gp_clock_status="SEC_MATCHED_CONSOLIDATED_COSTS_TRIAL",
                           fiscal_status="PUBLIC_CONSOLIDATED_COSTS_RECONSTRUCTED", gp_version="|".join(refs),
                           gp_report_periods="|".join(f"{filings[a][0]}:{filings[a][1]}" for a in refs),
                           sec_accessions="|".join(refs), sec_filing_date_bound=day.isoformat(),
                           sec_actual_acceptance_latest_utc=max(filings[a][3] for a in refs).isoformat(),
                           ready_both_with_sec=True)
                added.append(ticker)
    scoreable = sum(bool(r["momentum"] and r["gp_at_archive"]) for r in rows)
    if scoreable != original["input_sec_ratio_and_momentum"] + len(added):
        raise ValueError("Coverage changed beyond the admitted tickers")
    with TemporaryDirectory(prefix=".consolidated-costs-", dir=OUT) as temp:
        stage = Path(temp)
        output = stage / evidence_path.name
        panel = stage / panel_path.name
        manifest = panel.with_suffix(".json")
        write_csv(output, evidence)
        write_csv(panel, rows)
        source_receipt = (sha(receipts[0]) if len(receipts) == 1
                          else {p.parent.name: sha(p) for p in receipts})
        manifest.write_text(json.dumps({
            **original, "history_csv_sha256": sha(panel), "input_sec_ratio_and_momentum": scoreable,
            "input_fiscal_statuses": dict(Counter(r["fiscal_status"] for r in rows)),
            f"{receipt_prefix}_evidence_sha256": sha(output),
            f"{receipt_prefix.removesuffix('_costs')}_originals_sha256": source_receipt,
            f"{receipt_prefix}_admitted": added, "historical_delivery_verified": False,
        }, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        for file in (output, panel, manifest):
            file.replace(OUT / file.name)
    print(json.dumps({"admitted": added, "scoreable": scoreable}, ensure_ascii=False))


def main():
    run_batch(OUT / "2026-11-季度财报对齐出榜输入.csv", OUT / "2026-11合并报表成本原报", COMPONENTS,
              OUT / "2026-11-合并报表成本出榜输入.csv", OUT / "2026-11合并报表成本逐股核对.csv",
              "consolidated_costs")


if __name__ == "__main__":
    main()
