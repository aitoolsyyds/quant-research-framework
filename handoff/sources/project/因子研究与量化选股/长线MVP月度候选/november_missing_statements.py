"""Locate the filing and primary-statement row behind each unresolved November input."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from custom_gross_audit import CUSTOM_LINES, PAIRED_COST_LABELS, SEPARATE_DA_COST_TAG, bound_rows
from face_field_audit import normal
from fiscal_clock import anchor, sec_filings
from fsds_coverage import OUT, RAW, RULE_FILE, gross, load_statements, records, require_external_output, standalone
from history import sha, write_csv
from research import read_rows


def presentation_lines(paths, wanted):
    result = defaultdict(set)
    for path in paths:
        with ZipFile(path) as book:
            filename = "pre.tsv" if "pre.tsv" in book.namelist() else "pre.txt"
            for row in records(book, filename):
                if row["adsh"] not in wanted or row["stmt"] not in {"IS", "BS"} or row["inpth"] != "0":
                    continue
                label = normal(row["plabel"])
                words = {"gross", "revenue", "sales", "cost", "costs", "depreciation", "depletion",
                         "amortization", "expense", "expenses", "assets"}
                if set(label.split()) & words:
                    result[row["adsh"]].add((row["stmt"], row["tag"], label))
    return result


def required_periods(row, latest, same_day, statements):
    if not latest:
        return [("", "", "NO_TIMELY_FILING")]
    dates = sorted(latest)
    end = dates[-1]
    accession, filing = latest[end]
    if any(record[1] >= end for _, record in same_day):
        return [(end, accession, "SAME_DAY_FILING_UNVERIFIED")]
    if row["fiscal_status"] == "PUBLIC_FISCAL_NUMERIC_CONFLICT":
        return [(end, accession, "PUBLIC_NUMERIC_CONFLICT_RETAINED")]
    if accession not in statements:
        return [(end, accession, "LATEST_FILING_MISSING_FROM_STATEMENT_ARCHIVE")]
    assets = statements[accession][2].get(("assets", 0), set())
    reasons = []
    if len(assets) != 1 or next(iter(assets)) <= 0:
        reasons.append((end, accession, "UNIQUE_POSITIVE_ASSET_AMOUNT_UNAVAILABLE"))
    if filing[0].removesuffix("/A") == "10-K":
        if gross(statements[accession], 4) is None:
            reasons.append((end, accession, "ANNUAL_GROSS_PROFIT_UNAVAILABLE"))
    elif len(dates) < 4:
        reasons.append((end, accession, "FEWER_THAN_FOUR_REPORTED_QUARTERS"))
    else:
        for period in dates[-4:]:
            original = latest[period][0]
            if original not in statements:
                reasons.append((period, original, "QUARTER_FILING_MISSING_FROM_STATEMENT_ARCHIVE"))
            elif standalone(period, latest, statements)[0] is None:
                reasons.append((period, original, "QUARTER_GROSS_PROFIT_UNAVAILABLE"))
    return reasons or [(end, accession, "FISCAL_PERIODS_OR_ALTERNATIVE_FORMULA_NEED_REVIEW")]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--after-amendments", action="store_true")
    args = parser.parse_args()
    require_external_output(OUT)
    panel = OUT / ("2026-11-核对剩余修订出榜输入.csv" if args.after_amendments
                   else "2026-11-原报补证出榜输入.csv")
    variant = "核对修订后" if args.after_amendments else ""
    manifest = json.loads(panel.with_suffix(".json").read_text())
    stem = "2026-11毛利补证含10至11月附注"
    indexed, base = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    rows = read_rows(panel)
    if (manifest["history_csv_sha256"] != sha(panel) or sha(RULE_FILE) != manifest["frozen_rule_sha256"]
            or base["evidence_sha256"] != manifest["november_fiscal_evidence_sha256"]
            or base["outcomes_read"] is not False or manifest["outcomes_read"] is not False
            or len(rows) != 400 or len(indexed) != 400
            or {(row["month"], row["security_id"]) for row in rows} != indexed.keys()):
        raise ValueError("The diagnosed shortage is not bound to the accepted November trial input")
    missing = [row for row in rows if row["momentum"] and not row["gp_at_archive"]]
    reviewed = {}
    if args.after_amendments:
        from november_amendment_trial import checked_amendments

        _, _, reviewed = checked_amendments(OUT / "2026-11剩余SEC修订原件")
        amendment_path = OUT / "2026-11剩余SEC修订逐份复算.csv"
        if sha(amendment_path) != manifest["supplemental_amendment_evidence_sha256"]:
            raise ValueError("The latest trial does not bind the reviewed amendment decisions")
        conflicts = {r["ticker"] for r in read_rows(amendment_path)
                     if r["numeric_state"] == "ORIGINAL_SOURCE_CONFLICT"}
        missing = [{**row, "fiscal_status": "PUBLIC_FISCAL_NUMERIC_CONFLICT"}
                   if row["ticker"] in conflicts else row for row in missing]
    wanted, issuer = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for row in missing:
            cik = row["issuer_cik_candidate"]
            if cik not in issuer:
                try:
                    filings = sec_filings(book, cik.zfill(10), "2024", "2026") if cik.isdigit() and int(cik) else {}
                except KeyError:
                    filings = {}
                issuer[cik] = filings
            filings = {a: f for a, f in issuer[cik].items() if a not in reviewed.get(row["ticker"], ())}
            latest, _ = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
            wanted.update({acc: (cik, record[0], period) for period, (acc, record) in latest.items()})
    archive = OUT / "SEC原报附注补档-2026年10至11月"
    paths = [RAW / "fsds" / name for name in base["source_statement_shas"] if "_notes" not in name]
    paths.extend(archive / name for name in base["monthly_sec_notes_shas"])
    statements, digests = load_statements(
        paths, wanted, custom_line_kinds=CUSTOM_LINES, extra_cost_tags=(SEPARATE_DA_COST_TAG,),
        paired_cost_labels=PAIRED_COST_LABELS,
    )
    if any(base["source_statement_shas"].get(name) != value for name, value in digests.items()):
        raise ValueError("Diagnosed filings differ from the bound source archives")
    failures = []
    for row in missing:
        filings = {a: f for a, f in issuer[row["issuer_cik_candidate"]].items()
                   if a not in reviewed.get(row["ticker"], ())}
        latest, same_day = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
        details = required_periods(row, latest, same_day, statements)
        for period, accession, reason in details:
            failures.append((row, filings.get(accession), period, accession, reason))
    lines = presentation_lines(paths, {accession for _, _, _, accession, _ in failures if accession})

    output = []
    types = Counter()
    names = defaultdict(set)
    for row, filing, period, accession, why in failures:
        labels = lines[accession]
        income = {(tag, label) for statement, tag, label in labels if statement == "IS"}
        gross_labels = sorted(label for _, label in income if "gross" in label.split())
        cost_labels = sorted(label for _, label in income if {"cost", "costs"} & set(label.split()))
        last = indexed[(row["month"], row["security_id"])]
        types[why] += 1
        names[why].add(row["security_id"])
        output.append({
            "month": row["month"], "security_id": row["security_id"], "ticker": row["ticker"],
            "issuer_cik_candidate": row["issuer_cik_candidate"], "cutoff_utc": row["cutoff_utc"],
            "report_period": period, "accession": accession, "filing_date": filing[2] if filing else None,
            "accepted_utc": filing[3].isoformat() if filing else None, "reason": why,
            "has_vendor_candidate": last["vendor_only_lead"], "gross_like_labels": "|".join(gross_labels),
            "cost_like_labels": "|".join(cost_labels),
            "original_statement_labels": "|".join(f"{stmt}:{tag}:{label}" for stmt, tag, label in sorted(labels)),
        })
    report = {
        "missing_with_momentum": len(missing), "filing_checks": len(output),
        "securities_by_reason": {key: len(value) for key, value in names.items()},
        "filing_checks_by_reason": dict(types), "input_sha256": sha(panel),
        "frozen_rule_sha256": sha(RULE_FILE), "source_statement_evidence_sha256": base["evidence_sha256"],
        "outcomes_read": False, "trial_inputs_changed": False,
    }
    with TemporaryDirectory(prefix=".november-statement-gaps-", dir=OUT) as temp:
        path = Path(temp) / f"2026-11毛利缺口{variant}按原报定位.csv"
        summary = path.with_suffix(".json")
        write_csv(path, output)
        report["evidence_sha256"] = sha(path)
        summary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        path.replace(OUT / path.name)
        summary.replace(OUT / summary.name)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
