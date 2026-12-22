"""Reconcile the November feature panel with archived public filings and vendor data."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow.parquet as pq

from cumulative_fiscal import all_period_facts, check_prior_vintage, reconstruct
from custom_gross_audit import CUSTOM_LINES, PAIRED_COST_LABELS, SEPARATE_DA_COST_TAG
from fiscal_clock import NY, anchor, sec_filings
from fsds_coverage import OUT, POLICY, RAW, RULE_FILE, load_statements, ratio, require_external_output
from history import INPUTS, sha, write_csv
from vendor_filing_bridge import SOURCE, issuer_candidate, number


def vendor_index(tickers, last_filing_day):
    fields = ["ticker", "dimension", "date", "reportperiod", "fiscalperiod", "lastupdated",
              "fxusd", "assets", "gp", "revenue", "cor"]
    rows = pq.read_table(SOURCE, columns=fields, filters=[
        ("ticker", "in", sorted(tickers)), ("dimension", "in", ["ARQ", "ARY"]),
        ("date", ">=", "2024-01-01"), ("date", "<", last_filing_day),
    ]).to_pylist()
    indexed = defaultdict(lambda: defaultdict(list))
    for row in rows:
        indexed[row["ticker"]][(row["dimension"], row["reportperiod"], row["date"])].append(row)
    return indexed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notes-directory", type=Path)
    args = parser.parse_args()
    require_external_output(OUT)
    panel = OUT / "2026-11-SEC逐股出榜输入.csv"
    manifest = json.loads(panel.with_suffix(".json").read_text())
    with panel.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if (sha(panel) != manifest["history_csv_sha256"] or sha(RULE_FILE) != manifest["frozen_rule_sha256"]
            or len(rows) != 400 or len({row["security_id"] for row in rows}) != 400
            or {row["month"] for row in rows} != {"2026-11"}
            or len({row["cutoff_utc"] for row in rows}) != 1):
        raise ValueError("November feature panel no longer matches the frozen rule and cohort")
    members = {row["security_id"] for row in rows}
    with open(INPUTS["datasets"]["security_master"], newline="") as stream:
        master = {row["security_id"]: row for row in csv.DictReader(stream)
                  if row["security_id"] in members}

    groups = defaultdict(list)
    for row in rows:
        groups[row["issuer_cik_candidate"]].append(row)
    cutoff = datetime.fromisoformat(rows[0]["cutoff_utc"])
    cutoff_day = cutoff.astimezone(NY).date().isoformat()
    by_cik, wanted = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for cik in sorted(groups):
            try:
                filings = sec_filings(book, cik.zfill(10), "2024", "2026") if cik.isdigit() and int(cik) else {}
            except KeyError:
                filings = {}
            by_cik[cik] = filings
            wanted.update({a: (cik, f[0], f[1]) for a, f in filings.items()
                           if f[3] <= cutoff and f[1] <= rows[0]["month_end"]})
    paths = sorted(path for path in (RAW / "fsds").glob("202[4-6]q?.zip") if path.stem <= "2026q3")
    monthly = {}
    variant = ""
    if args.notes_directory is not None:
        require_external_output(args.notes_directory)
        notes = json.loads((args.notes_directory / "RECEIPT.json").read_text())
        expected = {"2026_10_notes.zip", "2026_11_notes.zip"}
        if notes["status"] != "ARCHIVED_SEC_SOURCE" or {entry["file"] for entry in notes["files"]} != expected:
            raise ValueError("Expected the matched SEC October and November source receipts")
        for entry in notes["files"]:
            path = args.notes_directory / entry["file"]
            if path.stat().st_size != entry["bytes"] or sha(path) != entry["sha256"]:
                raise ValueError(f"Wrong archived SEC download: {path.name}")
            paths.append(path)
            monthly[path.name] = entry["sha256"]
        variant = "含10至11月附注"
    statements, statement_shas = load_statements(
        paths, wanted, custom_line_kinds=CUSTOM_LINES, extra_cost_tags=(SEPARATE_DA_COST_TAG,),
        paired_cost_labels=PAIRED_COST_LABELS,
    )
    vendor = vendor_index({row["ticker"] for row in master.values()}, cutoff_day)
    result, counts = [], Counter()
    with ZipFile(RAW / "companyfacts.zip") as book:
        for cik, group in sorted(groups.items()):
            filings = by_cik[cik]
            try:
                facts = all_period_facts(book, cik.zfill(10), filings) if filings else {}
            except KeyError:
                facts = {}
            for row in group:
                latest, same_day = anchor(filings, cutoff, row["month_end"])
                baseline = number(row["fiscal_ratio"])
                face_status, face_refs, face = ratio(latest, same_day, statements, filings)
                ytd_status, ytd, ytd_refs = reconstruct(latest, same_day, facts)
                prior_status, _ = check_prior_vintage(ytd, ytd_refs, latest, facts)
                agreed_ytd = ytd if prior_status == "COMPARATIVE_AGREES_WITH_PRIOR_QUARTER" else None
                meta = master.get(row["security_id"])
                status, candidate, refs = issuer_candidate(
                    row, meta, vendor[meta["ticker"]] if meta else {}, filings
                )
                public_values = {value for value in (baseline, face, agreed_ytd) if value is not None}
                conflict = len(public_values) > 1
                public = next(iter(public_values)) if len(public_values) == 1 else None
                momentum = bool(row["momentum"])
                new_public = momentum and baseline is None and public is not None
                vendor_only = momentum and not conflict and public is None and candidate is not None
                counts["baseline_both"] += momentum and baseline is not None
                counts["public_without_conflicts"] += momentum and public is not None
                counts["new_public_values"] += new_public
                counts["public_conflicts"] += momentum and conflict
                counts["vendor_only_leads"] += vendor_only
                counts["vendor_only_pre_cutoff_update_dates"] += vendor_only and bool(refs) and all(
                    update and update < cutoff_day for _, _, _, update in refs
                )
                counts["vendor_numeric_conflicts"] += momentum and public is not None and (
                    candidate is not None and candidate != public
                )
                result.append({
                    "month": row["month"], "security_id": row["security_id"], "ticker": row["ticker"],
                    "cutoff_utc": row["cutoff_utc"], "issuer_cik_candidate": cik, "momentum_present": momentum,
                    "point_in_time_vendor_delivery_verified": False,
                    "original_fiscal_status": row["fiscal_status"], "companyfacts_ratio": baseline,
                    "face_statement_status": face_status, "face_ratio": face,
                    "face_accessions": "|".join(face_refs), "paired_ytd_status": ytd_status,
                    "paired_ytd_ratio": ytd, "paired_ytd_accessions": "|".join(ytd_refs[:2]),
                    "comparative_check": prior_status, "public_conflict": conflict, "public_ratio": public,
                    "new_public_numeric_evidence": new_public, "vendor_status": status,
                    "vendor_ratio_candidate": candidate, "vendor_only_lead": vendor_only,
                    "vendor_bound_accessions": "|".join(a for a, _, _, _ in refs),
                    "vendor_update_dates": "|".join(u or "" for _, _, _, u in refs),
                })
    minimum = math.ceil(len(rows) * POLICY["minimum_scoreable_fraction"])
    if counts["baseline_both"] != manifest["input_sec_ratio_and_momentum"]:
        raise ValueError("November baseline coverage changed")
    receipt = {
        "rows": len(result), "input_sha256": sha(panel), "rule_sha256": sha(RULE_FILE),
        "outcomes_read": False, "vendor_delivery_verified": False, "source_statement_shas": statement_shas,
        "vendor_archive_sha256": sha(SOURCE), "minimum_scoreable": minimum,
        "counts": dict(counts), "short_of_public_arithmetic_gate": max(0, minimum - counts["public_without_conflicts"]),
        "monthly_sec_notes_shas": monthly,
        "scope": "Candidate issuer links, public numeric reconciliation, and leads only. Vendor record update dates "
                 "do not prove historical receipt.",
    }
    with TemporaryDirectory(prefix=".november-fiscal-", dir=OUT) as temp:
        data = Path(temp) / f"2026-11毛利补证{variant}逐股.csv"
        report = Path(temp) / f"2026-11毛利补证{variant}覆盖.json"
        write_csv(data, sorted(result, key=lambda row: row["security_id"]))
        receipt["evidence_sha256"] = sha(data)
        report.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        data.replace(OUT / data.name)
        report.replace(OUT / report.name)
    print(json.dumps({k: v for k, v in receipt.items() if k != "source_statement_shas"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
