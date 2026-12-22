"""Check whether locally archived as-reported ratios can be bound to public filings."""

from collections import Counter, defaultdict
import csv
from datetime import date, datetime
from fractions import Fraction
import json
import math
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow.parquet as pq

from fiscal_clock import anchor
from fsds_coverage import coverage_bounds, read_input
from history import INPUTS, PROJECT, sha, write_csv
from pilot_checks import RAW, sec_filings
from research import OUT, POLICY, RULE_FILE

sys.path.insert(0, str(PROJECT / "tools"))
from quant_results_volume import require_external_output

SOURCE = RAW.parents[1] / "Sharadar全历史_2026-12-01/clean/fundamentals.parquet"


def number(value):
    try:
        return Fraction(value)
    except (ValueError, TypeError, ZeroDivisionError):
        return None


def arithmetic(block):
    """Annual direct gross profit or the same four revenue-minus-cost fields."""
    assets = number(block[-1]["assets"])
    if not assets or assets <= 0:
        return None
    if len(block) == 1 and block[0]["dimension"] == "ARY":
        raw = number(block[0]["gp"])
        if raw is not None and raw != 0 and number(block[0]["cor"]) not in (None, 0):
            return raw / assets
    values = []
    for row in block:
        revenue, cost = number(row["revenue"]), number(row["cor"])
        # The vendor documents zero imputation for omitted income lines.
        if revenue is None or revenue == 0 or cost is None or cost == 0:
            return None
        values.append(revenue - cost)
    return sum(values) / assets


def exact_version(period, accession, filing, indexed, dimension):
    form, _, filed, _ = filing
    if form.endswith("/A"):
        return None
    candidate = indexed.get((dimension, period, filed), ())
    if len(candidate) != 1 or not accession:
        return None
    row = candidate[0]
    if number(row["fxusd"]) != 1:
        return None
    yr_quarter = re.fullmatch(r"(\d{4})-Q([1-4])", row["fiscalperiod"])
    if dimension == "ARQ" and not yr_quarter:
        return None
    return row


def issuer_candidate(row, meta, indexed, filings):
    if not meta or (meta["ticker"] != row["ticker"] or meta["currency"] != "USD"
                    or meta["current_company_cik_candidate"] != row["issuer_cik_candidate"]):
        return "NATIVE_ID_OR_USD_BRIDGE_UNVERIFIED", None, ()
    cutoff = datetime.fromisoformat(row["cutoff_utc"])
    latest, same_day = anchor(filings, cutoff, row["month_end"])
    if not latest:
        return "NO_PRE_CUTOFF_REGULAR_FILING", None, ()
    periods = sorted(latest)
    end = periods[-1]
    annual = latest[end][1][0].removesuffix("/A") == "10-K"
    selected = periods[-1:] if annual else periods[-4:]
    dimension = "ARY" if annual else "ARQ"
    if not annual and (len(selected) != 4 or any(not 70 <= (date.fromisoformat(b) - date.fromisoformat(a)).days <= 112
                                                 for a, b in zip(selected[:-1], selected[1:], strict=True))):
        return "NO_FOUR_CONTIGUOUS_REPORT_PERIODS", None, ()
    if any(f[1] >= end or f[1] in selected for _, f in same_day):
        return "SAME_DAY_VERSION_CANNOT_BE_CERTIFIED", None, ()
    block = []
    keys = []
    for p in selected:
        accession, filing = latest[p]
        match = exact_version(p, accession, filing, indexed, dimension)
        if match is None:
            return "NO_UNIQUE_AS_REPORTED_ROW_AT_SEC_DATE", None, ()
        keys.append((accession, filing[2], filing[3].isoformat(), match["lastupdated"]))
        block.append(match)
    if not annual:
        fyq = [int(r["fiscalperiod"][:4]) * 4 + int(r["fiscalperiod"][-1]) for r in block]
        if fyq != list(range(fyq[0], fyq[0] + 4)):
            return "VENDOR_QUARTERS_NOT_CONTIGUOUS", None, ()
    value = arithmetic(block)
    if value is None:
        return "ZERO_IMPUTATION_OR_NUMERIC_GAP", None, tuple(keys)
    return "VENDOR_RATIO_BOUND_TO_PUBLIC_FILING_CANDIDATE", value, tuple(keys)


def main():
    require_external_output(OUT)
    inputs, baseline_sha = read_input(2026)
    face = OUT / "2026独立期-SEC主表补证.csv"
    receipt = json.loads((OUT / "2026独立期-SEC主表覆盖.json").read_text())
    if receipt["prior_input_sha256"] != baseline_sha or sha(face) != receipt["evidence_sha256"]:
        raise ValueError("SEC input binding differs")
    with face.open(encoding="utf-8-sig", newline="") as stream:
        public = {(r["month"], r["security_id"]): r for r in csv.DictReader(stream)}
    sids = {row["security_id"] for row in inputs}
    with open(INPUTS["datasets"]["security_master"], newline="") as stream:
        master = {r["security_id"]: r for r in csv.DictReader(stream) if r["security_id"] in sids}
    cols = ["ticker", "dimension", "date", "reportperiod", "fiscalperiod", "lastupdated",
            "fxusd", "assets", "gp", "revenue", "cor"]
    records = pq.read_table(SOURCE, columns=cols, filters=[("ticker", "in", sorted({m["ticker"] for m in master.values()})),
                                                            ("dimension", "in", ["ARY", "ARQ"]),
                                                            ("date", ">=", "2024-01-01"),
                                                            ("date", "<", "2026-10-02")]).to_pylist()
    indexed = defaultdict(lambda: defaultdict(list))
    for row in records:
        indexed[row["ticker"]][(row["dimension"], row["reportperiod"], row["date"])].append(row)
    groups = defaultdict(list)
    for row in inputs:
        groups[row["issuer_cik_candidate"]].append(row)
    out, months, statuses = [], defaultdict(Counter), Counter()
    with ZipFile(RAW / "submissions.zip") as book:
        for cik, batch in sorted(groups.items()):
            filings = {}
            if cik.isdigit() and int(cik):
                try:
                    filings = sec_filings(book, cik.zfill(10), "2024", "2026")
                except KeyError:
                    pass
            for row in batch:
                key = (row["month"], row["security_id"])
                baseline = public[key]
                public_conflict = baseline["cross_source_conflict"] == "True"
                confirmed = number(baseline["companyfacts_ratio"]) if not public_conflict else None
                if confirmed is None and not public_conflict:
                    confirmed = number(baseline["fsds_ratio"])
                meta = master.get(row["security_id"])
                status, candidate, refs = issuer_candidate(row, meta, indexed[meta["ticker"]] if meta else {}, filings)
                momentum = bool(row["momentum"])
                disagree = confirmed is not None and candidate is not None and confirmed != candidate
                m = months[row["month"]]
                m["roster"] += 1
                m["confirmed_public_both"] += momentum and confirmed is not None
                m["archive_disagrees_with_public"] += momentum and disagree
                m["extra_candidate_both"] += momentum and not public_conflict and confirmed is None and candidate is not None
                m["public_or_vendor_possible_both"] += momentum and not public_conflict and (
                    confirmed is not None or candidate is not None) and not disagree
                statuses[status] += 1
                out.append({"month": key[0], "security_id": key[1], "ticker": row["ticker"],
                            "cutoff_utc": row["cutoff_utc"], "momentum_present": momentum,
                            "issuer_cik_candidate": cik, "official_ratio": confirmed,
                            "public_sources_conflict": public_conflict, "archive_status": status,
                            "archive_ratio_candidate": candidate, "disagrees_with_public": disagree,
                            "original_accessions": "|".join(a for a, _, _, _ in refs),
                            "filing_days": "|".join(d for _, d, _, _ in refs),
                            "actual_acceptance_times": "|".join(s for _, _, s, _ in refs),
                            "vendor_lastupdated": "|".join(s or "" for _, _, _, s in refs)})
    out.sort(key=lambda r: (r["month"], r["security_id"]))
    if len(out) != len(public) or len(out) != 3600:
        raise ValueError("Unexpected independent window shape")
    for counts in months.values():
        counts["missing_to_public_gate"] = max(
            0, math.ceil(POLICY["minimum_scoreable_fraction"] * counts["roster"]) - counts["confirmed_public_both"]
        )
    result = {
        "rows": len(out), "unchanged_rule": sha(RULE_FILE), "has_opened_2026_returns": False,
        "prior_feature_sha256": baseline_sha, "prior_public_evidence_sha256": receipt["evidence_sha256"],
        "vendor_snapshot_sha256": sha(SOURCE), "assumptions": "Same-day filings excluded. Candidate issuer CIK is not historical class proof. Matching SEC dates does not verify vendor delivery or original arithmetic.",
        "confirmed_public_both": coverage_bounds(months, "confirmed_public_both"),
        "candidate_upper_coverage_without_known_conflicts": coverage_bounds(months, "public_or_vendor_possible_both"),
        "totals": dict(sum(months.values(), Counter())), "candidate_statuses": dict(statuses),
        "months": {k: dict(v) for k, v in sorted(months.items())}, "same_coverage_threshold": POLICY["minimum_scoreable_fraction"],
    }
    with TemporaryDirectory(prefix=".vendor-filing-", dir=OUT) as temp:
        evidence = Path(temp) / "2026原报与SEC申报逐股对照.csv"
        report = Path(temp) / "2026原报与SEC申报覆盖.json"
        write_csv(evidence, out)
        result["evidence_sha256"] = sha(evidence)
        report.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        evidence.replace(OUT / evidence.name)
        report.replace(OUT / report.name)
    print(json.dumps({k: v for k, v in result.items() if k not in {"months", "assumptions"}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
