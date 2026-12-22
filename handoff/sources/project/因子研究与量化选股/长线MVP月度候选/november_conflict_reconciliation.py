"""Trace November public gross-profit differences back to the original periods."""

from datetime import date, datetime, timedelta
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from cumulative_fiscal import all_period_facts, reconstruct
from custom_gross_audit import CUSTOM_LINES, PAIRED_COST_LABELS, SEPARATE_DA_COST_TAG, bound_rows
from fiscal_clock import anchor, facts_by_filing, gross_profit, quarter_value
from fsds_coverage import OUT, RAW, RULE_FILE, load_statements, ratio, require_external_output, sec_filings, standalone
from history import sha, write_csv


def same_span(values, start, end):
    day = date.fromisoformat(end)
    duration = (day - date.fromisoformat(start)).days + 1
    value = gross_profit(values, day, duration, duration)
    if value is None or value[0] != start:
        raise ValueError(f"Cannot reproduce the reported gross-profit span {start} to {end}")
    return value[1]


def reconcile(row, filings, standalone_facts, period_facts, face_statements):
    cutoff = datetime.fromisoformat(row["cutoff_utc"])
    latest, same_day = anchor(filings, cutoff, "2026-11-30")
    periods = sorted(latest)[-4:]
    end = periods[-1]
    current_accession = latest[end][0]
    quarters = {p: quarter_value(date.fromisoformat(p), latest, standalone_facts) for p in periods}
    if any(q is None for q in quarters.values()):
        raise ValueError(f"Incomplete standalone quarters for {row['ticker']}")
    for older, newer in zip(periods[:-1], periods[1:], strict=True):
        if date.fromisoformat(quarters[newer][0]) != date.fromisoformat(older) + timedelta(days=1):
            raise ValueError(f"Non-contiguous standalone quarters for {row['ticker']}")
    assets, = {n for start, n in standalone_facts[current_accession]["Assets"] if start is None and n > 0}
    numerator = sum(q[1] for q in quarters.values())
    public_ratio = Fraction(row["companyfacts_ratio"])
    if public_ratio != numerator / assets:
        raise ValueError(f"Standalone numerator does not reproduce the original ratio for {row['ticker']}")

    status, ytd, references = reconstruct(latest, same_day, period_facts)
    if status != "RECONSTRUCTED_PAIRED_YTD" or ytd != Fraction(row["paired_ytd_ratio"]):
        raise ValueError(f"Cannot reproduce cumulative comparison for {row['ticker']}")
    current, annual, annual_end, prior_end, current_start, prior_start = references
    annual_day = date.fromisoformat(annual_end)
    annual_fact = gross_profit(period_facts[annual][annual_end], annual_day, 345, 390)
    if annual_fact is None:
        raise ValueError(f"Cannot reproduce the annual numerator for {row['ticker']}")
    annual_total = annual_fact[1]
    prior_ytd = same_span(period_facts[current][prior_end], prior_start, prior_end)
    current_ytd = same_span(period_facts[current][end], current_start, end)
    prior_year_carry = sum(q[1] for p, q in quarters.items() if p < current_start)
    if annual_end not in quarters or prior_year_carry != annual_total - prior_ytd:
        raise ValueError(f"Annual carry does not reproduce the prior-year quarters for {row['ticker']}")
    current_quarters = sum(q[1] for p, q in quarters.items() if p >= current_start)
    residual = current_ytd - current_quarters
    if (ytd - public_ratio) * assets != residual:
        raise ValueError(f"Reported cumulative gap does not explain the ratio difference for {row['ticker']}")

    face_ratio = Fraction(row["face_ratio"])
    quarter_deltas = {}
    if face_ratio != public_ratio:
        _, _, recalculated = ratio(latest, same_day, face_statements, filings)
        if recalculated != face_ratio or face_statements[current_accession][2].get(("assets", 0)) != {assets}:
            raise ValueError(f"Cannot compare the two primary-statement numerators for {row['ticker']}")
        for period, q in quarters.items():
            value, _ = standalone(period, latest, face_statements)
            quarter_deltas[period] = value - q[1]
        if sum(quarter_deltas.values()) != (face_ratio - public_ratio) * assets:
            raise ValueError(f"Unexplained primary-statement difference for {row['ticker']}")
    resolution = "STANDALONE_QUARTERS_AGREE_CUMULATIVE_TOTAL_DIFFERS" if not quarter_deltas else (
        "PRIMARY_STATEMENT_COMPONENT_DIFFERENCE_RETAINED"
    )
    return {
        "security_id": row["security_id"], "ticker": row["ticker"], "cutoff_utc": cutoff.isoformat(),
        "quarter_end_dates": "|".join(periods), "asset_amount_usd": assets,
        "four_quarters_gross_profit_usd": numerator, "reported_current_ytd_usd": current_ytd,
        "sum_of_current_standalone_quarters_usd": current_quarters, "reported_prior_ytd_usd": prior_ytd,
        "previous_annual_usd": annual_total, "cumulative_excess_usd": residual,
        "face_statement_gross_profit_usd": face_ratio * assets,
        "face_minus_companyfacts_usd": (face_ratio - public_ratio) * assets,
        "face_minus_companyfacts_by_quarter_usd": "|".join(
            f"{period}={amount}" for period, amount in quarter_deltas.items()
        ),
        "four_quarters_ratio": public_ratio, "cumulative_ratio": ytd, "face_ratio": face_ratio,
        "vendor_exactly_matches_four_quarters": row["vendor_ratio_candidate"] == str(public_ratio),
        "quarter_accessions": "|".join(dict.fromkeys(a for q in quarters.values() for a in q[2])),
        "cumulative_q_accession": current, "annual_accession": annual,
        "resolution": resolution,
    }


def main():
    require_external_output(OUT)
    stem = "2026-11毛利补证含10至11月附注"
    index, source = bound_rows((f"{stem}逐股", f"{stem}覆盖"), "evidence_sha256")
    if source["rule_sha256"] != sha(RULE_FILE) or source["outcomes_read"] is not False:
        raise ValueError("The November audit no longer matches the frozen rule and unopened outcomes")
    rows = [row for row in index.values()
            if row["public_conflict"] == "True" and row["momentum_present"] == "True"]
    if len(rows) != source["counts"]["public_conflicts"]:
        raise ValueError("The public conflict count differs from the archived November audit")
    wanted, filings = {}, {}
    with ZipFile(RAW / "submissions.zip") as book:
        for row in rows:
            cik = row["issuer_cik_candidate"].zfill(10)
            records = sec_filings(book, cik, "2024", "2026")
            filings[cik] = records
            if row["face_ratio"] != row["companyfacts_ratio"]:
                for accession in row["face_accessions"].split("|"):
                    record = records[accession]
                    wanted[accession] = (cik, record[0], record[1])
    archive = OUT / "SEC原报附注补档-2026年10至11月"
    paths = [RAW / "fsds" / name for name in source["source_statement_shas"] if "_notes" not in name]
    paths.extend(archive / name for name in source["monthly_sec_notes_shas"])
    statements, digests = load_statements(
        paths, wanted, custom_line_kinds=CUSTOM_LINES,
        extra_cost_tags=(SEPARATE_DA_COST_TAG,), paired_cost_labels=PAIRED_COST_LABELS,
    )
    if any(source["source_statement_shas"].get(name) != digest for name, digest in digests.items()):
        raise ValueError("The original statement archives changed")

    result = []
    with ZipFile(RAW / "companyfacts.zip") as book:
        for row in rows:
            cik = row["issuer_cik_candidate"].zfill(10)
            records = filings[cik]
            result.append(reconcile(row, records, facts_by_filing(book, cik, records),
                                    all_period_facts(book, cik, records), statements))
    agreement = sum(row["resolution"] == "STANDALONE_QUARTERS_AGREE_CUMULATIVE_TOTAL_DIFFERS"
                    for row in result)
    receipt = {
        "rows": len(result), "standalone_source_agreement": agreement,
        "remaining_primary_statement_conflicts": len(result) - agreement,
        "source_evidence_sha256": source["evidence_sha256"], "frozen_rule_sha256": sha(RULE_FILE),
        "outcomes_read": False, "original_trial_inputs_changed": False,
    }
    with TemporaryDirectory(prefix=".november-conflict-", dir=OUT) as temp:
        data = Path(temp) / "2026-11毛利分歧按季度对账.csv"
        report = Path(temp) / "2026-11毛利分歧按季度对账.json"
        write_csv(data, sorted(result, key=lambda row: row["security_id"]))
        receipt["evidence_sha256"] = sha(data)
        report.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        data.replace(OUT / data.name)
        report.replace(OUT / report.name)
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
