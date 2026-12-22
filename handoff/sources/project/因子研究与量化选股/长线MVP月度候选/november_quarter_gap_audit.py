"""Recover an absent Q1 only when the original Q2 and Q3 reports agree independently."""

from datetime import date, datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from cumulative_fiscal import all_period_facts, check_prior_vintage, reconstruct
from fiscal_clock import anchor, facts_by_filing, quarter_value
from fsds_coverage import OUT, RAW, RULE_FILE, require_external_output, sec_filings
from history import sha, write_csv
from november_conflict_reconciliation import same_span
from research import read_rows


def recover_first_quarter(row, filings, book):
    latest, same_day = anchor(filings, datetime.fromisoformat(row["cutoff_utc"]), row["month_end"])
    periods = sorted(latest)[-4:]
    if len(periods) != 4 or [latest[p][1][0].removesuffix("/A") for p in periods] != [
            "10-K", "10-Q", "10-Q", "10-Q"]:
        return None
    previous_end, q1_end, q2_end, q3_end = periods
    dates = [date.fromisoformat(period) for period in periods]
    if any(not 70 <= (b - a).days <= 112 for a, b in zip(dates[:-1], dates[1:], strict=True)):
        return None
    if any(filing[1] >= previous_end for _, filing in same_day):
        return None
    cik = row["issuer_cik_candidate"].zfill(10)
    current = facts_by_filing(book, cik, filings)
    q4, q1, q2, q3 = [quarter_value(day, latest, current) for day in dates]
    if q4 is None or q1 is not None or q2 is None or q3 is None:
        return None
    if date.fromisoformat(q2[0]) != dates[1] + timedelta(days=1) or (
            date.fromisoformat(q3[0]) != dates[2] + timedelta(days=1)):
        return None
    q2_filing, q3_filing = latest[q2_end][0], latest[q3_end][0]
    expanded = all_period_facts(book, cik, filings)
    start = (dates[0] + timedelta(days=1)).isoformat()
    try:
        from_q2 = same_span(expanded[q2_filing][q2_end], start, q2_end) - q2[1]
        from_q3 = same_span(expanded[q3_filing][q3_end], start, q3_end) - q2[1] - q3[1]
    except ValueError:
        return None
    if from_q2 != from_q3:
        return None
    status, paired_ytd, references = reconstruct(latest, same_day, expanded)
    if status != "RECONSTRUCTED_PAIRED_YTD":
        return None
    version, _ = check_prior_vintage(paired_ytd, references, latest, expanded)
    assets = {value for start, value in current[q3_filing]["Assets"] if start is None and value > 0}
    if version != "COMPARATIVE_AGREES_WITH_PRIOR_QUARTER" or len(assets) != 1:
        return None
    value = (q4[1] + from_q2 + q2[1] + q3[1]) / next(iter(assets))
    if value != paired_ytd:
        return None
    refs = tuple(sorted({q2_filing, q3_filing, *(a for q in (q4, q2, q3) for a in q[2])}))
    return {
        "month": row["month"], "security_id": row["security_id"], "ticker": row["ticker"],
        "issuer_cik_candidate": cik, "cutoff_utc": row["cutoff_utc"], "missing_original_quarter_end": q1_end,
        "q2_accession": q2_filing, "q3_accession": q3_filing, "q1_from_q2_ytd_usd": from_q2,
        "q1_from_q3_ytd_usd": from_q3, "four_quarter_ratio": value,
        "comparison_prior_ytd": version, "references": "|".join(refs),
        "latest_filed_date": max(filings[ref][2] for ref in refs),
    }


def main():
    require_external_output(OUT)
    panel = OUT / "2026-11-原报补证出榜输入.csv"
    manifest = json.loads(panel.with_suffix(".json").read_text())
    if manifest["history_csv_sha256"] != sha(panel) or manifest["frozen_rule_sha256"] != sha(RULE_FILE):
        raise ValueError("Baseline November panel changed")
    rows = [row for row in read_rows(panel) if row["momentum"] and not row["gp_at_archive"]
            and row["fiscal_status"] != "PUBLIC_FISCAL_NUMERIC_CONFLICT"]
    result = []
    with ZipFile(RAW / "submissions.zip") as sub, ZipFile(RAW / "companyfacts.zip") as book:
        for row in rows:
            cik = row["issuer_cik_candidate"].zfill(10)
            if not cik.isdigit() or not int(cik):
                continue
            try:
                filings = sec_filings(sub, cik, "2024", "2026")
                proposal = recover_first_quarter(row, filings, book)
            except KeyError:
                continue
            if proposal is not None:
                result.append(proposal)
    receipt = {
        "evaluated_missing_securities": len(rows), "recovered": len(result),
        "input_sha256": sha(panel), "frozen_rule_sha256": sha(RULE_FILE),
        "outcomes_read": False, "historical_price_delivery_verified": False,
    }
    with TemporaryDirectory(prefix=".november-quarter-gap-", dir=OUT) as temp:
        data = Path(temp) / "2026-11首季双原报补证.csv"
        report = data.with_suffix(".json")
        write_csv(data, result)
        receipt["evidence_sha256"] = sha(data)
        report.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        data.replace(OUT / data.name)
        report.replace(OUT / report.name)
    print(json.dumps(receipt, ensure_ascii=False))


if __name__ == "__main__":
    main()
