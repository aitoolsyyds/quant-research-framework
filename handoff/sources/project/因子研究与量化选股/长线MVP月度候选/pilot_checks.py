"""Read back the trial table against source membership, market data and SEC filings."""

from collections import Counter
import csv
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import json
from zoneinfo import ZoneInfo
from zipfile import ZipFile

import pyarrow.parquet as pq

from history import HERE, INPUTS, real_pilot, sha, write_csv

OUT = HERE / "产物"
RAW = real_pilot.DATA / "纳斯达克免费数据获取_2026-11-30/raw"
NY = ZoneInfo("America/New_York")
AUDIT_TICKERS = {"AAPL", "MSFT", "NVDA", "AMZN", "META", "INTC", "GOOGL", "COST", "SPLK", "ATVI"}
FORMS = {"10-K", "10-Q", "10-K/A", "10-Q/A"}


def sec_filings(zipped, cik, first_year, last_year):
    data = json.loads(zipped.read(f"CIK{cik}.json"))["filings"]
    groups = [data["recent"]]
    for block in data["files"]:
        if block["filingTo"][:4] >= first_year and block["filingFrom"][:4] <= last_year:
            groups.append(json.loads(zipped.read(block["name"])))
    filings = {}
    for group in groups:
        keys = ["accessionNumber", "form", "reportDate", "filingDate", "acceptanceDateTime"]
        for acc, form, period, filed, accepted in zip(*(group[k] for k in keys), strict=True):
            if form not in FORMS or not (period and filed and accepted):
                continue
            instant = datetime.fromisoformat(accepted)
            if instant.tzinfo is None:
                raise ValueError("SEC accepted time lacks a timezone")
            filings[acc] = (form, period, filed, instant)
    return filings


def sec_annual(facts, accession, period):
    gross = facts.get("GrossProfit", {}).get("units", {}).get("USD", ())
    assets = facts.get("Assets", {}).get("units", {}).get("USD", ())
    g = {Decimal(r["val"]) for r in gross if r["accn"] == accession and r["end"] == period and r.get("start")
         and 345 <= (date.fromisoformat(period) - date.fromisoformat(r["start"])).days <= 390}
    a = {Decimal(r["val"]) for r in assets if r["accn"] == accession and r["end"] == period}
    if len(g) == len(a) == 1 and (asset := next(iter(a))) > 0:
        return next(iter(g)), asset
    return None


def fiscal_examples(rows):
    with open(INPUTS["datasets"]["security_master"], newline="") as stream:
        master = {r["security_id"]: r["current_company_cik_candidate"] for r in csv.DictReader(stream)}
    samples = []
    annual_samples = {}
    for row in rows:
        if row["gp_at_archive"] and row["gp_report_periods"].startswith("ARY:") and "|" not in row["gp_report_periods"]:
            selection = annual_samples.setdefault(row["month"], set())
            if len(selection) < 24:
                selection.add(row["security_id"])
    with ZipFile(RAW / "submissions.zip") as submissions, ZipFile(RAW / "companyfacts.zip") as companyfacts:
        for row in rows:
            if (row["historical_ticker"] not in AUDIT_TICKERS
                    and row["security_id"] not in annual_samples.get(row["month"], set())):
                continue
            cik = master.get(row["security_id"], "").zfill(10)
            try:
                filings = sec_filings(submissions, cik, str(int(row["month"][:4]) - 2), row["month"][:4])
                facts = json.loads(companyfacts.read(f"CIK{cik}.json"))["facts"].get("us-gaap", {})
            except KeyError:
                continue
            cutoff = datetime.fromisoformat(row["cutoff_utc"])
            local_cutoff = cutoff.astimezone(NY).date().isoformat()
            plausible = {a: f for a, f in filings.items() if f[1] <= row["month_end"]}
            prior = [(a, f) for a, f in plausible.items() if f[3] < cutoff and f[2] < local_cutoff]
            upcoming = [(a, f) for a, f in plausible.items() if f[3] >= cutoff]
            latest = max(prior, key=lambda p: (p[1][1], p[1][3]), default=None)
            next_ = min(upcoming, key=lambda p: p[1][3], default=None)
            if latest is None:
                continue
            a, (form, period, filed, accepted) = latest
            amounts = sec_annual(facts, a, period) if form.startswith("10-K") else None
            agrees = bool(amounts and row["gp_at_archive"] and
                          abs(float(amounts[0] / amounts[1]) - float(row["gp_at_archive"])) < 1e-12 and
                          row["gp_report_periods"] == f"ARY:{period}")
            samples.append({
                "month": row["month"], "security_id": row["security_id"], "ticker": row["historical_ticker"],
                "cutoff_utc": row["cutoff_utc"], "sec_cik_from_vendor_metadata": cik,
                "selected_regular_filing": a, "selected_form": form, "selected_period": period,
                "selected_filed_date": filed, "selected_accepted_utc": accepted.isoformat(),
                "later_filing": next_[0] if next_ else "", "later_period": next_[1][1] if next_ else "",
                "later_accepted_utc": next_[1][3].isoformat() if next_ else "",
                "archive_report_periods": row["gp_report_periods"], "archive_gp_at": row["gp_at_archive"],
                "sec_annual_gross_profit": amounts[0] if amounts else None,
                "sec_annual_assets": amounts[1] if amounts else None,
                "same_annual_period_and_ratio": agrees,
                "scope": "SEC acceptance and prior filing date; no claim for the full archive or earlier 8-K",
            })
    return samples


def main():
    from monthly import require_external_output

    targets = (OUT / "pilot-逐股抽查.csv", OUT / "pilot-SEC对照.csv")
    require_external_output(OUT, *targets)
    table = OUT / "pilot.csv"
    receipt = json.loads((OUT / "pilot.json").read_text())
    assert sha(table) == receipt["history_csv_sha256"]
    with table.open(encoding="utf-8-sig") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == len({(r["month"], r["security_id"]) for r in rows})
    from history import inputs
    source = inputs.read_projection_rows
    projection = inputs.projection()
    checks = []
    for month in receipt["months"]:
        batch = [r for r in rows if r["month"] == month]
        selected = {r["security_id"]: r for r in batch if r["historical_ticker"] in AUDIT_TICKERS}
        selected.update({r["security_id"]: r for r in batch if r["last_trade_exit_date"]
                         and r["last_trade_exit_date"] > r["month_end"] and r["last_trade_exit_date"] < "2026-01-01"})
        case = min((r for r in batch if r["momentum_gap_dates"] or r["outcome_reason"]),
                   key=lambda r: r["security_id"], default=None)
        if case:
            selected[case["security_id"]] = case
        chosen = list(selected.values())
        assert chosen
        m = int(month.replace("-", ""))
        members = pq.read_table(INPUTS["datasets"]["eligibility"], filters=[("score_month", "=", m)],
                                columns=["security_id", "ticker_canonical", "eligible", "life_start_date",
                                         "exchange_reconstructed", "category_snapshot"]).to_pylist()
        by_id = {r["security_id"]: r for r in members}
        assert len(by_id) == len(members)
        dates = {date.fromisoformat(r[k][:10]) for r in chosen
                 for k in ("momentum_start", "momentum_end", "entry_utc", "exit_utc")}
        ids = {int(r["security_id"].split(":")[1]) for r in chosen}
        marks = source([projection[i] for i in sorted(ids)], min(dates), max(dates))
        keyed = {(r.permaticker, r.date): r for r in marks.itertuples(index=False) if r.date in dates}
        for r in chosen:
            member = by_id[r["security_id"]]
            assert member["eligible"] and member["ticker_canonical"] == r["historical_ticker"]
            assert member["exchange_reconstructed"] == "NASDAQ"
            i = int(r["security_id"].split(":")[1])
            if r["momentum"]:
                start, end = (keyed[(i, date.fromisoformat(r[k]))] for k in ("momentum_start", "momentum_end"))
                separate = Fraction(str(end.closeadj)) / Fraction(str(start.closeadj)) - 1
                assert abs(float(separate) - float(r["momentum"])) < 1e-11
            if r["gross_return"]:
                start, end = (keyed[(i, date.fromisoformat(r[k][:10]))] for k in ("entry_utc", "exit_utc"))
                start = Fraction(str(start.open)) * Fraction(str(start.closeadj)) / Fraction(str(start.close))
                end = Fraction(str(end.open)) * Fraction(str(end.closeadj)) / Fraction(str(end.close))
                assert abs(float(end / start - 1) - float(r["gross_return"])) < 1e-11
            checks.append({"month": month, "security_id": r["security_id"], "ticker": r["historical_ticker"],
                           "membership": "MATCH", "momentum": "MATCH" if r["momentum"] else r["momentum_reason"],
                           "outcome": "MATCH" if r["gross_return"] else r["outcome_reason"],
                           "later_exit_date": r["last_trade_exit_date"]})
        future = next(r for r in members if r["life_start_date"] and r["life_start_date"] > batch[0]["month_end"]
                      and r["category_snapshot"] in inputs.CENSUS_CATEGORIES)
        assert not future["eligible"] and future["security_id"] not in {r["security_id"] for r in batch}
        checks.append({"month": month, "security_id": future["security_id"], "ticker": future["ticker_canonical"],
                       "membership": "FUTURE_LISTING_EXCLUDED", "momentum": "", "outcome": "", "later_exit_date": ""})
    sec = fiscal_examples(rows)
    assert sec and any(s["later_filing"] for s in sec)
    require_external_output(OUT, *targets)
    write_csv(targets[0], checks)
    write_csv(targets[1], sec)
    print(json.dumps({"rows": len(rows), "checks": dict(Counter(r["membership"] for r in checks)),
                      "sec_rows": len(sec), "sec_late_cases": sum(bool(r["later_filing"]) for r in sec),
                      "sec_annual_matches": sum(r["same_annual_period_and_ratio"] for r in sec)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
