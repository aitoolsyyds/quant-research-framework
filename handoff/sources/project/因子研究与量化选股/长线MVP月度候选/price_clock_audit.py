"""Audit quote update dates for the frozen panel without reading price or return values."""

from collections import Counter, defaultdict
import csv
from datetime import date, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from fiscal_clock import NY
from fsds_coverage import OUT, RULE_FILE, require_external_output, sha, write_csv
from history import inputs, month_offsets, schedule

SOURCE_FIELDS = ("date", "ticker", "lastupdated")


def roster():
    files = {
        "2026独立期逐股输入.csv": ("2026独立期输入验收.json", "evidence_sha256", "rule_sha256"),
        "2026-10-SEC逐股出榜输入.csv": ("2026-10-SEC逐股出榜输入.json", "history_csv_sha256", "frozen_rule_sha256"),
    }
    result, digests = [], {}
    for name, (receipt, digest, rule) in files.items():
        path = OUT / name
        meta = json.loads((OUT / receipt).read_text())
        digests[name] = sha(path)
        if digests[name] != meta[digest] or meta[rule] != sha(RULE_FILE):
            raise ValueError(f"Price-feature panel is not bound to the frozen rule: {name}")
        with path.open(encoding="utf-8-sig", newline="") as stream:
            result.extend(csv.DictReader(stream))
    if len(result) != len({(r["month"], r["security_id"]) for r in result}) or len(result) != 4000:
        raise ValueError("Unexpected 2026 roster shape")
    return result, digests


def date_counts(rows, ticker, dates, cutoff):
    counts = Counter()
    for day in dates:
        key = ticker, day
        if key not in rows:
            counts["record_missing"] += 1
        elif not (update := rows[key]):
            counts["update_date_missing"] += 1
        elif update < day:
            counts["update_before_session"] += 1
        elif update > cutoff:
            counts["update_after_decision_day"] += 1
        elif update == cutoff:
            counts["update_on_decision_day"] += 1
        else:
            counts["update_before_decision_day"] += 1
    return counts


def main():
    require_external_output(OUT)
    panel, input_hashes = roster()
    manifest = inputs.store_manifest()
    source = Path(manifest["source"]["path"])
    price_metadata = json.loads(source.with_suffix(".audit.json").read_text())
    owner_download = source.parents[1] / "download_manifest.json"
    purchases = [r for r in json.loads(owner_download.read_text())["tables"] if r["table"] == "stocks"]
    if (len(purchases) != 1 or purchases[0]["sha256"] != price_metadata["source_sha256"]
            or price_metadata["parquet_sha256"] != sha(source)):
        raise ValueError("Cannot bind the price snapshot to the recorded receipt")
    captured = datetime.fromisoformat(purchases[0]["completed_at"])
    calendar = inputs.calendar()
    sessions, positions, ends = schedule(calendar)
    windows = {}
    for month in {row["month"] for row in panel}:
        position = positions[ends[month]]
        windows[month] = {
            "momentum": month_offsets(month, ends), "liquidity": sessions[position - 59:position + 1],
            "cutoff": calendar[sessions[position + 1]][1],
        }
    projection = inputs.projection()
    tickers = {projection[int(r["security_id"].split(":")[1])] for r in panel}
    bound_dates = sorted({d.isoformat() for w in windows.values() for role in ("momentum", "liquidity") for d in w[role]})
    data = pq.read_table(source, columns=list(SOURCE_FIELDS), filters=[
        ("date", ">=", bound_dates[0]), ("date", "<=", bound_dates[-1]), ("ticker", "in", sorted(tickers))
    ]).to_pylist()
    wanted = set(bound_dates)
    quote_dates = {}
    for row in data:
        if row["date"] not in wanted:
            continue
        key = (row["ticker"], date.fromisoformat(row["date"]))
        if key in quote_dates:
            raise ValueError(f"Duplicate quote key: {key}")
        quote_dates[key] = date.fromisoformat(row["lastupdated"]) if row["lastupdated"] else None

    months, result = defaultdict(Counter), []
    for row in sorted(panel, key=lambda r: (r["month"], r["security_id"])):
        month = row["month"]
        window = windows[month]
        cutoff = datetime.fromisoformat(row["cutoff_utc"])
        if cutoff != window["cutoff"] or window["liquidity"][-1].isoformat() != row["month_end"]:
            raise ValueError("Historical cohort clock differs")
        day = cutoff.astimezone(NY).date()
        ticker = projection[int(row["security_id"].split(":")[1])]
        endpoints = window["momentum"]
        mot = date_counts(quote_dates, ticker, endpoints, day)
        actual_anchors = date_counts(quote_dates, ticker, (endpoints[0], endpoints[-1]), day)
        liq = date_counts(quote_dates, ticker, window["liquidity"], day)
        if liq["record_missing"] or (row["momentum_state"] == "FINITE" and mot["record_missing"]):
            raise ValueError(f"Price reference is absent on a scoreable date: {month} {ticker}")
        counts = months[month]
        counts["roster"] += 1
        counts["finite_momentum"] += row["momentum_state"] == "FINITE"
        counts["at_least_one_momentum_anchor_after"] += bool(actual_anchors["update_after_decision_day"])
        counts["both_momentum_anchors_after"] += actual_anchors["update_after_decision_day"] == 2
        counts["any_twelve_momentum_dates_after"] += bool(mot["update_after_decision_day"])
        counts["any_sixty_liquidity_dates_after"] += bool(liq["update_after_decision_day"])
        counts["any_sixty_liquidity_dates_on"] += bool(liq["update_on_decision_day"])
        counts["both_windows_have_only_earlier_update_dates"] += (
            mot["update_before_decision_day"] == len(endpoints)
            and liq["update_before_decision_day"] == len(window["liquidity"])
        )
        counts["actual_price_receipt_before_cutoff"] += captured <= cutoff
        result.append({
            "month": month, "security_id": row["security_id"], "historical_ticker": row["ticker"],
            "archive_ticker": ticker, "cutoff_utc": row["cutoff_utc"], "momentum_state": row["momentum_state"],
            "momentum_start": endpoints[0], "momentum_end": endpoints[-1],
            "momentum_start_lastupdated": quote_dates.get((ticker, endpoints[0])),
            "momentum_end_lastupdated": quote_dates.get((ticker, endpoints[-1])),
            "all_twelve_momentum_update_dates": "|".join(str(quote_dates.get((ticker, d)) or "") for d in endpoints),
            "momentum_dates_updated_after": mot["update_after_decision_day"],
            "liquidity_dates_updated_on": liq["update_on_decision_day"],
            "liquidity_dates_updated_after": liq["update_after_decision_day"],
            "liquidity_dates_update_unknown": liq["update_date_missing"],
            "snapshot_receipt_before_cutoff": captured <= cutoff,
        })
    report = {
        "rows": len(result), "source_fields": SOURCE_FIELDS, "outcomes_read": False,
        "frozen_rule_sha256": sha(RULE_FILE), "input_panel_sha256": input_hashes,
        "snapshot": manifest["snapshot_id"], "source_parquet_sha256": price_metadata["parquet_sha256"],
        "vendor_download_manifest_sha256": sha(owner_download), "download_completed_utc": captured.isoformat(),
        "months": dict(sorted(months.items())), "totals": dict(sum(months.values(), Counter())),
        "date_max_read": bound_dates[-1],
        "interpretation": "Lastupdated is a row clock, not a timestamp for a specific adjusted price, volume or their arrival. "
                          "A shared proportional adjustment on both momentum ends cancels in the ratio; actual vintage "
                          "impact needs dated snapshots or corporate-action reconstruction.",
        "source_docs": "https://sharadar.com/docs/stocks",
    }
    with TemporaryDirectory(prefix=".price-clock-", dir=OUT) as work:
        panel_path = Path(work) / "2026行情档案时点逐股核查.csv"
        receipt = Path(work) / "2026行情档案时点覆盖.json"
        write_csv(panel_path, result)
        report["evidence_sha256"] = sha(panel_path)
        receipt.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        panel_path.replace(OUT / panel_path.name)
        receipt.replace(OUT / receipt.name)
    print(json.dumps({k: v for k, v in report.items() if k != "months"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
