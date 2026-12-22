"""Rebuild 12–1 momentum from unadjusted closes and dated corporate actions."""

from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from fsds_coverage import OUT, RULE_FILE, require_external_output, sha, write_csv
from history import COMPLEX, INPUTS, TERMINAL, inputs, month_offsets, schedule
from price_clock_audit import roster

PRICE_FIELDS = ("ticker", "date", "close", "closeunadj")
ACTION_FIELDS = ("permaticker", "ticker", "date", "action", "value", "economic_role")
ADJUSTMENTS = {"split", "adrratiosplit", "dividend"}
ONE_BASIS_POINT = Decimal("0.0001")


def positive(value):
    try:
        parsed = Decimal(value)
    except (InvalidOperation, TypeError):
        return None
    return parsed if parsed.is_finite() and parsed > 0 else None


def reconstruct(ticker, start, end, prices, events):
    raw_start = positive(prices.get((ticker, start), {}).get("closeunadj"))
    raw_end = positive(prices.get((ticker, end), {}).get("closeunadj"))
    split_start = positive(prices.get((ticker, start), {}).get("close"))
    split_end = positive(prices.get((ticker, end), {}).get("close"))
    if None in (raw_start, raw_end, split_start, split_end):
        return "MISSING_ENDPOINT_CLOSE", None, None
    distributions = Decimal(1)
    splits = Decimal(1)
    for event in events:
        action = event["action"]
        if event["permaticker"] is None or action in TERMINAL or event["economic_role"] in COMPLEX:
            return "COMPLEX_OR_UNBOUND_CORPORATE_ACTION", None, None
        if action not in ADJUSTMENTS:
            continue
        value = positive(event["value"])
        if value is None:
            return "MISSING_ACTION_VALUE", None, None
        if action in {"split", "adrratiosplit"}:
            splits *= value
        else:
            close = positive(prices.get((ticker, event["day"]), {}).get("close"))
            if close is None:
                return "MISSING_DISTRIBUTION_DAY_CLOSE", None, None
            distributions *= 1 + value / close
    return "RECONSTRUCTED", raw_end / raw_start * splits * distributions - 1, split_end / split_start * distributions - 1


def main():
    require_external_output(OUT)
    rows, digests = roster()
    _, _, ends = schedule(inputs.calendar())
    windows = {m: month_offsets(m, ends) for m in {r["month"] for r in rows}}
    floor, ceiling = min(w[0] for w in windows.values()), max(w[-1] for w in windows.values())
    projection = inputs.projection()
    ids = {int(r["security_id"].split(":")[1]) for r in rows}
    tickers = {projection[i] for i in ids} | {r["ticker"] for r in rows}
    action_source = Path(INPUTS["datasets"]["actions"])
    actions = pq.read_table(action_source, columns=list(ACTION_FIELDS), filters=[
        ("date", ">", floor.isoformat()), ("date", "<=", ceiling.isoformat()),
    ]).to_pylist()
    by_pid, unknown_by_ticker = defaultdict(list), defaultdict(list)
    dates = {d for window in windows.values() for d in (window[0], window[-1])}
    for row in actions:
        p, ticker = row["permaticker"], row["ticker"]
        if p not in ids and (p is not None or ticker not in tickers):
            continue
        day = date.fromisoformat(row["date"])
        row["day"] = day
        if p is None:
            unknown_by_ticker[ticker].append(row)
        else:
            by_pid[p].append(row)
        if row["action"] == "dividend":
            dates.add(day)
    stock = Path(inputs.store_manifest()["source"]["path"])
    quote = pq.read_table(stock, columns=list(PRICE_FIELDS), filters=[
        ("date", ">=", floor.isoformat()), ("date", "<=", ceiling.isoformat()), ("ticker", "in", sorted(tickers)),
    ]).to_pylist()
    prices = {}
    for item in quote:
        d = date.fromisoformat(item["date"])
        if d not in dates:
            continue
        key = item["ticker"], d
        if key in prices:
            raise ValueError(f"Duplicate archive quote for {key}")
        prices[key] = item

    result, months = [], defaultdict(Counter)
    for row in sorted(rows, key=lambda r: (r["month"], r["security_id"])):
        month, sid = row["month"], row["security_id"]
        pid = int(sid.split(":")[1])
        ticker = projection[pid]
        start, *_, end = windows[month]
        unbound = unknown_by_ticker[ticker]
        if row["ticker"] != ticker:
            unbound = unbound + unknown_by_ticker[row["ticker"]]
        events = [e for e in by_pid[pid] + unbound if start < e["day"] <= end]
        published = Decimal(row["momentum"]) if row["momentum"] else None
        status, raw, normalized = ("ARCHIVE_MOMENTUM_UNAVAILABLE", None, None) if published is None else (
            reconstruct(ticker, start, end, prices, events)
        )
        difference = raw - published if raw is not None else None
        normalized_diff = normalized - published if normalized is not None else None
        counts = months[month]
        counts["roster"] += 1
        counts[status] += 1
        if difference is not None:
            counts["raw_matches_within_1bp"] += abs(difference) <= ONE_BASIS_POINT
            counts["normalized_matches_within_1bp"] += abs(normalized_diff) <= ONE_BASIS_POINT
            counts["difference_larger_than_10bp"] += abs(difference) > 10 * ONE_BASIS_POINT
        result.append({
            "month": month, "security_id": sid, "historical_ticker": row["ticker"], "archive_ticker": ticker,
            "first_momentum_date": start, "last_momentum_date": end, "status": status,
            "archive_momentum": published, "raw_close_momentum": raw,
            "split_normalized_momentum": normalized, "raw_difference": difference,
            "normalized_difference": normalized_diff,
            "interval_actions": "|".join(f"{e['date']}:{e['action']}:{e['value']}" for e in events),
        })
    report = {
        "rows": len(result), "outcomes_read": False, "frozen_rule_sha256": sha(RULE_FILE), "input_panel_sha256": digests,
        "action_file_sha256": sha(action_source), "price_file_sha256": sha(stock), "price_fields": PRICE_FIELDS,
        "last_price_session_read": ceiling.isoformat(), "comparative_tolerance_basis_points": 1,
        "totals": dict(sum(months.values(), Counter())), "months": dict(sorted(months.items())),
        "scope": "Uses original closes from the downloaded snapshot with dated adjustments inside the momentum window. "
                 "This compares reconstruction to the existing metric without changing the production formula or proving "
                 "historical arrival time. One basis point is a reporting tolerance, not a selection rule.",
    }
    with TemporaryDirectory(prefix=".momentum-actions-", dir=OUT) as work:
        csv_path = Path(work) / "2026动量原始行情逐股复算.csv"
        receipt = Path(work) / "2026动量原始行情复算汇总.json"
        write_csv(csv_path, result)
        report["evidence_sha256"] = sha(csv_path)
        receipt.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT)
        csv_path.replace(OUT / csv_path.name)
        receipt.replace(OUT / receipt.name)
    print(json.dumps({k: v for k, v in report.items() if k != "months"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
