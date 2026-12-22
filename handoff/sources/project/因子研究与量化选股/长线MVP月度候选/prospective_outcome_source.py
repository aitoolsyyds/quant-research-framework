"""Archive original Sharadar endpoint and action responses for the registered evaluation."""

import argparse
import csv
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from fsds_coverage import OUT, require_external_output
from history import sha, write_csv
from monthly import read_board_input
from monthly_eligibility_capture import page_query, parse_metadata
from monthly_quote_capture import NEW_YORK, now
from prospective_holdout import load_schedule, seal
from research import write_json

BASE = "https://api.sharadar.com/v1.0/data/"
PRICE_FIELDS = ("ticker", "date", "open", "high", "low", "close", "closeadj", "volume")
ACTION_FIELDS = ("date", "action", "ticker", "contraticker", "value")
TABLES = ("证券映射.csv", "行情端点.csv", "公司行动.csv")
COLUMNS = (("security_id", "identity_status", "source_key", "action_coverage", "archived_ticker", "source_ticker"),
           ("security_id", "source_key", "date", *PRICE_FIELDS[2:]),
           ("security_id", "source_key", "date", "action", "economic_role"))
PAGE_LIMIT = 10_000
CHUNK = 20


def local_day(instant):
    return datetime.fromisoformat(instant).astimezone(NEW_YORK).date()


def fetch(table, params, key):
    url = BASE + table + "?" + urlencode({**params, "api_key": key})
    requested = now()
    try:
        with urlopen(Request(url, headers={"Accept": "text/csv", "User-Agent": "Quant outcome archive"}),
                     timeout=30) as response:
            raw = response.read()
    except HTTPError as exc:
        raise RuntimeError(f"Sharadar outcome {table} HTTP {exc.code}") from None
    except (TimeoutError, URLError):
        raise RuntimeError(f"Sharadar outcome {table} connection failed") from None
    return raw, requested, now()


def csv_payload(raw, fields):
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if tuple(reader.fieldnames or ()) != fields:
        raise ValueError("Unexpected outcome source columns")
    rows = list(reader)
    if len(rows) >= PAGE_LIMIT or any(None in row or any(value is None for value in row.values()) for row in rows):
        raise ValueError("Truncated or malformed outcome response")
    return rows


def documented_ticker_change(old, current, records):
    by_date = defaultdict(lambda: defaultdict(set))
    for row in records:
        if row["action"] in {"tickerchangefrom", "tickerchangeto"}:
            by_date[row["date"]][row["action"]].add(row["contraticker"])
    ticker, path = old, []
    for day, change in sorted(by_date.items()):
        before, after = change["tickerchangefrom"], change["tickerchangeto"]
        if before != {ticker} or len(after) != 1:
            return ""
        following, = after
        if not following or following == ticker:
            return ""
        path.append(f"{day}:{ticker}>{following}")
        ticker = following
    return "|".join(path) if ticker == current else ""


def normalize(roster, window, request, *, alias_until=None):
    by_id = defaultdict(list)
    listed_tickers = Counter()
    offset = 0
    while True:
        page = parse_metadata(request("tickers", page_query(offset)))
        for record in page:
            by_id[record["permaticker"]].append(record)
            listed_tickers[record["ticker"]] += 1
        if len(page) < PAGE_LIMIT:
            break
        offset += len(page)

    pending = []
    for row in roster:
        sid, ticker = row["security_id"], row["historical_ticker"]
        identifier = sid.removeprefix("SHARADAR:")
        if sid == identifier or not identifier.isdigit() or not ticker:
            raise ValueError("Sealed cohort lacks a Sharadar class-level security ID")
        candidates = by_id.get(identifier, ())
        vendor_ticker = candidates[0]["ticker"] if len(candidates) == 1 else ""
        unique = bool(vendor_ticker) and listed_tickers[vendor_ticker] == 1
        pending.append((sid, ticker, vendor_ticker, unique))

    histories = defaultdict(list)
    if alias_until is not None:
        changed = sorted({vendor for _, ticker, vendor, unique in pending if unique and ticker != vendor})
        if changed:
            signal = window["signal_date"]
            if not signal < alias_until or date.fromisoformat(signal) >= local_day(window["entry_utc"]):
                raise ValueError("Outcome ticker change window does not follow the signal")
            first = (date.fromisoformat(signal) + timedelta(days=1)).isoformat()
            for start in range(0, len(changed), CHUNK):
                batch = changed[start:start + CHUNK]
                query = {"format": "csv", "ticker": ",".join(batch), "from": first, "to": alias_until,
                         "fields": ",".join(ACTION_FIELDS), "limit": PAGE_LIMIT}
                for row in csv_payload(request("actions", query), ACTION_FIELDS):
                    if row["ticker"] not in batch or not first <= row["date"] <= alias_until:
                        raise ValueError("Ticker change query returned another security or date")
                    histories[row["ticker"]].append(row)

    identity, by_ticker = [], {}
    for sid, ticker, vendor_ticker, unique in pending:
        alias = ""
        if unique and ticker != vendor_ticker:
            alias = documented_ticker_change(ticker, vendor_ticker, histories[vendor_ticker])
        verified = unique and (vendor_ticker == ticker or bool(alias))
        if verified:
            by_ticker[vendor_ticker] = sid
        identity.append({"security_id": sid, "identity_status": "VERIFIED" if verified else "UNKNOWN",
                         "source_key": sid if verified else "", "action_coverage": "COMPLETE" if verified else "UNKNOWN",
                         "archived_ticker": ticker, "source_ticker": vendor_ticker,
                         **({"documented_ticker_changes": alias} if alias_until is not None else {})})

    entry, exit_ = (local_day(window[k]).isoformat() for k in ("entry_utc", "exit_utc"))
    symbols = sorted(by_ticker)
    prices, actions = {}, {}
    for start in range(0, len(symbols), CHUNK):
        batch = symbols[start:start + CHUNK]
        for day in (entry, exit_):
            query = {"format": "csv", "ticker": ",".join(batch), "from": day, "to": day,
                     "fields": ",".join(PRICE_FIELDS), "limit": PAGE_LIMIT}
            for row in csv_payload(request("stocks", query), PRICE_FIELDS):
                ticker = row["ticker"]
                if ticker not in batch or row["date"] != day or (ticker, day) in prices:
                    raise ValueError("Unexpected security or date in endpoint prices")
                prices[ticker, day] = {"security_id": by_ticker[ticker], "source_key": by_ticker[ticker],
                                       "date": day, **{k: row[k] for k in PRICE_FIELDS[2:]}}
        query = {"format": "csv", "ticker": ",".join(batch), "from": entry, "to": exit_,
                 "fields": ",".join(ACTION_FIELDS), "limit": PAGE_LIMIT}
        for row in csv_payload(request("actions", query), ACTION_FIELDS):
            ticker, day, action = row["ticker"], row["date"], row["action"]
            if ticker not in batch or not entry <= day <= exit_ or not action:
                raise ValueError("Unexpected security or date in corporate actions")
            sid = by_ticker[ticker]
            actions[ticker, day, action] = {"security_id": sid, "source_key": sid, "date": day,
                                           "action": action, "economic_role": ""}
    if {day for _, day in prices} != {entry, exit_}:
        raise ValueError("The provider has not supplied both endpoint sessions")
    return identity, [prices[k] for k in sorted(prices)], [actions[k] for k in sorted(actions)]


def read_provider_archive(folder, roster, window, mark):
    """Rebuild normalized inputs from raw pages, not from claimed returns."""
    pages = iter(mark["provider_requests"])
    originals = {p["file"]: p["sha256"] for p in mark["provider_requests"]}
    if (mark["provider"] != BASE or originals != mark["originals"] or set(mark["tables"]) != set(TABLES)
            or len(originals) != len(mark["provider_requests"])):
        raise ValueError("Outcome provider receipt does not identify the original pages")

    def verified_bytes(name, digest):
        path = folder / name
        if Path(name).name != name or path.resolve().parent != folder.resolve():
            raise ValueError(f"Outcome source file was not archived here: {name}")
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != digest:
            raise ValueError(f"Outcome source hash differs: {name}")
        return raw

    def request(table, params):
        page = next(pages, None)
        if page is None or page["table"] != table or page["query"] != params:
            raise ValueError("Outcome replay request differs from the original request")
        started, received = (datetime.fromisoformat(page[k]) for k in ("requested_at_utc", "received_at_utc"))
        if not datetime.fromisoformat(window["exit_utc"]) <= started <= received <= datetime.fromisoformat(mark["received_at_utc"]):
            raise ValueError("Outcome response clocks are inconsistent")
        return verified_bytes(page["file"], page["sha256"])
    alias_until = mark.get("alias_until")
    if alias_until is not None and date.fromisoformat(alias_until) > local_day(mark["received_at_utc"]):
        raise ValueError("Ticker evidence extends beyond the source receipt date")
    reconstructed = normalize(roster, window, request, alias_until=alias_until)
    if next(pages, None) is not None:
        raise ValueError("Unused outcome provider pages")
    for name, rows in zip(TABLES, reconstructed, strict=True):
        raw = verified_bytes(name, mark["tables"][name])
        existing = list(csv.DictReader(StringIO(raw.decode("utf-8-sig"), newline="")))
        if rows != existing:
            raise ValueError(f"Outcome normalization differs from source: {name}")
    return reconstructed


def capture_bundle(roster, window, month, input_sha256, output):
    """Archive a known interval. The prospective entry checks time and sealed cohorts first."""
    require_external_output(OUT, output)
    if now() < datetime.fromisoformat(window["exit_utc"]):
        raise ValueError("The outcome exit has not occurred")
    if output.exists():
        raise FileExistsError(output)
    if len(roster) != len({r["security_id"] for r in roster}):
        raise ValueError("Duplicate security in the outcome roster")
    key = (Path.home() / ".config/quant-research/sharadar.key").read_text().strip()
    if not key:
        raise ValueError("Sharadar credential is empty")
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".outcome-source-") as temp:
        stage = Path(temp) / "archive"
        stage.mkdir()
        pages = []
        def request(table, params):
            raw, requested, received = fetch(table, params, key)
            require_external_output(OUT, output)
            path = stage / f"{len(pages):03d}-{table}.csv"
            path.write_bytes(raw)
            pages.append({"table": table, "query": params, "file": path.name, "sha256": sha(path),
                          "requested_at_utc": requested.isoformat(), "received_at_utc": received.isoformat()})
            return raw
        alias_until = now().astimezone(NEW_YORK).date().isoformat()
        tables = normalize(roster, window, request, alias_until=alias_until)
        columns_by_table = ((*COLUMNS[0], "documented_ticker_changes"), *COLUMNS[1:])
        for name, rows, columns in zip(TABLES, tables, columns_by_table, strict=True):
            write_csv(stage / name, rows, columns)
        mark = {"month": month, "entry_utc": window["entry_utc"], "exit_utc": window["exit_utc"],
                "sealed_input_sha256": input_sha256, "received_at_utc": max(p["received_at_utc"] for p in pages),
                "provider": BASE, "alias_until": alias_until, "provider_requests": pages,
                "originals": {p["file"]: p["sha256"] for p in pages},
                "tables": {name: sha(stage / name) for name in TABLES}}
        write_json(stage / "收益来源回执.json", mark)
        read_provider_archive(stage, roster, window, mark)
        require_external_output(OUT, output)
        stage.rename(output)
    return {"month": month, "status": "OUTCOME_ORIGINALS_ARCHIVED", "provider_requests": len(pages),
            "identity": dict(Counter(r["identity_status"] for r in tables[0])), "endpoint_rows": len(tables[1]),
            "action_rows": len(tables[2]), "receipt_sha256": sha(output / "收益来源回执.json")}


def capture_one(month, path, checked, window, output):
    panel = path / "已绑定月度输入.csv"
    roster, manifest, manifest_digest = read_board_input(panel, month, require_fiscal_evidence=True)
    if (manifest["history_csv_sha256"] != checked["input_sha256"]
            or manifest_digest != checked["input_manifest_sha256"]):
        raise ValueError("Outcome roster is no longer the sealed input")
    if not output.exists():
        return capture_bundle(roster, window, month, checked["input_sha256"], output)
    receipt = output / "收益来源回执.json"
    raw = receipt.read_bytes()
    mark = json.loads(raw)
    if (mark["month"] != month or mark["entry_utc"] != window["entry_utc"] or mark["exit_utc"] != window["exit_utc"]
            or mark["sealed_input_sha256"] != checked["input_sha256"] or
            datetime.fromisoformat(mark["received_at_utc"]) > now()):
        raise ValueError("Previously archived outcomes do not match this sealed month")
    read_provider_archive(output, roster, window, mark)
    return {"month": month, "status": "EXISTING_OUTCOME_ARCHIVE_VERIFIED", "receipt_sha256": sha256(raw).hexdigest()}


def capture(schedule, monthly_root, output, month=None):
    require_external_output(OUT, schedule, monthly_root, output)
    schedule_digest = sha(schedule)
    specification = load_schedule(schedule)["specification"]
    if sha(schedule) != schedule_digest:
        raise ValueError("Registered sample schedule changed during verification")
    if now() < datetime.fromisoformat(specification["first_outcome_opening_utc"]):
        return {"status": "OUTCOMES_SEALED_UNTIL_REGISTERED_EXIT", "outcomes_read": False}
    ready = {}
    for planned in specification["windows"]:
        path = monthly_root / f"{planned}-月末归档" / "结果"
        if (path / "独立复查输入封存.json").is_file():
            checked = seal(planned, path, schedule)
            if checked["status"] == "SEALED_INPUTS_READY":
                if checked["schedule_sha256"] != schedule_digest:
                    raise ValueError(f"{planned} monthly input seal used a different sample schedule")
                ready[planned] = (path, checked)
    if len(ready) < specification["thresholds"]["minimum_months"]:
        return {"status": "INSUFFICIENT_SEALED_MONTHS", "outcomes_read": False}
    if month is not None and month not in ready:
        return {"status": "NO_READY_SEAL_FOR_MONTH", "month": month, "outcomes_read": False}
    selected = [month] if month is not None else list(ready)
    results = []
    for planned in selected:
        if sha(schedule) != schedule_digest:
            raise ValueError("Registered sample schedule changed during outcome acquisition")
        results.append(capture_one(planned, *ready[planned], specification["windows"][planned], output / planned))
    return {"status": "OUTCOME_ACQUISITION_COMPLETE", "months": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for parameter in ("schedule", "monthly-root", "output"):
        parser.add_argument("--" + parameter, type=Path, required=True)
    parser.add_argument("--month", help="Omit to collect or re-verify every sealed month")
    args = parser.parse_args()
    print(json.dumps(capture(args.schedule, args.monthly_root, args.output, args.month), ensure_ascii=False))


if __name__ == "__main__":
    main()
