"""Record original price-feature pages and receipt times for a monthly decision."""

import argparse
import csv
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
from math import isfinite
import os
from pathlib import Path
from shutil import rmtree
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from fsds_coverage import OUT, RULE_FILE, external_output_lock, require_external_output
from history import inputs, sha
from independent_inputs import load_prices
from latest_month_inputs import month_windows
from research import load_rule

ENDPOINT = "https://api.sharadar.com/v1.0/data/stocks"
FIELDS = ("ticker", "date", "high", "low", "close", "closeadj", "volume", "lastupdated")
TEXT_FIELDS = {"ticker", "date", "lastupdated"}
SCHEMA = pa.schema([(field, pa.string() if field in TEXT_FIELDS else pa.float64()) for field in FIELDS])
PAGE_SIZE = 10_000
NASDAQ_SOURCES = ["https://www.nasdaq.com/docs/2027-trading-calendar",
                  "https://www.nasdaq.com/market-activity/stock-market-holiday-schedule"]
# The two orange symbol types on the official U.S. equities calendar.
NASDAQ_2027_CLOSED = frozenset(date(2027, month, day) for month, day in (
    (1, 1), (1, 18), (2, 15), (3, 26), (5, 31), (6, 18), (7, 5), (9, 6), (11, 25), (12, 24),
))
NASDAQ_2027_EARLY = frozenset({date(2027, 11, 26)})
NEW_YORK = ZoneInfo("America/New_York")


class QuoteWindowElapsed(ValueError):
    """The missing page can no longer be acquired for this monthly decision."""


class CalendarWindowUnavailable(ValueError):
    """The reviewed trading calendar cannot supply the full monthly window."""


class QuoteRequestTemporary(RuntimeError):
    """A temporary provider error left a date pending."""


class QuoteDatesPending(ValueError):
    def __init__(self, dates, errors=None):
        self.dates = tuple(dates)
        self.errors = errors or {}
        super().__init__(f"The provider has not supplied prices for {', '.join(self.dates)}")


def now():
    return datetime.now(timezone.utc)


def capture_calendar():
    calendar = inputs.calendar().copy()
    has_2027_basis = date(2026, 12, 31) in calendar
    if has_2027_basis:
        # Keep the registered 2027 source stable as the shared calendar advances.
        calendar = {day: hours for day, hours in calendar.items() if day.year != 2027}
        start = date(2027, 1, 1)
        for offset in range((date(2028, 1, 1) - start).days):
            day = start + timedelta(days=offset)
            if day.weekday() >= 5 or day in NASDAQ_2027_CLOSED:
                continue
            end_hour = 13 if day in NASDAQ_2027_EARLY else 16
            calendar[day] = tuple(datetime.combine(day, t, NEW_YORK).astimezone(timezone.utc)
                                  for t in (time(9, 30), time(end_hour)))
    return calendar, has_2027_basis


def capture_plan(month):
    load_rule(require_frozen=True)
    calendar, has_2027_basis = capture_calendar()
    try:
        _, windows = month_windows(calendar, [month])
    except (KeyError, IndexError) as exc:
        raise CalendarWindowUnavailable(
            f"The reviewed calendar lacks the complete input window or cutoff for {month}"
        ) from exc
    window = windows[month]
    snapshot, cutoff = window["snapshot_day"], window["cutoff"]
    liquidity, momentum = (window[field] for field in ("liquidity_dates", "momentum_dates"))
    if len(liquidity) != 60 or len(momentum) != 12 or max(liquidity) != snapshot or max(momentum) >= snapshot:
        raise ValueError("Input sessions differ from the frozen monthly rule")
    return {
        "month": month, "month_end": snapshot.isoformat(), "month_end_close_utc": calendar[snapshot][1].isoformat(),
        "decision_cutoff_utc": cutoff.isoformat(), "liquidity_dates": [day.isoformat() for day in liquidity],
        "momentum_dates": [day.isoformat() for day in momentum],
        "quote_dates": [day.isoformat() for day in sorted(set(liquidity) | set(momentum))],
        "calendar_cutoff_sources": NASDAQ_SOURCES if has_2027_basis and cutoff.astimezone(NEW_YORK).year == 2027 else [],
        "rule_sha256": sha(RULE_FILE),
    }


def query(day, offset):
    return {"format": "csv", "fields": ",".join(FIELDS), "from": day, "to": day,
            "sort": "ticker.asc", "limit": PAGE_SIZE, "skip": offset}


def parse_page(raw, day, seen, received):
    if received.utcoffset() is None:
        raise ValueError(f"Quote receipt lacks a timezone for {day}")
    trade_day = date.fromisoformat(day)
    receipt_day = received.astimezone(timezone.utc).date()
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if tuple(reader.fieldnames or ()) != FIELDS:
        raise ValueError(f"Unexpected source columns for {day}")
    rows = []
    for row in reader:
        ticker = row["ticker"]
        if row["date"] != day or not ticker or ticker in seen or None in row or any(v is None for v in row.values()):
            raise ValueError(f"Unexpected date, row shape, or repeated ticker in {day}")
        update = row["lastupdated"]
        if update:
            try:
                updated_day = date.fromisoformat(update)
            except ValueError:
                raise ValueError(f"Invalid quote update date for {ticker} on {day}") from None
            if updated_day.isoformat() != update or not trade_day <= updated_day <= receipt_day:
                raise ValueError(f"Quote update date contradicts trade or receipt date for {ticker} on {day}")
        for field in FIELDS:
            if field in TEXT_FIELDS or not row[field]:
                row[field] = row[field] or None
                continue
            try:
                number = float(row[field])
            except ValueError:
                raise ValueError(f"Invalid quote {field} for {ticker} on {day}") from None
            if not isfinite(number):
                raise ValueError(f"Non-finite quote {field} for {ticker} on {day}")
            row[field] = number
        seen.add(ticker)
        rows.append(row)
    if len(rows) > PAGE_SIZE:
        raise ValueError(f"Vendor page exceeded the declared limit for {day}")
    return rows


def get_page(day, offset, credential):
    url = ENDPOINT + "?" + urlencode({**query(day, offset), "api_key": credential})
    started = now()
    try:
        with urlopen(Request(url, headers={"Accept": "text/csv", "User-Agent": "Quant monthly archive"}),
                     timeout=25) as response:
            raw = response.read()
    except HTTPError as exc:
        error = f"Sharadar HTTP {exc.code} for {day}, page offset {offset}"
        if exc.code in (408, 500, 502, 504) and not exc.headers.get("Retry-After"):
            raise QuoteRequestTemporary(error) from None
        raise RuntimeError(error) from None
    except TimeoutError:
        raise QuoteRequestTemporary(f"Sharadar request timed out for {day}, page offset {offset}") from None
    except URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise QuoteRequestTemporary(f"Sharadar request timed out for {day}, page offset {offset}") from None
        raise RuntimeError(f"Sharadar connection failed for {day}, page offset {offset}") from None
    return raw, started, now()


def classify(plan, pages):
    close = datetime.fromisoformat(plan["month_end_close_utc"])
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    clocks = [(datetime.fromisoformat(p["requested_at_utc"]), datetime.fromisoformat(p["received_at_utc"]))
              for p in pages]
    if not clocks or any(requested < close or received < requested for requested, received in clocks):
        raise ValueError("Pages have invalid capture times")
    if max(received for _, received in clocks) > cutoff:
        return "DIAGNOSTIC_RECEIVED_AFTER_CUTOFF"
    return "RECEIVED_BY_DECISION_CUTOFF"


def month_end_quote_release(plan):
    day = date.fromisoformat(plan["month_end"])
    return datetime.combine(day, time(17, 30), NEW_YORK).astimezone(timezone.utc)


def classify_quote_pages(plan, pages):
    release = month_end_quote_release(plan)
    if any(p["date"] == plan["month_end"] and datetime.fromisoformat(p["requested_at_utc"]) < release
           for p in pages):
        raise ValueError("Month-end quotes were requested before the vendor's first scheduled release")
    return classify(plan, pages)


def checkpoint_path(output):
    return output.parent / f".{output.name}.quote-checkpoint"


def write_checkpoint(path, contents):
    with path.open("wb") as stream:
        stream.write(contents)
        stream.flush()
        os.fsync(stream.fileno())


def read_day(folder, day, pages):
    """Check that the original bytes cover the entire date in pagination order."""
    if not pages:
        raise ValueError(f"No quote page receipt for {day}")
    seen = set()
    for index, page in enumerate(pages):
        offset = index * PAGE_SIZE
        file = f"{day}-{offset:06d}.csv"
        if page["date"] != day or page["file"] != file or page["query"] != query(day, offset):
            raise ValueError(f"The recorded request does not match the page for {day}")
        raw = (folder / file).read_bytes()
        if len(raw) != page["bytes"] or sha256(raw).hexdigest() != page["sha256"]:
            raise ValueError(f"Original quote page changed: {file}")
        received = datetime.fromisoformat(page["received_at_utc"])
        records = parse_page(raw, day, seen, received)
        if len(records) != page["rows"] or (len(records) == PAGE_SIZE) != (index < len(pages) - 1):
            raise ValueError(f"Incomplete page evidence for {day}")
        yield page, records
    if not seen:
        raise ValueError(f"No recorded provider quotes for {day}")


def save_day(day, destination, plan, credential, diagnostic_late):
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    with TemporaryDirectory(prefix=".quote-day-", dir=destination.parent) as temporary:
        folder = Path(temporary) / day
        folder.mkdir()
        seen, offset, pages = set(), 0, []
        while True:
            if now() > cutoff and not diagnostic_late:
                raise QuoteWindowElapsed(f"The cutoff passed before acquiring all pages for {day}")
            raw, requested, received = get_page(day, offset, credential)
            if received > cutoff and not diagnostic_late:
                raise QuoteWindowElapsed(f"The quote response for {day}, page offset {offset}, arrived after the cutoff")
            try:
                count = len(parse_page(raw, day, seen, received))
            except ValueError as exc:
                raise QuoteRequestTemporary(f"Invalid quote page for {day}, offset {offset}: {exc}") from exc
            if count == 0 and not seen:
                raise QuoteDatesPending((day,))
            require_external_output(OUT, destination)
            file = folder / f"{day}-{offset:06d}.csv"
            write_checkpoint(file, raw)
            pages.append({
                "date": day, "file": file.name, "sha256": sha(file), "bytes": len(raw), "rows": count,
                "requested_at_utc": requested.isoformat(), "received_at_utc": received.isoformat(),
                "query": query(day, offset),
            })
            if count < PAGE_SIZE:
                break
            offset += count
        classify_quote_pages(plan, pages)
        write_checkpoint(folder / "PAGES.json", (json.dumps(pages, ensure_ascii=False) + "\n").encode())
        require_external_output(OUT, destination)
        folder.rename(destination)


def assemble(month, output, checkpoint, plan, diagnostic_late):
    with TemporaryDirectory(prefix=".monthly-quotes-", dir=output.parent) as temporary:
        result = Path(temporary) / "capture"
        result.mkdir()
        pages = []
        parquet = result / "quotes.parquet"
        with pq.ParquetWriter(parquet, SCHEMA) as writer:
            for day in plan["quote_dates"]:
                folder = checkpoint / day
                evidence = json.loads((folder / "PAGES.json").read_text())
                for page, data in read_day(folder, day, evidence):
                    os.link(folder / page["file"], result / page["file"])
                    pages.append(page)
                    if data:
                        writer.write_table(pa.Table.from_pylist(data, schema=SCHEMA))
        status = classify_quote_pages(plan, pages)
        if status == "DIAGNOSTIC_RECEIVED_AFTER_CUTOFF" and not diagnostic_late:
            raise QuoteWindowElapsed("A quote response arrived after the cutoff; preserve it for diagnostics only")
        receipt = {
            "plan": plan, "endpoint": ENDPOINT, "fields": FIELDS, "outcomes_read": False,
            "status": status, "quote_pages": pages,
            "parquet_sha256": sha(parquet), "total_rows": sum(p["rows"] for p in pages),
        }
        (result / "RECEIPT.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        require_external_output(OUT, output)
        summary = verify(month, result)
        result.rename(output)
        return summary


def capture(month, output, *, diagnostic_late=False):
    require_external_output(OUT, output)
    plan = capture_plan(month)
    started = now()
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"])
    if started < datetime.fromisoformat(plan["month_end_close_utc"]):
        raise ValueError(f"The {month} month-end market session has not closed")
    output = output.resolve()
    checkpoint = checkpoint_path(output)
    if started > cutoff and not diagnostic_late and not checkpoint.exists():
        raise QuoteWindowElapsed(f"The {month} decision cutoff passed before quote capture")
    output.parent.mkdir(parents=True, exist_ok=True)
    with external_output_lock(output.parent / f".{output.name}.quote.lock"):
        if output.exists():
            raise FileExistsError(f"Capture already exists at {output}")
        require_external_output(OUT, checkpoint)
        contract = {"plan": plan, "endpoint": ENDPOINT, "fields": list(FIELDS), "page_size": PAGE_SIZE}
        if not checkpoint.exists():
            with TemporaryDirectory(prefix=".quote-checkpoint-", dir=output.parent) as temporary:
                stage = Path(temporary) / "checkpoint"
                stage.mkdir()
                write_checkpoint(stage / "INTENT.json", (json.dumps(contract, ensure_ascii=False) + "\n").encode())
                stage.rename(checkpoint)
        elif json.loads((checkpoint / "INTENT.json").read_text()) != contract:
            raise ValueError("Quote checkpoint belongs to a different capture plan")

        credential = None
        pending = []
        errors = {}
        for day in reversed(plan["quote_dates"]):
            destination = checkpoint / day
            if destination.exists():
                evidence = json.loads((destination / "PAGES.json").read_text())
                for _ in read_day(destination, day, evidence):
                    pass
                if classify_quote_pages(plan, evidence) == "DIAGNOSTIC_RECEIVED_AFTER_CUTOFF" and not diagnostic_late:
                    raise QuoteWindowElapsed("Quote checkpoint contains a late response")
                continue
            if now() > cutoff and not diagnostic_late:
                raise QuoteWindowElapsed(f"The cutoff passed with no finished quote checkpoint for {day}")
            if day == plan["month_end"] and now() < month_end_quote_release(plan):
                pending.append(day)
                continue
            if credential is None:
                credential = (Path.home() / ".config/quant-research/sharadar.key").read_text().strip()
                if not credential:
                    raise ValueError("Sharadar credential is empty")
            try:
                save_day(day, destination, plan, credential, diagnostic_late)
            except QuoteDatesPending:
                pending.append(day)
            except QuoteRequestTemporary as exc:
                pending.append(day)
                errors[day] = str(exc)

        if pending:
            if now() > cutoff and not diagnostic_late:
                raise QuoteWindowElapsed(f"The cutoff passed with incomplete dates: {', '.join(sorted(pending))}")
            raise QuoteDatesPending(sorted(pending), errors)
        summary = assemble(month, output, checkpoint, plan, diagnostic_late)
        require_external_output(OUT, checkpoint)
        rmtree(checkpoint)
        return summary


def verify(month, folder):
    receipt_path, parquet_path = folder / "RECEIPT.json", folder / "quotes.parquet"
    require_external_output(OUT, folder, receipt_path, parquet_path)
    plan = capture_plan(month)
    receipt_bytes = receipt_path.read_bytes()
    receipt = json.loads(receipt_bytes)
    pages = receipt["quote_pages"]
    if any(Path(page["file"]).name != page["file"] for page in pages):
        raise ValueError("Quote page must use its original filename inside the archive")
    require_external_output(OUT, *(folder / page["file"] for page in pages))
    parquet = parquet_path.read_bytes()
    if (receipt["plan"] != plan or receipt["endpoint"] != ENDPOINT or tuple(receipt["fields"]) != FIELDS
            or receipt["outcomes_read"] is not False or receipt["status"] != classify_quote_pages(plan, pages)
            or sha256(parquet).hexdigest() != receipt["parquet_sha256"]
            or set(plan["quote_dates"]) != {p["date"] for p in pages}):
        raise ValueError("Capture receipt disagrees with the input plan, page clocks or parquet")
    quotes = pq.ParquetFile(pa.BufferReader(parquet))
    if quotes.schema_arrow != SCHEMA:
        raise ValueError("Unexpected columns in the captured parquet")
    groups = iter(range(quotes.num_row_groups))
    count = 0
    for day in plan["quote_dates"]:
        matching = [p for p in pages if p["date"] == day]
        for page, records in read_day(folder, day, matching):
            if records:
                group = next(groups, None)
                if group is None or not quotes.read_row_group(group).equals(pa.Table.from_pylist(records, schema=SCHEMA)):
                    raise ValueError(f"Parquet data differs from the original page: {page['file']}")
            count += len(records)
    if next(groups, None) is not None or count != receipt["total_rows"] or count != quotes.metadata.num_rows:
        raise ValueError("Quote or page count does not match the input plan")
    return {
        "month": month, "status": receipt["status"], "quote_dates": len(plan["quote_dates"]), "rows": count,
        "receipt_sha256": sha256(receipt_bytes).hexdigest(), "parquet_sha256": receipt["parquet_sha256"],
        "decision_cutoff_utc": plan["decision_cutoff_utc"], "outcomes_read": False,
    }


def load_captured_market(month, folder, permatickers, *, projection=None):
    """Use verified receipt times for every value consumed by the existing price calculations."""
    summary = verify(month, folder)
    receipt_bytes = (folder / "RECEIPT.json").read_bytes()
    if sha256(receipt_bytes).hexdigest() != summary["receipt_sha256"]:
        raise ValueError("Capture receipt changed during readback")
    receipt = json.loads(receipt_bytes)
    received = {}
    for page in receipt["quote_pages"]:
        day = date.fromisoformat(page["date"])
        instant = datetime.fromisoformat(page["received_at_utc"])
        received[day] = max(received.get(day, instant), instant)
    parquet = (folder / "quotes.parquet").read_bytes()
    if sha256(parquet).hexdigest() != summary["parquet_sha256"]:
        raise ValueError("Captured quote data changed during readback")
    market = load_prices(pa.BufferReader(parquet), set(permatickers), set(received), received, projection=projection)
    return market, summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "capture", "verify"))
    parser.add_argument("--month", required=True)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--diagnostic-late", action="store_true")
    args = parser.parse_args()
    if args.action != "plan" and args.directory is None:
        parser.error("--directory is required for capture and verify")
    if args.action != "capture" and args.diagnostic_late:
        parser.error("--diagnostic-late is available only for capture")
    if args.action == "capture":
        result = capture(args.month, args.directory, diagnostic_late=args.diagnostic_late)
    elif args.action == "verify":
        result = verify(args.month, args.directory)
    else:
        result = capture_plan(args.month)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
