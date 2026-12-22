"""Archive a Nasdaq directory and match it to the frozen Nasdaq common-stock universe."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
from shutil import rmtree
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from fiscal_clock import NY
from fsds_coverage import OUT, external_output_lock, require_external_output
from history import inputs, sha, write_csv
from monthly_quote_capture import capture_plan, now, write_checkpoint

DIRECTORY = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
METADATA = "https://api.sharadar.com/v1.0/data/tickers"
NASDAQ_FIELDS = ("Symbol", "Security Name", "Market Category", "Test Issue", "Financial Status",
                 "Round Lot Size", "ETF", "NextShares")
FIELDS = ("ticker", "permaticker", "name", "exchange", "category", "isdelisted",
          "firstpricedate", "lastpricedate", "lastupdated")
PAGE_SIZE = 10_000
UNIT_CLASSIFICATION = "NASDAQ_EXPLICIT_UNITS"


def fetch(url, source):
    requested = now()
    try:
        with urlopen(Request(url, headers={"User-Agent": "Quant monthly source archive"}), timeout=35) as response:
            raw = response.read()
    except HTTPError as exc:
        raise RuntimeError(f"{source} HTTP {exc.code}") from None
    except (TimeoutError, URLError):
        raise RuntimeError(f"{source} connection failed") from None
    return raw, requested, now()


def parse_directory(raw):
    reader = csv.reader(StringIO(raw.decode("utf-8-sig")), delimiter="|")
    if tuple(next(reader, ())) != NASDAQ_FIELDS:
        raise ValueError("Unexpected Nasdaq directory schema")
    directory, stamp = {}, None
    for cells in reader:
        if len(cells) != len(NASDAQ_FIELDS) or stamp is not None:
            raise ValueError("Unexpected Nasdaq row width or data after the source timestamp")
        symbol = cells[0]
        if symbol.startswith("File Creation Time: "):
            if any(cells[1:]):
                raise ValueError("Unexpected Nasdaq directory footer")
            stamp = datetime.strptime(symbol.removeprefix("File Creation Time: "), "%m%d%Y%H:%M").replace(tzinfo=NY)
            continue
        if not symbol or symbol in directory or any(cells[i] not in {"Y", "N"} for i in (3, 6, 7)):
            raise ValueError("Missing or duplicate Nasdaq symbol, or invalid security flags")
        directory[symbol] = dict(zip(NASDAQ_FIELDS, cells))
    if stamp is None or not directory:
        raise ValueError("Missing directory rows or source timestamp")
    return directory, stamp


def parse_metadata(raw):
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if tuple(reader.fieldnames or ()) != FIELDS:
        raise ValueError("Unexpected Sharadar ticker metadata schema")
    rows = list(reader)
    for row in rows:
        if (None in row or any(value is None for value in row.values())
                or not row["ticker"] or not row["permaticker"].isdigit() or row["isdelisted"] not in {"Y", "N"}):
            raise ValueError("Invalid Sharadar security metadata")
        for field in ("firstpricedate", "lastpricedate", "lastupdated"):
            if row[field]:
                date.fromisoformat(row[field])
    if len(rows) > PAGE_SIZE:
        raise ValueError("Unexpected Sharadar metadata page size")
    return rows


def decide(directory, vendors, asof, *, exclude_explicit_units=False):
    if directory and directory["Test Issue"] == "Y":
        return "EXCLUDED_TEST_ISSUE"
    if directory and (directory["ETF"] == "Y" or directory["NextShares"] == "Y"):
        return "EXCLUDED_FUND"
    if directory and exclude_explicit_units:
        _, separator, issue = directory["Security Name"].rpartition(" - ")
        if separator and issue.strip().casefold() in {"unit", "units"}:
            return "EXCLUDED_LISTED_UNIT"
    if len(vendors) != 1:
        return "UNKNOWN_NO_STABLE_ID" if not vendors else "UNKNOWN_AMBIGUOUS_SYMBOL"
    row = vendors[0]
    if row["category"] and row["category"] not in inputs.CENSUS_CATEGORIES:
        return "EXCLUDED_SECURITY_CATEGORY"
    if directory is None:
        return "UNKNOWN_ABSENT_FROM_NASDAQ_DIRECTORY"
    if row["isdelisted"] != "N" or row["exchange"] != "NASDAQ":
        return "UNKNOWN_LISTING_CONFLICT"
    if not row["category"] or not row["firstpricedate"] or row["firstpricedate"] > asof:
        return "UNKNOWN_CATEGORY_OR_TRADE_HISTORY"
    return "ELIGIBLE_OBSERVED"


def evidence(directory, metadata, asof, *, exclude_explicit_units=False):
    by_symbol = defaultdict(list)
    identities = set()
    for row in metadata:
        if row["permaticker"] in identities:
            raise ValueError("Duplicate stable security ID in Sharadar stocks metadata")
        identities.add(row["permaticker"])
        by_symbol[row["ticker"]].append(row)
    pool = set(directory) | {r["ticker"] for r in metadata if r["exchange"] == "NASDAQ"
                             and r["isdelisted"] == "N" and r["category"] in inputs.CENSUS_CATEGORIES}
    result = []
    for symbol in sorted(pool):
        listing, vendors = directory.get(symbol), by_symbol[symbol]
        row = vendors[0] if len(vendors) == 1 else {}
        pid = row.get("permaticker", "")
        result.append({
            "symbol": symbol, "security_id": "SHARADAR:" + pid if pid else "",
            "directory_name": listing["Security Name"] if listing else "",
            "financial_status": listing["Financial Status"] if listing else "",
            "market_category": listing["Market Category"] if listing else "",
            "vendor_name": row.get("name", ""), "vendor_category": row.get("category", ""),
            "vendor_exchange": row.get("exchange", ""), "vendor_delisted": row.get("isdelisted", ""),
            "vendor_first_price_date": row.get("firstpricedate", ""), "vendor_last_price_date": row.get("lastpricedate", ""),
            "vendor_updated_date": row.get("lastupdated", ""), "asof_date": asof,
            "decision": decide(listing, vendors, asof, exclude_explicit_units=exclude_explicit_units),
        })
    return result


def clocks(plan, files, stamp):
    observed = [(datetime.fromisoformat(f["requested_at_utc"]), datetime.fromisoformat(f["received_at_utc"]))
                for f in files]
    if not observed or any(a.utcoffset() is None or b.utcoffset() is None or a > b for a, b in observed):
        raise ValueError("Invalid source request or receipt clocks")
    directory_received = observed[0][1]
    if stamp > directory_received:
        raise ValueError("Nasdaq directory timestamp is future-dated")
    if plan is None:
        if stamp.date() != directory_received.astimezone(NY).date():
            raise ValueError("Current Nasdaq source check found a directory from a different session")
        return "CURRENT_SOURCE_DIAGNOSTIC"
    close, cutoff = (datetime.fromisoformat(plan[key]) for key in ("month_end_close_utc", "decision_cutoff_utc"))
    if stamp < close or stamp.date().isoformat() != plan["month_end"]:
        raise ValueError("Nasdaq directory is not from the closed month-end session")
    if any(a < close or b > cutoff for a, b in observed):
        raise ValueError("Monthly eligibility inputs were not acquired within the decision window")
    return "MONTH_END_SOURCE_OBSERVED"


def page_query(offset):
    return {"format": "csv", "table": "stocks", "fields": ",".join(FIELDS),
            "sort": "permaticker.asc", "limit": PAGE_SIZE, "skip": offset}


def read_sources(folder, receipt, plan):
    classification = receipt.get("unit_classification")
    if (classification not in (None, UNIT_CLASSIFICATION)
            or (plan is not None and plan["month"] >= "2026-12" and classification is None)):
        raise ValueError("Eligibility receipt lacks the required Nasdaq unit classification")
    files = receipt["files"]
    if not files or files[0]["file"] != "nasdaqlisted.txt" or files[0]["query"] is not None:
        raise ValueError("Missing original Nasdaq directory receipt")
    data = []
    directory, stamp = None, None
    for index, entry in enumerate(files):
        filename = "nasdaqlisted.txt" if index == 0 else f"tickers-{index - 1:03d}.csv"
        expected_query = None if index == 0 else page_query((index - 1) * PAGE_SIZE)
        if entry["file"] != filename or entry["query"] != expected_query:
            raise ValueError(f"Unexpected source request for {filename}")
        raw = (folder / filename).read_bytes()
        if len(raw) != entry["bytes"] or sha256(raw).hexdigest() != entry["sha256"]:
            raise ValueError(f"Changed source file {filename}")
        if index == 0:
            directory, stamp = parse_directory(raw)
            count = len(directory)
        else:
            rows = parse_metadata(raw)
            count = len(rows)
            if (count == PAGE_SIZE) != (index < len(files) - 1):
                raise ValueError("Incomplete Sharadar metadata page sequence")
            data.extend(rows)
        if entry["rows"] != count:
            raise ValueError(f"Unexpected source count in {filename}")
    if not data:
        raise ValueError("Missing Sharadar metadata")
    rows = evidence(directory, data, stamp.date().isoformat(), exclude_explicit_units=classification is not None)
    return rows, {
        "status": clocks(plan, files, stamp), "directory_created_at": stamp.isoformat(),
        "directory_rows": len(directory), "vendor_rows": len(data),
        "decisions": dict(Counter(r["decision"] for r in rows)), "outcomes_read": False,
    }


def read_verified(folder):
    require_external_output(OUT, folder)
    receipt_bytes = (folder / "RECEIPT.json").read_bytes()
    receipt = json.loads(receipt_bytes)
    month = receipt["month"]
    plan = capture_plan(month) if month else None
    if receipt["plan"] != plan or receipt["sources"] != [DIRECTORY, METADATA]:
        raise ValueError("Eligibility receipt does not match the source plan")
    expected, proof = read_sources(folder, receipt, plan)
    evidence_bytes = (folder / "资格逐股依据.csv").read_bytes()
    actual = list(csv.DictReader(StringIO(evidence_bytes.decode("utf-8-sig"), newline="")))
    if (actual != expected or receipt["proof"] != proof
            or sha256(evidence_bytes).hexdigest() != receipt["evidence_sha256"]):
        raise ValueError("Eligibility evidence does not match the raw source files")
    return actual, {**proof, "receipt_sha256": sha256(receipt_bytes).hexdigest()}


def verify(folder):
    return read_verified(folder)[1]


def save_source(folder, filename, query, raw, requested, received, count):
    require_external_output(OUT, folder)
    path = folder / filename
    write_checkpoint(path, raw)
    return {"file": filename, "query": query, "sha256": sha(path), "bytes": len(raw), "rows": count,
            "requested_at_utc": requested.isoformat(), "received_at_utc": received.isoformat()}


class NasdaqDirectoryUnavailable(ValueError):
    def __init__(self, expected, observed):
        self.expected = expected
        self.observed = observed
        self.status = "ELIGIBILITY_DIRECTORY_ROLLED" if observed.date().isoformat() > expected else "ELIGIBILITY_DIRECTORY_PENDING"
        super().__init__(f"Nasdaq did not return the closed {expected} directory. Observed {observed.isoformat()}")


class EligibilityWindowElapsed(ValueError):
    """A required eligibility source missed the monthly decision cutoff."""


def directory_snapshot(stage, checkpoint, plan):
    filename = "nasdaqlisted.txt"
    if checkpoint is not None and checkpoint.exists():
        receipt = checkpoint / "RECEIPT.json"
        original = checkpoint / filename
        require_external_output(OUT, checkpoint, receipt, original)
        payload = json.loads(receipt.read_text())
        entry = payload["source"]
        raw = original.read_bytes()
        listing, stamp = parse_directory(raw)
        if (payload["plan"] != plan or entry["file"] != filename or entry["query"] is not None
                or entry["bytes"] != len(raw) or entry["rows"] != len(listing)
                or entry["sha256"] != sha256(raw).hexdigest()):
            raise ValueError("Nasdaq directory checkpoint differs from its receipt or monthly plan")
        clocks(plan, [entry], stamp)
        require_external_output(OUT, stage)
        (stage / filename).write_bytes(raw)
        if sha(stage / filename) != entry["sha256"]:
            raise ValueError("Nasdaq directory checkpoint changed while being copied")
        return entry

    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"]) if plan else None
    if cutoff is not None and now() > cutoff:
        raise EligibilityWindowElapsed("The cutoff passed before the Nasdaq directory request")
    raw, requested, received = fetch(DIRECTORY, "Nasdaq directory")
    if cutoff is not None and received > cutoff:
        raise EligibilityWindowElapsed("The Nasdaq directory arrived after the decision cutoff")
    listing, stamp = parse_directory(raw)
    if plan and stamp <= received and requested <= received:
        expected = plan["month_end"]
        if stamp.date().isoformat() != expected or stamp < datetime.fromisoformat(plan["month_end_close_utc"]):
            raise NasdaqDirectoryUnavailable(expected, stamp)
    entry = save_source(stage, filename, None, raw, requested, received, len(listing))
    clocks(plan, [entry], stamp)
    if checkpoint is not None:
        with TemporaryDirectory(prefix=".nasdaq-directory-", dir=checkpoint.parent) as temporary:
            saved = Path(temporary) / "snapshot"
            saved.mkdir()
            (saved / filename).write_bytes(raw)
            (saved / "RECEIPT.json").write_text(json.dumps({"plan": plan, "source": entry}) + "\n")
            require_external_output(OUT, checkpoint)
            saved.rename(checkpoint)
    return entry


def eligibility_checkpoint_path(folder):
    return folder.with_name(f".{folder.name}.eligibility-sources")


def eligibility_directory_checkpoint_path(folder):
    return folder.with_name(f".{folder.name}.nasdaq-directory")


def capture(folder, month):
    require_external_output(OUT, folder)
    plan = capture_plan(month) if month else None
    if plan and now() < datetime.fromisoformat(plan["month_end_close_utc"]):
        raise ValueError("Month-end eligibility capture is outside the decision window")
    folder = folder.resolve()
    folder.parent.mkdir(parents=True, exist_ok=True)
    lock_path = folder.parent / f".{folder.name}.eligibility.lock"
    with external_output_lock(lock_path):
        return capture_locked(folder, month, plan)


def capture_locked(folder, month, plan):
    require_external_output(OUT, folder)
    if folder.exists():
        raise FileExistsError(f"Eligibility capture already exists at {folder}")
    checkpoint = eligibility_directory_checkpoint_path(folder) if plan else None
    complete = eligibility_checkpoint_path(folder) if plan else None
    cutoff = datetime.fromisoformat(plan["decision_cutoff_utc"]) if plan else None
    if cutoff is not None and now() > cutoff and not (complete.exists() or checkpoint.exists()):
        raise EligibilityWindowElapsed("The cutoff passed before all eligibility originals were archived")
    if complete is not None and not complete.exists():
        with TemporaryDirectory(prefix=".eligibility-sources-", dir=folder.parent) as temporary:
            sources = Path(temporary) / "sources"
            sources.mkdir()
            receipt = collect_sources(sources, checkpoint, month, plan, cutoff)
            read_sources(sources, receipt, plan)
            write_checkpoint(sources / "RECEIPT.json", (json.dumps(receipt) + "\n").encode())
            require_external_output(OUT, complete)
            sources.rename(complete)
    with TemporaryDirectory(prefix=".monthly-eligibility-", dir=folder.parent) as temporary:
        stage = Path(temporary) / "capture"
        stage.mkdir()
        if complete is None:
            receipt = collect_sources(stage, None, month, plan, cutoff)
            rows, proof = read_sources(stage, receipt, plan)
        else:
            receipt = json.loads((complete / "RECEIPT.json").read_text())
            if (receipt["month"] != month or receipt["plan"] != plan
                    or receipt["sources"] != [DIRECTORY, METADATA]):
                raise ValueError("Eligibility checkpoint differs from its monthly plan")
            rows, proof = read_sources(complete, receipt, plan)
            for entry in receipt["files"]:
                filename = entry["file"]
                os.link(complete / filename, stage / filename)
        result = stage / "资格逐股依据.csv"
        write_csv(result, rows)
        receipt.update(proof=proof, evidence_sha256=sha(result))
        (stage / "RECEIPT.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        summary = verify(stage)
        require_external_output(OUT, folder)
        stage.rename(folder)
        if complete is not None:
            require_external_output(OUT, complete)
            rmtree(complete)
        if checkpoint is not None and checkpoint.exists():
            require_external_output(OUT, checkpoint)
            rmtree(checkpoint)
        return summary


def reuse_metadata_page(page, filename, query, stage, plan, directory_entry, stamp):
    receipt, original = page / "RECEIPT.json", page / filename
    require_external_output(OUT, page, receipt, original, stage)
    entry = json.loads(receipt.read_text())
    raw = original.read_bytes()
    if (entry["file"] != filename or entry["query"] != query or entry["bytes"] != len(raw)
            or entry["sha256"] != sha256(raw).hexdigest() or entry["rows"] != len(parse_metadata(raw))):
        raise ValueError(f"Sharadar metadata checkpoint differs from its receipt: {filename}")
    clocks(plan, [directory_entry, entry], stamp)
    os.link(original, stage / filename)
    return entry


def save_metadata_page(page, stage, filename, query, raw, requested, received, count):
    if page is None:
        return save_source(stage, filename, query, raw, requested, received, count)
    require_external_output(OUT, page, stage)
    with TemporaryDirectory(prefix=".metadata-page-", dir=page.parent) as temporary:
        staged = Path(temporary) / "page"
        staged.mkdir()
        entry = save_source(staged, filename, query, raw, requested, received, count)
        write_checkpoint(staged / "RECEIPT.json", (json.dumps(entry) + "\n").encode())
        require_external_output(OUT, page)
        staged.rename(page)
    os.link(page / filename, stage / filename)
    return entry


def collect_sources(stage, checkpoint, month, plan, cutoff):
    files = [directory_snapshot(stage, checkpoint, plan)]
    _, stamp = parse_directory((stage / "nasdaqlisted.txt").read_bytes())
    key = None
    index = 0
    while True:
        filename = f"tickers-{index:03d}.csv"
        page = checkpoint / f"metadata-{index:03d}" if checkpoint is not None else None
        query = page_query(index * PAGE_SIZE)
        if page is not None and page.exists():
            entry = reuse_metadata_page(page, filename, query, stage, plan, files[0], stamp)
        else:
            if cutoff is not None and now() > cutoff:
                raise EligibilityWindowElapsed("The cutoff passed before the next Sharadar metadata request")
            if key is None:
                key = (Path.home() / ".config/quant-research/sharadar.key").read_text().strip()
                if not key:
                    raise ValueError("Sharadar credential is empty")
            url = METADATA + "?" + urlencode({**query, "api_key": key})
            raw, requested, received = fetch(url, "Sharadar security metadata")
            if cutoff is not None and received > cutoff:
                raise EligibilityWindowElapsed("Sharadar security metadata arrived after the decision cutoff")
            clocks(plan, [files[0], {"requested_at_utc": requested.isoformat(),
                                     "received_at_utc": received.isoformat()}], stamp)
            entry = save_metadata_page(page, stage, filename, query, raw, requested, received, len(parse_metadata(raw)))
        files.append(entry)
        if entry["rows"] < PAGE_SIZE:
            break
        index += 1
    return {"month": month, "plan": plan, "sources": [DIRECTORY, METADATA], "files": files,
            "unit_classification": UNIT_CLASSIFICATION}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("capture", "probe", "verify"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--month", help="Required for capture; omitted for a current-session probe.")
    args = parser.parse_args()
    if (args.action == "capture") != bool(args.month):
        parser.error("Specify --month only for capture")
    summary = verify(args.directory) if args.action == "verify" else capture(args.directory, args.month)
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
