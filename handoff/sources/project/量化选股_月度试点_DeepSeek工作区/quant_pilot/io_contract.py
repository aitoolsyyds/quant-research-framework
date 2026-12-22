"""CSV and snapshot validation at the local pipeline boundary."""

import csv
import hashlib
import json
import math
import re
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo


NY = ZoneInfo("America/New_York")
SCHEMA = "quant-monthly-pilot-input-v1"
FILES = {
    "calendar.csv": ("session", "open_at", "close_at"),
    "universe.csv": ("as_of", "security_id", "listed_from", "eligible", "available_at"),
    "market.csv": (
        "security_id", "session", "available_at", "status", "split_close",
        "split_high", "split_low", "return_index", "dollar_volume",
    ),
    "fundamentals.csv": (
        "security_id", "dimension", "period_end", "fiscal_year", "fiscal_quarter",
        "available_at", "status", "assets", "gross_profit", "revenue", "cost", "ocf",
    ),
    "outcomes.csv": (
        "as_of", "security_id", "entry_session", "exit_session", "known_at", "status",
        "method", "forward_total_return",
    ),
}
STATUS = {"VALID", "KNOWN_NULL", "UNKNOWN"}
STOCK_ID = re.compile(r"[A-Za-z0-9_.:-]{1,80}")
SHA = re.compile(r"[0-9a-f]{64}")


def sha_file(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def ids_sha(ids):
    return hashlib.sha256(("\n".join(sorted(ids)) + "\n").encode()).hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def day(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("expected YYYY-MM-DD")
    return parsed


def clock(value):
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("missing UTC offset")
    return parsed


def number(value):
    if value == "":
        return None
    v = float(value)
    if not math.isfinite(v):
        raise ValueError("non-finite input")
    return v


def sid(value):
    if not STOCK_ID.fullmatch(value):
        raise ValueError("invalid security ID")
    return value


def status(value):
    if value not in STATUS:
        raise ValueError("invalid quality state")
    return value


def validate_bundle(root, *, outcomes=False):
    root = Path(root).resolve(strict=True)
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink():
        raise ValueError("manifest must be in the bundle")
    manifest = read_json(manifest_path)
    if not isinstance(manifest, dict):
        raise ValueError("manifest must be a JSON object")
    if manifest.get("schema") != SCHEMA or manifest.get("market") != "NASDAQ_COMMON_USD":
        raise ValueError("incorrect dataset schema or market")
    for key in ("snapshot_id", "source", "usage_evidence", "eligibility_evidence", "calendar_evidence"):
        value = manifest.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"missing manifest field {key}")
    if manifest.get("calendar_complete") is not True:
        raise ValueError("complete trading calendar must be attested by the data owner")
    if manifest.get("market_return_index") != "SPLIT_AND_CASH_DISTRIBUTION_ADJUSTED_PRICE_INDEX":
        raise ValueError("incorrect market return index basis")
    if manifest.get("fundamentals_basis") != "ARY_ANNUAL_ARQ_DISCRETE_SAME_CURRENCY_AS_FILED":
        raise ValueError("incorrect fiscal basis")
    periods = manifest.get("eligible_universe")
    if not isinstance(periods, dict) or not periods:
        raise ValueError("missing dated universe census")
    for period, scope in periods.items():
        day(period)
        if not isinstance(scope, dict) or type(scope.get("rows")) is not int or scope["rows"] < 1:
            raise ValueError(f"invalid census count for {period}")
        if not isinstance(scope.get("ids_sha256"), str) or not SHA.fullmatch(scope["ids_sha256"]):
            raise ValueError(f"invalid census ID digest for {period}")
        if scope.get("complete") is not True:
            raise ValueError(f"census declared incomplete for {period}")
    if not isinstance(manifest.get("files"), dict):
        raise ValueError("missing file digests")
    names = list(FILES) if outcomes else list(FILES)[:-1]
    for name in names:
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"missing canonical local input {name}")
        recorded = manifest.get("files", {}).get(name)
        if not isinstance(recorded, str) or not SHA.fullmatch(recorded):
            raise ValueError(f"missing SHA-256 for {name}")
        if sha_file(path) != recorded:
            raise ValueError(f"SHA-256 mismatch for {name}")
        with path.open(newline="", encoding="utf-8-sig") as stream:
            if tuple(next(csv.reader(stream), ())) != FILES[name]:
                raise ValueError(f"unexpected field list for {name}")
    return manifest


def records(root, name):
    with (root / name).open(newline="", encoding="utf-8-sig") as stream:
        rows = csv.DictReader(stream)
        if tuple(rows.fieldnames or ()) != FILES[name]:
            raise ValueError(f"unexpected field list for {name}")
        for line, row in enumerate(rows, 2):
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"{name}:{line}: wrong column count")
            yield row


def insert(table, key, value, name):
    if key in table:
        raise ValueError(f"{name}: duplicate {key}")
    table[key] = value


def read_calendar(root):
    calendar = {}
    for row in records(root, "calendar.csv"):
        d = day(row["session"])
        opened, closed = clock(row["open_at"]), clock(row["close_at"])
        if opened >= closed or (calendar and d <= next(reversed(calendar))):
            raise ValueError(f"invalid session or order on {d}")
        if opened.astimezone(NY).date() != d or closed.astimezone(NY).date() != d:
            raise ValueError(f"session timestamps do not match New York trading date {d}")
        calendar[d] = (opened, closed)
    if not calendar:
        raise ValueError("empty calendar")
    return calendar


def read_inputs(root, manifest):
    calendar = read_calendar(root)
    universe, market, financial = {}, {}, {}
    for row in records(root, "universe.csv"):
        d, security = day(row["as_of"]), sid(row["security_id"])
        listed = day(row["listed_from"])
        if d not in calendar or row["eligible"] not in ("0", "1"):
            raise ValueError("invalid membership date or eligible flag")
        eligible = row["eligible"] == "1"
        if eligible and listed > d:
            raise ValueError("future listing marked eligible")
        entry = (eligible, listed, clock(row["available_at"]))
        insert(universe.setdefault(d, {}), security, entry, "universe")
    if set(universe) != {day(d) for d in manifest["eligible_universe"]}:
        raise ValueError("universe date coverage differs from census")
    for d, members in universe.items():
        census = manifest["eligible_universe"][d.isoformat()]
        if len(members) != census["rows"] or ids_sha(members) != census["ids_sha256"]:
            raise ValueError(f"universe ID/count mismatch on {d}")
    for row in records(root, "market.csv"):
        d, security = day(row["session"]), sid(row["security_id"])
        if d not in calendar:
            raise ValueError(f"market row outside trading calendar {d}")
        entry = {k: number(row[k]) for k in FILES["market.csv"][4:]}
        entry.update(available_at=clock(row["available_at"]), status=status(row["status"]))
        if entry["available_at"] < calendar[d][1]:
            raise ValueError(f"day bar timestamp precedes session close {security} {d}")
        H, L, C = entry["split_high"], entry["split_low"], entry["split_close"]
        if all(v is not None for v in (H, L, C)) and not (L <= C <= H):
            raise ValueError(f"inconsistent split price range {security} {d}")
        if entry["status"] == "KNOWN_NULL" and any(entry[k] is not None for k in FILES["market.csv"][4:]):
            raise ValueError("known-null market row contains a value")
        insert(market.setdefault(security, {}), d, entry, "market")
    for row in records(root, "fundamentals.csv"):
        security = sid(row["security_id"])
        end, at = day(row["period_end"]), clock(row["available_at"])
        year, quarter, dim = int(row["fiscal_year"]), int(row["fiscal_quarter"]), row["dimension"]
        if dim not in ("ARY", "ARQ") or not 1900 <= year <= 2200 or quarter not in (range(1, 5) if dim == "ARQ" else (0,)):
            raise ValueError("invalid annual or discrete quarter fiscal key")
        if at.astimezone(NY).date() < end:
            raise ValueError("statement availability precedes fiscal period end")
        entry = {k: number(row[k]) for k in FILES["fundamentals.csv"][7:]}
        entry.update(dimension=dim, period_end=end, fiscal_year=year, fiscal_quarter=quarter,
                     available_at=at, status=status(row["status"]))
        if entry["status"] == "KNOWN_NULL" and any(entry[k] is not None for k in FILES["fundamentals.csv"][7:]):
            raise ValueError("known-null fiscal row contains a value")
        financial.setdefault(security, []).append(entry)
    if not market or not financial:
        raise ValueError("market and fiscal inputs must contain observations")
    return calendar, universe, market, financial
