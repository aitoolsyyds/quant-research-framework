"""Capture one already licensed two-symbol end-of-day observation after the Dec 8 close."""
import argparse
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from http.client import HTTPSConnection, HTTPException
from io import StringIO
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches as close05
from domains.historical_performance import managed_close

HOST = "api.sharadar.com"
ENDPOINT = "/v1.0/data/stocks"
SESSION = "2026-12-08"
SYMBOLS = ("MSFT", "WMT")
AUDIT_REFERENCE = HERE.parent / "moderator_live_source_20261208/RECEIPT.json"
CAPTURE_LIMIT = 16384


def utc():
    return datetime.now(timezone.utc)


def reference(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha256(path.read_bytes()).hexdigest()}


def write(path, content):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def document(path, data):
    write(path, (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode())


def validated_authority():
    prior = json.loads(AUDIT_REFERENCE.read_bytes())
    registry = close05.authority()
    close05.require(prior["endpoint_without_parameters"] == f"https://{HOST}{ENDPOINT}"
                    and prior["entitlement_reference"] == str(close05.LICENSE)
                    and prior["parameters_without_credential"]["ticker"] == ",".join(SYMBOLS)
                    and set(SYMBOLS) == set(registry["allowed_instruments"]), "ORIGINAL_CAPTURE_SCOPE_REQUIRED")
    close05.checked_bytes(close05.LICENSE, close05.LICENSE_SHA, "CLOSE_BATCH_LICENSE_SHA_MISMATCH")
    versions = registry["calendar_versions"]
    version = next((name for name in versions if name != close05.calendar_release.BASE_VERSION), None)
    close05.require(version is not None, "ACTIVE_CROSS_YEAR_CALENDAR_REQUIRED")
    close_at = close05.instant(managed_close.verified_calendar(versions[version], include_previous=True)[SESSION])
    return version, close_at


def checked_rows(body, received, session=SESSION):
    reader = csv.DictReader(StringIO(body.decode("utf-8"), newline=""))
    close05.require(reader.fieldnames == close05.FIELDS, "CLOSE_BATCH_RESPONSE_FIELDS_MISMATCH")
    rows = list(reader)
    expected = {(symbol, session) for symbol in SYMBOLS}
    seen, updates = set(), set()
    for row in rows:
        close05.require(None not in row and all(v is not None for v in row.values()), "CLOSE_BATCH_RESPONSE_ROW_INVALID")
        key = row["ticker"], row["date"]
        close05.require(key in expected and key not in seen, "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH")
        seen.add(key)
        updated = date.fromisoformat(row["lastupdated"])
        close05.require(date.fromisoformat(session) <= updated <= received.date(), "CLOSE_BATCH_VENDOR_REVISION_DATE_INVALID")
        updates.add(updated.isoformat())
        try:
            adjusted, raw, volume = (Decimal(row[name]) for name in ("close", "closeunadj", "volume"))
        except InvalidOperation:
            raise ValueError("CLOSE_BATCH_PRICE_INVALID") from None
        close05.require(adjusted.is_finite() and raw.is_finite() and volume.is_finite()
                        and adjusted > 0 and raw > 0 and volume >= 0, "CLOSE_BATCH_PRICE_INVALID")
    return seen, expected - seen, sorted(updates)


def capture(out, version, close_at):
    started = utc()
    close05.require(started >= close_at, "WAIT_OFFICIAL_MARKET_CLOSE")
    secret = Path.home() / ".config/quant-research/sharadar.key"
    fd = os.open(secret, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "r") as keyfile:
        info = os.fstat(keyfile.fileno())
        close05.require(info.st_uid == os.getuid() and info.st_mode & 0o077 == 0, "LICENSED_KEY_PERMISSIONS")
        credential = keyfile.read(4096).strip()
    close05.require(bool(credential), "MISSING_LICENSED_KEY")
    params = {"ticker": ",".join(SYMBOLS), "from": SESSION, "to": SESSION, "fields": ",".join(close05.FIELDS),
              "limit": "2", "format": "csv", "sort": "date.asc"}
    connection = HTTPSConnection(HOST, timeout=25)
    try:
        connection.request("GET", ENDPOINT + "?" + urlencode(params | {"api_key": credential}),
                           headers={"Accept": "text/csv"})
        response = connection.getresponse()
        http_code = response.status
        body = response.read(CAPTURE_LIMIT + 1)
        header_date = response.getheader("Date")
        content_type = response.getheader("Content-Type")
    finally:
        connection.close()
    received = utc()
    receipt = {
        "request_started_at": started.isoformat(), "response_received_at": received.isoformat(),
        "provider": "Sharadar", "entitlement_reference": str(close05.LICENSE),
        "endpoint_without_parameters": f"https://{HOST}{ENDPOINT}", "parameters_without_credential": params,
        "mode": "already_licensed_read_only_receipt_probe", "http_status": http_code, "http_requests": 1,
        "server_date": header_date, "content_type": content_type, "expected_rows": 2,
        "provider_first_published_at": None, "close_observation_basis": "provider_daily_EOD_stock_SPLIT_adjusted_close",
        "authorized_current_portfolio_run_registered": False, "operational_close_report_registered": False,
    }
    close05.require(http_code == 200 and len(body) <= CAPTURE_LIMIT, "PROVIDER_HTTP_OR_PAYLOAD_LIMIT")
    present, missing, updated = checked_rows(body, received)
    payload = out / "licensed_prices_private.csv"
    write(payload, body)
    receipt.update(status="RECEIVED_FULL_PROBE" if not missing else "RECEIVED_PARTIAL_PROBE",
                   rows_received=len(present), present_instruments_with_dates=sorted(present),
                   missing_instruments_with_dates=sorted(missing), last_updated_values=updated,
                   response_sha256=sha256(body).hexdigest(), response_byte_count=len(body))
    receipt_path = out / "RECEIPT.json"
    document(receipt_path, receipt)
    if not missing:
        time_id = received.strftime("%Y%m%d-%H%M%S")
        batch = f"sharadar-{time_id}-dec08-observation"
        document(out / "PROPOSED_GRANT.json", {"batches": {batch: {
            "scope": close05.ACTUAL, "receipt": reference(receipt_path), "payload": reference(payload),
            "dates": [SESSION], "tickers": list(SYMBOLS), "corrections": {}, "calendar_version": version,
        }}})
        return 0
    return 75


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("status", "watch"))
    cli.add_argument("--output", type=Path)
    args = cli.parse_args()
    version, close_at = validated_authority()
    not_before = close_at + timedelta(minutes=30)
    deadline = close_at + timedelta(hours=2)
    status = {"session": SESSION, "official_close_at": close_at.isoformat(), "not_before": not_before.isoformat(),
              "deadline": deadline.isoformat(), "calendar_version": version, "next_http_requests_max": 1}
    print(json.dumps(status | {"status": "WAIT_CAPTURE_TIME" if utc() < not_before else "CAPTURE_TIME_REACHED"}),
          flush=True)
    if args.mode == "status":
        return 0
    target = args.output
    close05.require(target is not None and target.resolve() == target and target.parent == HERE
                    and target.name.startswith("attempt-"), "SINGLE_EXCLUSIVE_CAPTURE_OUTPUT_REQUIRED")
    target.mkdir(mode=0o700)
    document(target / "START.json", status | {"pid": os.getpid(), "observed_at": utc().isoformat(),
                                               "license": reference(close05.LICENSE), "http_requests_started": 0})
    while utc() < not_before:
        time.sleep(min(30, max(0.1, (not_before - utc()).total_seconds())))
    try:
        close05.require(utc() < deadline, "CAPTURE_WINDOW_EXPIRED")
        version_again, close_again = validated_authority()
        close05.require((version_again, close_again) == (version, close_at), "CAPTURE_CALENDAR_CHANGED")
        return capture(target, version, close_at)
    except (HTTPException, UnicodeError, OSError, ValueError) as exc:
        # Exception prose from HTTP or local credential access may contain request details.
        safe = str(exc) if isinstance(exc, ValueError) and str(exc).isupper() else type(exc).__name__
        document(target / "FAILURE.json", {"status": "CAPTURE_FAILED", "reason": safe, "observed_at": utc().isoformat()})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
