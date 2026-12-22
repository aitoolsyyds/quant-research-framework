"""Bounded public GETs; no credentials, installation, or automatic retries.

Each label is attempted once. Failures remain in the request ledger. Redirect
signatures are not persisted. This module does not certify upstream data rights.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent


def fetch(label, url, cap=2_000_000, byte_range=None):
    ledger = ROOT / "request_manifest.json"
    rows = json.loads(ledger.read_text()) if ledger.exists() else []
    previous = next((x for x in rows if x["label"] == label), None)
    if previous:
        return previous
    record = dict(label=label, url=url, attempted_at_utc=datetime.now(timezone.utc).isoformat(),
                  cap_bytes=cap, byte_range=byte_range)
    headers = {"User-Agent": "QuantResearch public-data-audit/0.3"}
    if byte_range:
        headers["Range"] = "bytes=" + byte_range
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=35) as response:
            body = response.read(cap + 1)
            record.update(http_status=response.status, content_range=response.headers.get("Content-Range"),
                          content_type=response.headers.get("Content-Type"),
                          final_url=response.url.split("?", 1)[0])
        if len(body) > cap:
            raise ValueError("response exceeds bounded cap; body not accepted")
        if byte_range and record["http_status"] != 206:
            raise ValueError("server did not honor byte range")
        path = ROOT / "evidence" / label
        path.write_bytes(body)
        record.update(status="fetched", path=str(path), bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    except Exception as error:
        record.update(status="failed", error_type=type(error).__name__, error=str(error))
        if isinstance(error, urllib.error.HTTPError):
            body = error.read(4096)
            path = ROOT / "evidence" / (label + ".error")
            path.write_bytes(body)
            record.update(http_status=error.code, error_path=str(path), error_sha256=hashlib.sha256(body).hexdigest())
    rows.append(record)
    ledger.write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n")
    return record


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("label")
    p.add_argument("url")
    p.add_argument("--cap", type=int, default=2_000_000)
    p.add_argument("--byte-range")
    a = p.parse_args()
    result = fetch(a.label, a.url, a.cap, a.byte_range)
    print(json.dumps({k: v for k, v in result.items() if k not in {"url", "final_url"}}, ensure_ascii=False))
