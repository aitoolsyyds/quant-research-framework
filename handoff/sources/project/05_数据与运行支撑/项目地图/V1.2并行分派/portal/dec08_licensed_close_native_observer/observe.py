"""Read the single already-started licensed close, follower and preview."""

from csv import DictReader
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
CAPTURE = PORTAL / "dec08_licensed_close_capture"
ATTEMPT = CAPTURE / "attempt-001"
FOLLOW = CAPTURE / "prepare-001"
PREVIEW = PORTAL / "close_catalog_immutable_release_candidate/controller-preview-only-9hlfx_j3"
DAY = "2026-12-08"
IDS = {"MSFT": "SHARADAR:198508", "WMT": "SHARADAR:199233"}


def utc(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def pin(path):
    body = path.read_bytes()
    return {"path": str(path), "sha256": sha256(body).hexdigest(), "bytes": len(body)}


def read(path):
    if path.is_file() and path.stat().st_size:
        return json.loads(path.read_bytes())
    return None


def verify():
    start_path, follow_path, preview_path = ATTEMPT / "START.json", FOLLOW / "RESULT.json", PREVIEW / "stdout.json"
    start, follow, preview = (read(path) for path in (start_path, follow_path, preview_path))
    failure, receipt = (read(ATTEMPT / name) for name in ("FAILURE.json", "RECEIPT.json"))
    processes = subprocess.run(["ps", "-ww", "-p", "364,28202,29543", "-o", "pid=,lstart=,args="],
                               text=True, capture_output=True, check=False).stdout.splitlines()
    observed = datetime.now(timezone.utc)
    assert start["pid"] == 364 and read(PREVIEW / "START.json")["actual_pid"] == 29543
    assert read(FOLLOW / "START.json")["capture_start"] == pin(start_path)
    result = {"observed_at_utc": observed.isoformat(), "original_handles_present": processes,
              "original_start": pin(start_path), "follower_start": pin(FOLLOW / "START.json"),
              "preview_start": pin(PREVIEW / "START.json"), "receipt_present": bool(receipt),
              "actual_capture_failure": failure, "actual_follow": follow, "actual_preview": preview}
    if observed < utc(start["not_before"]):
        return result | {"status": "WAITING_BEFORE_AUTHORIZED_CAPTURE"}
    if failure:
        return result | {"status": "ORIGINAL_CAPTURE_FAILED", "failure": pin(ATTEMPT / "FAILURE.json")}
    if not receipt:
        return result | {"status": "WAITING_FOR_ORIGINAL_CAPTURE_SEAL"}
    received = utc(receipt["response_received_at"])
    sent = utc(receipt["request_started_at"])
    assert utc(start["official_close_at"]) < utc(start["not_before"]) <= sent <= received <= observed
    assert sent < utc(start["deadline"])
    query = receipt["parameters_without_credential"]
    assert receipt["endpoint_without_parameters"] == "https://api.sharadar.com/v1.0/data/stocks"
    assert (query["from"], query["to"], query["ticker"], str(query["limit"])) == (DAY, DAY, "MSFT,WMT", "2")
    assert receipt["provider"] == "Sharadar" and receipt["http_status"] == 200 and receipt["http_requests"] == 1
    assert receipt["expected_rows"] == 2
    assert receipt["provider_first_published_at"] is None
    license_ref = pin(Path(receipt["entitlement_reference"]))
    assert license_ref == start["license"]
    raw = ATTEMPT / "licensed_prices_private.csv"
    raw_ref, receipt_ref = pin(raw), pin(ATTEMPT / "RECEIPT.json")
    assert (raw_ref["sha256"], raw_ref["bytes"]) == (receipt["response_sha256"], receipt["response_byte_count"])
    reader = DictReader(StringIO(raw.read_text(), newline=""))
    rows = list(reader)
    expected = {(symbol, DAY) for symbol in IDS}
    present = {(row["ticker"], row["date"]) for row in rows}
    assert reader.fieldnames == query["fields"].split(",") and len(rows) == receipt["rows_received"] == len(present)
    assert present <= expected and present == set(map(tuple, receipt["present_instruments_with_dates"]))
    missing = expected - present
    assert missing == set(map(tuple, receipt["missing_instruments_with_dates"]))
    assert all(Decimal(row["close"]).is_finite() and Decimal(row["close"]) > 0 for row in rows)
    grant_path = ATTEMPT / "PROPOSED_GRANT.json"
    result.update({"session": DAY, "source_receipt": receipt_ref, "raw_csv": raw_ref, "license": license_ref,
                   "raw_scope": sorted(present), "missing_scope": sorted(missing), "request_utc": sent.isoformat(),
                   "received_utc": received.isoformat(), "provider_first_published_at": None})
    if missing:
        assert receipt["status"] == "RECEIVED_PARTIAL_PROBE" and not grant_path.exists()
        if follow:
            assert follow["status"] == "CAPTURE_RECORDED_INCOMPLETE_COVERAGE" and follow["source"] == receipt_ref
        result.update({"actual_capture_receipt": receipt, "proposal_grant_exists": False, "preview_stdout": pin(preview_path),
                       "preview_stderr": pin(PREVIEW / "stderr")})
        if follow:
            result["follower_result"] = pin(follow_path)
        return result | {"status": "ORIGINAL_CAPTURE_INCOMPLETE_COVERAGE_AND_DIGEST_VERIFIED"}
    assert receipt["status"] == "RECEIVED_FULL_PROBE"
    if not grant_path.is_file():
        return result | {"status": "WAITING_FOR_ORIGINAL_CAPTURE_SEAL"}
    (batch, grant), = read(grant_path)["batches"].items()
    assert grant == {"scope": "licensed_provider_observation", "receipt": receipt_ref, "payload": raw_ref,
                     "dates": [DAY], "tickers": list(IDS), "corrections": {}, "calendar_version": start["calendar_version"]}
    result.update({"grant": pin(grant_path), "batch_id": batch})
    if not follow or not preview:
        return result | {"status": "CAPTURE_VERIFIED_WAITING_FOR_COMPLETE_PREVIEW"}
    assert follow["status"] == "ACTUAL_LICENSED_CAPTURE_AND_ORIGINAL_05_PROPOSAL_VERIFIED"
    assert got_proposal(result, follow, preview, batch, receipt_ref, raw_ref, received)
    return result | {"status": "ORIGINAL_PREVIEW_AND_TWO_REAL_LICENSED_ROWS_VERIFIED",
                     "follower_result": pin(follow_path), "actual_preview_file": pin(preview_path)}


def got_proposal(result, follow, preview, batch, receipt, raw, received):
    proposal = follow["original_proposal_result"]
    path = Path(proposal["path"])
    assert pin(path) == proposal and follow["batch_id"] == batch and follow["registered"] is False
    prepared = read(path)
    proof = prepared["proposed_proof"]
    assert not prepared["publication"] and not prepared["formal_database_write"]
    assert utc(proof["source_received_at"]) == received and len(proof["rows"]) == 2
    assert {(row["symbol"], row["security_id"], row["session_date"]) for row in proof["rows"]} == {
        (symbol, permanent_id, DAY) for symbol, permanent_id in IDS.items()}
    assert preview["status"] == "PREVIEW_READY_CONTROLLER_CONFIRMATION_REQUIRED"
    assert preview["publish_bindings"]["batch_id"] == batch
    assert preview["publish_bindings"]["actual_capture_receipt_sha256"] == receipt["sha256"]
    assert preview["publish_bindings"]["actual_capture_payload_sha256"] == raw["sha256"]
    assert preview["publish_bindings"]["original_proposal_result_sha256"] == proposal["sha256"]
    result["native_proposal"] = proposal
    return True


if __name__ == "__main__":
    info = verify()
    text = json.dumps(info, ensure_ascii=False, indent=2)
    if len(sys.argv) > 1:
        name = sys.argv[1]
        assert Path(name).name == name and name.endswith(".json")
        with (HERE / name).open("x") as output:
            output.write(text + "\n")
    print(text)
