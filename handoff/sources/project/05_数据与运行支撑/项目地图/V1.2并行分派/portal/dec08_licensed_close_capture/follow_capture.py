"""Inspect an actual, complete licensed capture through the unchanged 05 proposal workflow."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys
import time

from capture import HERE, PROJECT, SESSION, SYMBOLS, checked_rows, close05, document, reference, utc

CAPTURE = HERE / "attempt-001"
PREPARE = HERE.parent / "close_authority_release_candidate/prepare_release.py"


def read(path):
    return json.loads(path.read_bytes())


def identity(pid):
    result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "lstart=", "-o", "stat=", "-o", "command="],
                            capture_output=True, text=True, timeout=5, check=False)
    fields = result.stdout.strip().split(maxsplit=6)
    if result.returncode or len(fields) != 7 or fields[5].startswith("Z"):
        return None
    return " ".join(fields[:5]) if str(HERE / "capture.py") in fields[6] and str(CAPTURE) in fields[6] else None


def complete(receipt_path, payload_path, grant_path, start):
    receipt = read(receipt_path)
    payload = payload_path.read_bytes()
    status = receipt["status"]
    close05.require(status == "RECEIVED_FULL_PROBE" and receipt["http_status"] == 200
                    and receipt["http_requests"] == 1 and receipt["rows_received"] == receipt["expected_rows"] == 2
                    and receipt["entitlement_reference"] == str(close05.LICENSE), "ACTUAL_LICENSED_TWO_ROW_CAPTURE_REQUIRED")
    sent, received = (close05.instant(receipt[k]) for k in ("request_started_at", "response_received_at"))
    close05.require(close05.instant(start["official_close_at"]) <= sent <= received <= utc()
                    and sent >= close05.instant(start["not_before"]) and sent < close05.instant(start["deadline"]),
                    "ACTUAL_CAPTURE_CLOCK_OUTSIDE_SCHEDULED_WINDOW")
    present, missing, updates = checked_rows(payload, received)
    close05.require(not missing and set(map(tuple, receipt["present_instruments_with_dates"])) == present
                    and updates == receipt["last_updated_values"]
                    and (receipt["response_sha256"], receipt["response_byte_count"])
                    == (reference(payload_path)["sha256"], len(payload)), "ACTUAL_CAPTURE_BYTES_OR_IDENTITIES_DRIFT")
    (batch, grant), = read(grant_path)["batches"].items()
    close05.require(grant == {"scope": close05.ACTUAL, "receipt": reference(receipt_path),
                              "payload": reference(payload_path), "dates": [SESSION], "tickers": list(SYMBOLS),
                              "corrections": {}, "calendar_version": start["calendar_version"]},
                    "ACTUAL_CAPTURE_GRANT_DOES_NOT_MATCH_EXACT_SOURCE")
    return batch


def inspect(out, receipt, payload, grant, start):
    batch = complete(receipt, payload, grant, start)
    completed = subprocess.run([sys.executable, "-B", str(PREPARE), "--grant", str(grant), "--batch-id", batch],
                               capture_output=True, text=True, cwd=PROJECT, timeout=80, check=False)
    document(out / "ORIGINAL_PREPARE_WAIT.json", {"exit": completed.returncode, "stdout": completed.stdout,
                                                  "stderr": completed.stderr, "at_utc": utc().isoformat()})
    close05.require(completed.returncode == 0, "ORIGINAL_PREPARE_REJECTED_CAPTURE")
    result_ref = json.loads(completed.stdout)
    path = Path(result_ref["path"])
    close05.require(path.is_relative_to(PREPARE.parent) and reference(path) == result_ref, "ORIGINAL_RECEIPT_READBACK_DRIFT")
    candidate = read(path)
    close05.require(candidate["batch_id"] == batch and not candidate["publication"] and not candidate["formal_database_write"]
                    and {(row["symbol"], row["session_date"]) for row in candidate["proposed_proof"]["rows"]}
                    == {(symbol, SESSION) for symbol in SYMBOLS}, "ORIGINAL_PROOF_EXACT_SCOPE_REQUIRED")
    document(out / "RESULT.json", {"status": "ACTUAL_LICENSED_CAPTURE_AND_ORIGINAL_05_PROPOSAL_VERIFIED",
                                   "at_utc": utc().isoformat(), "batch_id": batch,
                                   "original_proposal_result": result_ref, "registered": False})
    return 0


def wait(out):
    started = CAPTURE / "START.json"
    start = read(started)
    pid = start["pid"]
    running = identity(pid)
    receipt, payload, grant = (CAPTURE / name for name in ("RECEIPT.json", "licensed_prices_private.csv",
                                                         "PROPOSED_GRANT.json"))
    close05.require(running is not None or any(p.is_file() for p in (receipt, grant, CAPTURE / "FAILURE.json")),
                    "OBSERVED_CAPTURE_HANDLE_MISSING")
    document(out / "START.json", {"at_utc": utc().isoformat(), "pid_observed": pid,
                                  "identity": running, "capture_start": reference(started)})
    deadline = close05.instant(start["deadline"]) + timedelta(seconds=40)
    while utc() <= deadline:
        alive = running is not None and identity(pid) == running
        try:
            if (CAPTURE / "FAILURE.json").is_file():
                failure = CAPTURE / "FAILURE.json"
                read(failure)
                document(out / "RESULT.json", {"status": "CAPTURE_REPORTED_FAILURE", "source": reference(failure)})
                return 2
            if receipt.is_file() and read(receipt)["status"] == "RECEIVED_PARTIAL_PROBE":
                document(out / "RESULT.json", {"status": "CAPTURE_RECORDED_INCOMPLETE_COVERAGE", "source": reference(receipt)})
                return 75
            if all(p.is_file() for p in (receipt, payload, grant)):
                read(grant)
                return inspect(out, receipt, payload, grant, start)
        except json.JSONDecodeError:
            if not alive:
                raise
        if not alive:
            document(out / "RESULT.json", {"status": "CAPTURE_HANDLE_EXITED_WITHOUT_SEALED_RESULT", "capture_pid": pid})
            return 2
        time.sleep(15)
    document(out / "RESULT.json", {"status": "OBSERVATION_WINDOW_ENDED", "capture_pid": pid,
                                   "capture_observed_alive": identity(pid) == running})
    return 75


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    out = cli.parse_args().output
    close05.require(out.resolve() == out and out.parent == HERE and out.name.startswith("prepare-"),
                    "EXACT_ISOLATED_FOLLOW_OUTPUT_REQUIRED")
    out.mkdir(mode=0o700)
    raise SystemExit(wait(out))
