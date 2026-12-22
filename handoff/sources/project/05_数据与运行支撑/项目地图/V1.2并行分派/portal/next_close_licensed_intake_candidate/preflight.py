"""Read the live close prerequisites and inspect a private append-only 05 source proposal."""
import argparse
import csv
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = OS / "local"
MODULE = OS / "domains/data_support/close_batches.py"
LEGACY = PORTAL / "close_authority_release_candidate/prepare_release.py"
CHECK = PORTAL / "current_close_next_live_preflight/check.py"
ACTIVE_WATCH_PID = 39485
SESSION = "2026-12-08"
SOURCE = "sharadar-20261208-052350-original"
SYMBOLS = ["MSFT", "WMT"]
IDS = ["SHARADAR:198508", "SHARADAR:199233"]
PIN = re.compile(r'^AUTHORITY_SHA = "[0-9a-f]{64}"$', re.MULTILINE)
PACKAGE_ENTRY = """
import importlib.util
from pathlib import Path
import sys
source = Path(sys.argv.pop(1))
loaded = importlib.util.spec_from_file_location("domains.data_support._close_only_candidate", source)
module = importlib.util.module_from_spec(loaded)
loaded.loader.exec_module(module)
module.main()
"""

sys.path.insert(0, str(OS))
from domains.data_support import close_batches as quotes
from domains.historical_performance import close_observation, managed_close as managed04
from domains.user_config import managed_close as managed03
from performance import document, instant, timestamp


def require(condition, message):
    if not condition:
        raise ValueError(message)


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha256(path.read_bytes()).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def cli(args, allowed):
    base = [sys.executable, "-B"]
    completed = subprocess.run([*base, *map(str, args)], capture_output=True, text=True, timeout=30, cwd=OS)
    require(completed.returncode in allowed, f"ORIGINAL_ENTRY_EXIT {completed.returncode}: {completed.stderr}")
    return {"exit": completed.returncode, "body": json.loads(completed.stdout)}


def inspect(source, cutoff, candidate=None):
    argv = ["inspect", "--batch-id", source, "--as-of", cutoff]
    mode = ["-m", "domains.data_support.close_batches"] if candidate is None else ["-c", PACKAGE_ENTRY, candidate]
    return cli([*mode, *argv], (0, 2))


def protected_files():
    return [quotes.AUTHORITY, MODULE, managed03.REGISTRY, managed04.CATALOG, LOCAL / "policies.sqlite3",
            LOCAL / "data_support/quote_batches.sqlite3"]


def private_module(output, catalog):
    output.mkdir(exist_ok=False)
    body = (json.dumps(catalog, ensure_ascii=False, indent=2) + "\n").encode()
    altered, count = PIN.subn(f'AUTHORITY_SHA = "{sha256(body).hexdigest()}"', MODULE.read_text())
    require(count == 1, "ORIGINAL_AUTHORITY_PIN_SHAPE_CHANGED")
    new = output / MODULE.name
    new.write_text(altered)
    (output / quotes.AUTHORITY.name).write_bytes(body)
    return new


def prior_receipt(cutoff):
    source = quotes.authority()["batches"][SOURCE]
    receipt = json.loads(quotes.checked_ref(source["receipt"], "PRIOR_ORIGINAL_RECEIPT_UNBOUND"))
    body = inspect(SOURCE, cutoff)
    require(body["exit"] == 0 and body["body"]["batch_id"] == SOURCE, "PRIOR_NATIVE_05_BATCH_NOT_READABLE")
    latest_close = max(instant(row["observed_at"]) for row in body["body"]["rows"])
    observed = instant(receipt["response_received_at"])
    return {
        "batch": SOURCE, "receipt": source["receipt"], "raw_payload": source["payload"],
        "canonical_license_reference": ref(quotes.LICENSE),
        "actual_original_receipt_at": receipt["response_received_at"],
        "provider_first_published_at": receipt["provider_first_published_at"],
        "elapsed_hours_from_last_close_to_observed_capture": str(observed - latest_close),
        "prior_observation_is_provider_publication_latency": False,
        "daily_valuation_basis": receipt["close_observation_basis"],
        "request_endpoint": receipt["endpoint_without_parameters"],
        "request_parameters_without_credentials": receipt["parameters_without_credential"],
        "source_proof_sha256": document(body["body"])[1],
    }, body


def plan(official, prior):
    request = {**prior["request_parameters_without_credentials"], "from": SESSION, "to": SESSION, "limit": "2"}
    return {
        "receipt_source": "same existing licensed provider and actual approved MSFT/WMT scope",
        "earliest_attempt_on_local_schedule": official["close_utc"],
        "capture_is_network_action": True, "this_preflight_captures_externally": False,
        "endpoint_without_credentials": prior["request_endpoint"], "query_without_credentials": request,
        "expected_session": SESSION, "exact_ticker_date_pairs": [[ticker, SESSION] for ticker in SYMBOLS],
        "expected_permanent_id_pairs": [[security, SESSION] for security in IDS],
        "fields": quotes.FIELDS, "rows_expected": 2, "provider_first_published_at_if_unproven": None,
        "necessary_after_actual_capture": [
            "Retain original response bytes and real request/response times in a new private artifact.",
            "Use this candidate's prepare on the new bytes, then inspect the resulting proof.",
            "An approved operator must add a unique batch entry to the actual 05 authority and keep the old scope and batches.",
            "Run native inspect then register and reopen the same session only after actual publication and receipt.",
            "Use original 04 run-due only with an actually approved current 03 run and previous receipt on the same ledger.",
        ],
        "watch_scope": "original watch polls read-only 05, does not fetch/register and stops at 05 readiness or original deadline",
    }


def preflight(out):
    before = [ref(path) for path in protected_files()]
    now = datetime.now(timezone.utc).isoformat()
    watcher = subprocess.run(["ps", "-p", str(ACTIVE_WATCH_PID), "-o", "pid=,ppid=,state=,lstart=,command="],
                             capture_output=True, text=True, timeout=8)
    require(watcher.returncode == 0 and "check.py watch --session 2026-12-08" in watcher.stdout,
            "ORIGINAL_WATCHER_NO_LONGER_ACTIVE_OR_CHANGED")
    status = cli(["-I", str(CHECK), "status", "--session", SESSION,
                  "--required-security-id", IDS[0], "--required-security-id", IDS[1]], (0, 75))
    prior, original = prior_receipt(now)
    draft_path = private_module(out / "package-aware_original_mirror", read(quotes.AUTHORITY))
    copied = inspect(SOURCE, now, draft_path)
    require(copied == original, "CURRENT_ORIGINAL_PROOF_DIFFERS_IN_PRESERVING_PACKAGE")
    actual_receive = timestamp(prior["actual_original_receipt_at"])
    before_receive = timestamp((instant(actual_receive) - timedelta(microseconds=1)).isoformat())
    private_early = inspect(SOURCE, before_receive, draft_path)
    private_at_receipt = inspect(SOURCE, actual_receive, draft_path)
    require(private_early["exit"] == 2 and private_early["body"]["reason"] == "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED"
            and private_at_receipt == original, "OLD_AUTHENTIC_SOURCE_CLOCK_BOUNDARY_CHANGED")
    existing_unwrapped = subprocess.run(
        [sys.executable, "-B", str(MODULE), "inspect", "--batch-id", SOURCE, "--as-of", now], cwd=OS,
        env={**os.environ, "PYTHONPATH": str(OS)}, text=True, capture_output=True, timeout=9)
    if existing_unwrapped.returncode == 0:
        require(json.loads(existing_unwrapped.stdout) == original["body"], "DIRECT_ENTRY_PROOF_CHANGED")
        script_status = {"exit": 0, "reason": None, "native_proof_equals_normal_entry": True}
    else:
        require(existing_unwrapped.returncode == 1
                and "attempted relative import with no known parent package" in existing_unwrapped.stderr,
                "OLD_PROPOSAL_HELPER_IMPORT_FAILURE_CHANGED")
        script_status = {"exit": existing_unwrapped.returncode, "reason": "NO_PARENT_PACKAGE_FOR_RELATIVE_IMPORT"}
    try:
        close_observation.view(SESSION, now)
    except close_observation.ObservationError as error:
        require(error.status == 404 and str(error) == "CURRENT_CLOSE_OBSERVATION_NOT_FOUND",
                "ORIGINAL_PORTAL_STATIC_ARCHIVE_SCOPE_CHANGED")
        archive_outcome = {"http": error.status, "reason": str(error)}
    else:
        raise ValueError("CURRENT_20261208_NOW_HAS_FIXED_ARCHIVED_VIEW")
    close = status["body"]["session"]
    qualified = status["body"]["05"]
    earlier_attempt_quote = prior["actual_original_receipt_at"]
    require(instant(earlier_attempt_quote) < instant(close["close_utc"]), "OLD_BATCH_APPEARS_TO_COVER_TODAY")
    result = {
        "observed_at_utc": now, "status": status["body"]["status"], "native_status_exit": status["exit"],
        "original_watcher": watcher.stdout.strip(), "session": close,
        "prior_original_licensed_receipt": prior,
        "today_native_05": {"registered": qualified["native_registered_session"]["status"],
                            "reason": qualified["native_registered_session"].get("reason"),
                            "authorized_batches_for_session": len(qualified["actual_candidate_batch_proofs"])},
        "native_03": status["body"]["03"]["status"],
        "native_04_publication_attempted": status["body"]["04"]["publication_attempted"],
        "original_portal": {"current_managed": close_observation.current(LOCAL),
                            "archived_single_session_query": archive_outcome},
        "direct_script_proposal": {**script_status, "entry": ref(LEGACY)},
        "original_05_proof_reopened_under_package_context": copied == original,
        "original_05_true_private_source_time_boundaries": {
            "before_actual_receipt_at": before_receive, "before_actual_receipt": private_early,
            "at_real_receipt": actual_receive, "exact_receipt_rebuild_succeeded": private_at_receipt == original,
        },
        "same_entitlement_new_capture_plan": plan(close, prior),
        "protected_originals": before,
        "network_calls": 0, "registrations": 0, "notification_attempts": 0,
    }
    require(before == [ref(path) for path in protected_files()], "CANONICAL_FILES_CHANGED_DURING_PREFLIGHT")
    write(out / "RESULT.json", result)
    return result


def prepare(out, day, capture_path, payload_path):
    now = datetime.now(timezone.utc).isoformat()
    official = managed03.sessions(managed03.registry()["calendar"])
    require(day in official, "REQUESTED_SESSION_OUTSIDE_ORIGINAL_CLOSE_CALENDAR")
    official_close = official[day]
    require(instant(now) >= instant(official_close), "OFFICIAL_SESSION_HAS_NOT_CLOSED")
    require(capture_path != payload_path and all(p.is_relative_to(PROJECT) and p.is_file()
              for p in (capture_path, payload_path)), "NEW_ORIGINAL_RECEIPT_AND_RESPONSE_REQUIRED")
    receipt = read(capture_path)
    payload = payload_path.read_bytes()
    received = receipt["response_received_at"]
    require(instant(official_close) <= instant(received) <= instant(now), "NEW_CAPTURE_NOT_POST_CLOSE_OR_NOT_VISIBLE")
    expected = {(ticker, day) for ticker in SYMBOLS}
    require(set(map(tuple, receipt["present_instruments_with_dates"])) == expected
            and receipt["expected_rows"] == receipt["rows_received"] == 2
            and receipt["response_byte_count"] == len(payload) and receipt["response_sha256"] == sha256(payload).hexdigest(),
            "CAPTURE_BYTES_OR_REQUESTED_SESSION_INSTRUMENT_COVERAGE_DIFFERS")
    rows = csv.DictReader(StringIO(payload.decode(), newline=""))
    require(rows.fieldnames == quotes.FIELDS and {(r["ticker"], r["date"]) for r in rows} == expected,
            "NEW_CAPTURE_WRONG_RAW_FIELDS_OR_KEYS")

    base = read(quotes.AUTHORITY)
    active = quotes.authority()
    version = next((key for key, origin in active["calendar_versions"].items()
                    if managed04.verified_calendar(origin, include_previous=True).get(day) == official_close), None)
    require(version is not None, "CURRENT_05_AUTHORITY_CALENDAR_UNBOUND")
    batch = f"sharadar-{day}-{sha256(payload).hexdigest()[:12]}"
    require(batch not in base["batches"], "BATCH_ID_REPLAY_EXISTING_AUTHORITY")
    entry = {
        "scope": quotes.ACTUAL, "payload": {"path": str(payload_path.relative_to(PROJECT)), "sha256": sha256(payload).hexdigest()},
        "receipt": {"path": str(capture_path.relative_to(PROJECT)), "sha256": ref(capture_path)["sha256"]},
        "dates": [day], "tickers": SYMBOLS, "corrections": {}, "calendar_version": version,
    }
    proposal = {**base, "batches": {**base["batches"], batch: entry}}
    module = private_module(out / "proposal", proposal)
    for previous in base["batches"]:
        before = inspect(previous, now)
        require(before["exit"] == 0 and before == inspect(previous, now, module),
                "PRIOR_ORIGINAL_05_BATCH_WOULD_DRIFT")
    candidate = inspect(batch, now, module)
    require(candidate["exit"] == 0, f"ORIGINAL_05_PROPOSED_SOURCE_REFUSED {candidate['body']}")
    result = {"status": "PRIVATE_NATIVE_05_INSPECT_PASSED", "session": day, "batch_id": batch,
              "registered": False, "authority_published": False, "capture": ref(capture_path), "payload": ref(payload_path),
              "actual_receipt_at": received, "authority_proposal": ref(module.parent / quotes.AUTHORITY.name),
              "module_proposal": ref(module), "native_original_proof": candidate["body"]}
    write(out / "RESULT.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("audit", "prepare"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--session", type=lambda raw: date.fromisoformat(raw).isoformat(), default=SESSION)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--payload", type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    require(output.is_relative_to(HERE) and output != HERE, "ISOLATED_OUTPUT_REQUIRED")
    output.mkdir(exist_ok=False)
    try:
        if args.action == "audit":
            preflight(output)
        else:
            require(args.receipt is not None and args.payload is not None, "EXACT_RAW_RESPONSE_AND_RECEIPT_REQUIRED")
            prepare(output, args.session, args.receipt.resolve(), args.payload.resolve())
    except (ValueError, TypeError, OSError, KeyError) as error:
        write(output / "REJECTED.json", {"status": "REJECTED", "reason": str(error)})
        print(json.dumps(read(output / "REJECTED.json"), ensure_ascii=False))
        raise SystemExit(2) from error
    print(json.dumps(ref(output / "RESULT.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()
