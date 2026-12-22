"""Exercise unchanged canonical 05 and Portal with a new private SQLite store."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import selectors
import sqlite3
import subprocess
import sys
from threading import Barrier, Event, Lock
from time import sleep
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SOURCE = "sharadar-20261208-052350-original"
DAY = "2026-12-04"
API = "/api/research-close-observation"
START = """
import json
import os
import runpy
import sys
from datetime import datetime, timezone
def audit(event, args):
    if event == "sqlite3.connect":
        line = "SQLITE_CONNECT " + json.dumps({"at":datetime.now(timezone.utc).isoformat(),"target":str(args[0])})
        os.write(2, (line + "\\n").encode())
sys.addaudithook(audit)
runpy.run_path("serve.py", run_name="__main__")
"""


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def put(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def pins(paths):
    return {str(path): sha(path) for path in paths if path.is_file()}


@contextmanager
def server(state, log):
    argv = [sys.executable, "-B", "-u", "-c", START, "--port", "0", "--state-dir", str(state)]
    with log.open("w") as stderr, subprocess.Popen(argv, cwd=OS, text=True, stdout=subprocess.PIPE, stderr=stderr) as child:
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(child.stdout, selectors.EVENT_READ)
                require(bool(ready.select(timeout=10)), "CANONICAL_PORTAL_START_TIMEOUT")
                banner = child.stdout.readline()
            origin = re.search(r"http://127\.0\.0\.1:\d+", banner)
            require(origin is not None, "CANONICAL_PORTAL_DID_NOT_START")
            yield origin[0], child.pid, now()
        finally:
            child.terminate()
            child.communicate(timeout=10)


def request(origin, phase, *, dated=True, at=None):
    start = now()
    query = {"date": DAY, "reported_at": at or start} if dated else {"view": "current"}
    url = origin + API + "?" + urlencode(query)
    try:
        with build_opener(ProxyHandler({})).open(url, timeout=14) as response:
            code, payload = response.status, response.read()
    except HTTPError as error:
        code, payload = error.code, error.read()
    return {"phase": phase, "mode": "date" if dated else "current", "requested_at": start, "response_at": now(),
            "requested_cutoff": query.get("reported_at"), "http": code, "body": json.loads(payload)}


def native(out, state, operation, at):
    args = [sys.executable, "-B", "-m", "domains.data_support.close_batches", operation, "--state", str(state),
            "--as-of", at, "--batch-id", SOURCE]
    started = now()
    result = subprocess.run(args, cwd=OS, capture_output=True, text=True, timeout=35)
    finished = now()
    require(result.returncode in (0, 2), f"ORIGINAL_05_COMMAND_EXIT {result.stderr}")
    receipt = {"operation": operation, "argv": args, "process_started_at": started,
               "process_finished_at": finished, "exit": result.returncode, "body": json.loads(result.stdout)}
    put(out, receipt)
    return receipt


def quote(record):
    if record["http"] != 200:
        return None
    if record["mode"] == "date":
        return record["body"]["quotes"]
    return record["body"].get("last_closed_quotes")


def run03(record):
    body = record["body"]
    return {key: body[key] for key in ("status", "runs", "date", "market_close_at")}


def audit(out):
    protected_paths = [
        OS / "domains/data_support/close_batch_authority.json", OS / "domains/data_support/close_batches.py",
        OS / "domains/historical_performance/close_observation.py", OS / "apps/web/research-close.js",
    ]
    public_source = json.loads(protected_paths[0].read_bytes())["batches"][SOURCE]
    protected_paths.extend(PROJECT / public_source[k]["path"] for k in ("receipt", "payload"))
    original = pins(protected_paths)
    state = out / "isolated_portal"
    market = state / "data_support"
    market.mkdir(parents=True)
    db_path = market / "quote_batches.sqlite3"
    records = []

    with server(state, out / "portal-first.log") as (origin, first_pid, first_started):
        local_paths = [state / name for name in ("policies.sqlite3", "opportunities.sqlite3", "admitted_history.sqlite3")]
        local_before = pins(local_paths)
        first = request(origin, "before", dated=False)
        records.append(first)
        require(first["http"] == 200 and first["body"]["status"] == "no_approved_run",
                "CURRENT_ORIGINAL_03_STATE_CHANGED")
        with ThreadPoolExecutor(max_workers=4) as workers:
            before = list(workers.map(lambda _: request(origin, "before"), range(8)))
        records.extend(before)
        require(all(row["http"] == 200 and quote(row)["status"] == "awaiting_registered_05_receipt" for row in before)
                and not db_path.exists() and pins(local_paths) == local_before,
                "GET_CREATED_DATABASE_OR_EXPOSED_UNREGISTERED_RECEIPT")

        synchronization = Barrier(5)
        stop = Event()
        seen_visible = Event()
        count = Lock()
        overlapping = []

        def reader():
            synchronization.wait(timeout=5)
            while not stop.is_set():
                response = request(origin, "concurrent")
                with count:
                    overlapping.append(response)
                if (quote(response) or {}).get("status") == "received":
                    seen_visible.set()
                stop.wait(0.012)

        with ThreadPoolExecutor(max_workers=4) as workers:
            pollers = [workers.submit(reader) for _ in range(4)]
            synchronization.wait(timeout=5)
            try:
                sleep(0.045)
                written = native(out / "native_register.json", market, "register", now())
                require(written["exit"] == 0, "ACTUAL_NATIVE_REGISTER_FAILED")
                seen_visible.wait(timeout=5)
            finally:
                stop.set()
            for poller in pollers:
                poller.result(timeout=10)
        records.extend(overlapping)
        put(out / "concurrent_HTTP.json", overlapping)

        before_register, at_register = written["body"]["registered_at"], written["body"]["registered_at"]
        before_register = (datetime.fromisoformat(before_register) - timedelta(microseconds=1)).isoformat()
        source_at = written["body"]["proof"]["source_received_at"]
        overlap_count = sum(row["requested_at"] <= written["process_finished_at"]
                            and row["response_at"] >= written["process_started_at"] for row in overlapping)
        timestamp_overlap = sum(row["requested_at"] <= at_register <= row["response_at"] for row in overlapping)
        concurrent_status = {quote(row)["status"] for row in overlapping if quote(row)}
        require(overlap_count > 0 and all(row["http"] == 200 for row in overlapping)
                and concurrent_status == {"awaiting_registered_05_receipt", "received"}
                and all(quote(row).get("session_row_count") == 2 and quote(row)["registered_at"] == at_register
                        for row in overlapping if quote(row)["status"] == "received"),
                "CONCURRENT_READS_NOT_COMPLETE_OR_NOT_ON_BOTH_SIDES")
        stable_db = sha(db_path)
        with ThreadPoolExecutor(max_workers=6) as workers:
            after = list(workers.map(lambda _: request(origin, "after"), range(12)))
        old = request(origin, "after_old_as_of", at=before_register)
        exact = request(origin, "after_exact_as_of", at=at_register)
        first_after = request(origin, "after_current", dated=False)
        records.extend([*after, old, exact, first_after])
        require(all(row["http"] == 200 and quote(row)["status"] == "received"
                    and quote(row)["registered_at"] == at_register and quote(row)["received_at"] == source_at
                    and quote(row)["session_row_count"] == 2 for row in [*after, exact])
                and quote(old)["status"] == "awaiting_registered_05_receipt"
                and run03(first_after) == run03(first) and sha(db_path) == stable_db and pins(local_paths) == local_before,
                "POST_COMMIT_VISIBILITY_OR_GET_PERSISTENCE_MISMATCH")
        if run03(first)["date"] == "2026-12-07":
            require(quote(first)["status"] == "awaiting_registered_05_receipt"
                    and quote(first_after)["status"] == "received" and quote(first_after)["registered_at"] == at_register,
                    "ACTUAL_12_07_CURRENT_CARD_DID_NOT_FOLLOW_PRIVATE_REGISTRATION")

        replayed = native(out / "native_idempotent_register.json", market, "register", now())
        require(replayed["exit"] == 0 and replayed["body"] == written["body"] and sha(db_path) == stable_db,
                "NATIVE_REPEAT_REGISTRATION_CHANGED_LEDGER")

        lock = sqlite3.connect(db_path)
        try:
            lock.execute("BEGIN EXCLUSIVE")
            with ThreadPoolExecutor(max_workers=2) as workers:
                fault = workers.submit(request, origin, "real_sqlite_lock")
                fault_current = workers.submit(request, origin, "real_sqlite_lock_current", dated=False)
                locked, locked_current = fault.result(timeout=12), fault_current.result(timeout=12)
        finally:
            lock.rollback()
            lock.close()
        records.extend([locked, locked_current])
        require(locked["http"] == 503 and locked["body"] == {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"}
                and locked_current["http"] == 200 and run03(locked_current) == run03(first_after)
                and quote(locked_current)["status"] == "unavailable", "REAL_05_LOCK_SWALLOWED_03_OR_IMPLIED_MISSING")
        recovered = request(origin, "lock_released", at=at_register)
        records.append(recovered)
        require(recovered["http"] == 200 and recovered["body"] == exact["body"]
                and sha(db_path) == stable_db and pins(local_paths) == local_before,
                "UNLOCK_DID_NOT_RESTORE_EXACT_05_BODY_OR_CHANGED_STORE")

    with server(state, out / "portal-reopened.log") as (reopened, second_pid, second_started):
        new_exact = request(reopened, "reopened_exact_as_of", at=at_register)
        new_old = request(reopened, "reopened_old_as_of", at=before_register)
        records.extend([new_exact, new_old])
        require(first_pid != second_pid and new_exact["body"] == exact["body"] and new_old["body"] == old["body"]
                and sha(db_path) == stable_db, "RESTART_CHANGED_FIXED_AS_OF_PAYLOAD_OR_STORE")
    ledger = native(out / "native_reopened_batch.json", market, "read-batch", now())
    require(ledger["exit"] == 0 and ledger["body"] == written["body"] and sha(db_path) == stable_db,
            "NATIVE_REOPEN_CHANGED_PRIVATE_RECORD")
    require(original == pins(protected_paths), "ORIGINAL_SOURCE_OR_CODE_CHANGED_UNDER_READ")
    put(out / "HTTP.json", records)
    connections = []
    for name, service_started in (("portal-first.log", first_started), ("portal-reopened.log", second_started)):
        for line in (out / name).read_text().splitlines():
            if line.startswith("SQLITE_CONNECT "):
                row = json.loads(line.removeprefix("SQLITE_CONNECT "))
                if datetime.fromisoformat(row["at"]) >= datetime.fromisoformat(service_started):
                    connections.append(row)
    require(len(connections) > 0 and all(row["target"] == db_path.as_uri() + "?mode=ro" for row in connections),
            "TEST_GET_SQLITE_OPENED_WRITE_OR_UNEXPECTED_STORE")

    put(out / "RESULT.json", {
        "status": "NATIVE_05_AND_CANONICAL_PORTAL_CONCURRENT_ASOF_REOPEN_PASS",
        "request_count": len(records), "concurrent_http_responses": len(overlapping),
        "requests_overlapping_original_registration_process": overlap_count,
        "requests_overlapping_actual_stored_registration_timestamp": timestamp_overlap,
        "concurrent_phases_observed": sorted(concurrent_status), "all_visible_responses_two_rows": True,
        "registration_append_seq": written["body"]["append_seq"], "original_source_actual_received_at": source_at,
        "actual_isolated_registration_at": at_register, "old_as_of": before_register,
        "portal_processes": [first_pid, second_pid], "read_only_SQLite_connections_in_GETs": len(connections),
        "GET_store_untouched_sha256": stable_db, "03_actual_state_before_and_after_fault": run03(first_after),
        "native_05_lock_fault": {"dated_http": locked["http"], "current_05": quote(locked_current)["status"],
                                 "current_03": run03(locked_current), "exact_recovered": recovered["body"] == exact["body"]},
        "canonical_sources_unchanged": original, "formal_state_accessed": False,
        "true_03_run_positive_remaining": "No approved current 03 run exists. Isolation of no_approved_run is observed.",
        "notifications": 0, "outbound_network_calls": 0,
    })
    print(json.dumps({"result": str(out / "RESULT.json"), "sha256": sha(out / "RESULT.json")}, ensure_ascii=False))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    require(out.is_relative_to(HERE) and out != HERE, "ISOLATED_DIRECTORY_REQUIRED")
    out.mkdir(exist_ok=False)
    audit(out)


if __name__ == "__main__":
    main()
