"""Read an already registered 05 batch, then reopen the original Portal twice from a private snapshot."""

from argparse import ArgumentParser
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import http.client
from importlib import metadata
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlencode


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = ENGINE / "local"
RETRY = PORTAL / "dec08_licensed_close_retry_candidate"
ATTEMPT, FOLLOW, GROUP = RETRY / "attempt-002", RETRY / "prepare-002", RETRY / "controller-run-002"
PRIOR = ("2026-12-04", "sharadar-20261208-052350-original")
DAY = "2026-12-08"
SYMBOLS = {"MSFT": "SHARADAR:198508", "WMT": "SHARADAR:199233"}
UNAPPROVED = "0" * 64
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches as quotes
from domains.user_config import managed_close as execution


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path):
    return json.loads(path.read_bytes())


def pin(path, body=None):
    if body is None:
        body = path.read_bytes()
    return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def files():
    return [Path(quotes.__file__), quotes.AUTHORITY, execution.REGISTRY,
            ENGINE / "domains/historical_performance/managed_close_sources.json", ENGINE / "serve.py"]


def module_pointer():
    authority = quotes.authority()
    return {"executable": sys.executable, "prefix": sys.prefix,
            "versions": {name: metadata.version(name) for name in ("numpy", "pandas", "pyarrow")},
            "source": pin(files()[0]), "authority": pin(quotes.AUTHORITY), "expected_authority_sha256": quotes.AUTHORITY_SHA,
            "approved_05_batches": sorted(authority["batches"]), "allowed_securities": authority["allowed_instruments"]}


def pending_status():
    jobs = {}
    for role in ("watch", "follow", "preview"):
        launch_path = GROUP / f"{role}.LAUNCH.json"
        launch = read(launch_path)
        pid = launch["pid"]
        proc = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "pid=,lstart=,command="], capture_output=True,
                              text=True, check=False, timeout=5)
        jobs[role] = {"launch": pin(launch_path), "pid": pid, "process": proc.stdout.strip() or None,
                      "wait": pin(GROUP / f"{role}.WAIT.json") if (GROUP / f"{role}.WAIT.json").is_file() else None}
    live_serve = subprocess.run(["/bin/ps", "-ww", "-A", "-o", "pid=,command="], capture_output=True, text=True,
                               check=False, timeout=5)
    scan = [line.strip() for line in live_serve.stdout.splitlines()
            if re.search(r"(?:^|\s)(?:\S*/)?serve\.py(?:\s|$)", line) and "Investment_OS_2.0" in line]
    return {"observed_at": now(), "capture": pin(ATTEMPT / "START.json"), "approved_scope": pin(GROUP / "AUTHORIZED_SCOPE_READBACK.json"),
            "jobs": jobs, "source_module": module_pointer(), "canonical_calendar": execution.registry()["calendar"],
            "approved_current_runs": sum(row["source_scope"] == execution.CURRENT for row in execution.registry()["runs"].values()),
            "current_04_source_count": len(read(files()[3])["current_sources"]),
            "native_serve_processes_with_absolute_install_path": scan,
            "second_receipt": (ATTEMPT / "RECEIPT.json").is_file(), "second_follow": (FOLLOW / "RESULT.json").is_file()}


def published_batch(path):
    need(path.resolve() == path and path.is_relative_to(RETRY) and path.name == "RESULT.json",
         "EXACT_ATTEMPT_002_PUBLICATION_AUDIT_REQUIRED")
    published = read(path)
    follow = read(FOLLOW / "RESULT.json")
    batch = follow["batch_id"]
    need(follow["status"] == "ACTUAL_LICENSED_CAPTURE_AND_ORIGINAL_05_PROPOSAL_VERIFIED"
         and published["status"] == "CATALOG_MODULE_ONLY_PUBLISHED_AND_NATIVE_READ_BACK" and published["canonical"] is True
         and published["added_batches"] == [batch] and published["module"] == pin(files()[0])
         and published["new_catalog"] == pin(quotes.AUTHORITY) and published["registered"] is published["restarted"] is False,
         "SECOND_ATTEMPT_PUBLICATION_BINDING_OR_ACTIVE_MODULE_DRIFT")
    receipt = pin(ATTEMPT / "RECEIPT.json")
    expected = published["actual_new_source_proof"][batch]["body"]
    approval = FOLLOW / "CONTROLLER_PUBLISH_APPROVAL.json"
    preview_path = GROUP / "preview.stdout"
    preview = read(preview_path)
    allowed = read(GROUP / "AUTHORIZED_SCOPE_READBACK.json")
    auth = read(approval)
    binding = auth["publish_bindings"]
    need(published["controller_authorization"] == pin(approval)
         and preview["status"] == "PREVIEW_READY_CONTROLLER_CONFIRMATION_REQUIRED" and preview["publish_bindings"] == binding
         and allowed["date"] == DAY and allowed["symbols"] == list(SYMBOLS) and allowed["approved_request_count"] == 1
         and allowed["declared_use"] == "licensed_existing_valuation_only" and allowed["additional_fee_authorized"] is False
         and binding["session"] == DAY and binding["batch_id"] == batch
         and binding["follower_sha256"] == pin(FOLLOW / "RESULT.json")["sha256"]
         and binding["candidate_code_sha256"] == published["module"]["sha256"]
         and binding["candidate_catalog_sha256"] == published["new_catalog"]["sha256"]
         and binding["actual_capture_receipt_sha256"] == expected["source_receipt_sha256"] == receipt["sha256"]
         and binding["actual_capture_payload_sha256"] == expected["response_sha256"] == pin(ATTEMPT / "licensed_prices_private.csv")["sha256"]
         and published["actual_new_source_proof"][batch]["exit"] == 0, "EXACT_SECOND_APPROVAL_SOURCE_AND_PROOF_REQUIRED")
    return batch, {"result": pin(path), "authorization": pin(approval), "preview": pin(preview_path), "receipt": receipt}


def stable_copy(source, destination):
    sidecars = [Path(str(source) + suffix) for suffix in ("-wal", "-shm", "-journal")]
    need(source.resolve() == source and source.is_file() and not any(path.exists() for path in sidecars),
         "WAIT_QUIET_REGISTERED_SQLITE_SNAPSHOT")
    before = source.stat()
    body = source.read_bytes()
    after = source.stat()
    signature = lambda s: (s.st_ino, s.st_size, s.st_mtime_ns)
    need(signature(before) == signature(after) and body == source.read_bytes() and not any(path.exists() for path in sidecars),
         "WAIT_STABLE_REGISTERED_SQLITE_SNAPSHOT")
    need(body.startswith(b"SQLite format 3\x00"), "SOURCE_SNAPSHOT_NOT_SQLITE")
    destination.write_bytes(body)
    return {"original": pin(source, body), "private": pin(destination)}


def native(module, arguments):
    argv = [sys.executable, "-B", "-m", module, *arguments]
    proc = subprocess.run(argv, cwd=ENGINE, capture_output=True, text=True, check=False, timeout=45)
    return {"exit": proc.returncode, "body": json.loads(proc.stdout), "argv": argv}


def boundary_check(state, day, batch, cutoff):
    db_state = state / "data_support"
    module = "domains.data_support.close_batches"
    inspected = native(module, ["inspect", "--batch-id", batch, "--as-of", cutoff])
    registered = native(module, ["read-batch", "--state", str(db_state), "--batch-id", batch, "--as-of", cutoff])
    if registered["exit"] == 2 and registered["body"].get("reason") == "CLOSE_BATCH_NOT_VISIBLE":
        raise ValueError("WAIT_ACTUAL_05_FORMAL_REGISTRATION")
    need(inspected["exit"] == registered["exit"] == 0 and inspected["body"] == registered["body"]["proof"],
         "ORIGINAL_BATCH_PROOF_AND_REGISTERED_BYTES_DIFFER")
    proof = inspected["body"]
    hold = registered["body"]
    first = quotes.instant(hold["registered_at"])
    prior = (first - timedelta(microseconds=1)).isoformat()
    exact = first.isoformat()
    before = native(module, ["read-session", "--state", str(db_state), "--session", day, "--as-of", prior])
    after = native(module, ["read-session", "--state", str(db_state), "--session", day, "--as-of", exact])
    marks = quotes.valuation_marks(db_state, day=day, as_of=exact)
    need(before["exit"] == 2 and before["body"]["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
         and after["exit"] == 0 and after["body"]["marks_only"] is True
         and after["body"]["authorized_03_run_id"] is after["body"]["operational_04_publication"] is None
         and {r["security_id"] for r in after["body"]["revisions"]} == set(SYMBOLS.values()) == set(marks["marks"])
         and {(r["symbol"], r["security_id"]) for r in proof["rows"] if r["session_date"] == day} == set(SYMBOLS.items())
         and all(r["batch_id"] == batch and r["source_receipt_sha256"] == proof["source_receipt_sha256"]
                 and quotes.instant(r["registered_at"]) == first for r in marks["provenance"].values()),
         "ORIGINAL_05_FIRST_REGISTRATION_OR_EXACT_TWO_SECURITY_MARKS_DRIFT")
    return {"batch": registered, "unregistered_session": before, "first_registered_session": after,
            "valuation_marks": marks, "first_registered_cutoff": exact, "before_first_registered_cutoff": prior}


def get(base, path, query):
    conn = http.client.HTTPConnection("127.0.0.1", int(base.rsplit(":", 1)[1]), timeout=14)
    started = now()
    try:
        conn.request("GET", path + "?" + urlencode(query))
        res = conn.getresponse()
        body = json.loads(res.read())
        return {"status": res.status, "started_at": started, "finished_at": now(), "body": body}
    finally:
        conn.close()


def original_service():
    path = PORTAL / "portal_05_concurrent_native_reopen/verify.py"
    spec = spec_from_file_location("_existing_portal_service", path)
    original = module_from_spec(spec)
    spec.loader.exec_module(original)
    original.START = '''import json, os, sys
from hashlib import sha256
from pathlib import Path
from domains.data_support import close_batches as native
source = Path(native.__file__)
pointer = {"module": str(source), "module_sha": sha256(source.read_bytes()).hexdigest(), "catalog": str(native.AUTHORITY),
           "catalog_sha": sha256(native.AUTHORITY.read_bytes()).hexdigest(), "prefix": sys.prefix, "pid": os.getpid()}
os.write(2, ("ORIGINAL_05_POINTER " + json.dumps(pointer, ensure_ascii=False) + "\\n").encode())
''' + original.START
    return original.server


def portal_reopen(out, state, day, boundary, cutoff):
    expected = {"market": "/api/research-close-observation", "report": "/api/research-close"}
    paths = ("portal-first.log", "portal-reopen.log")
    records = []
    monday = (date.fromisoformat(day) - timedelta(days=date.fromisoformat(day).weekday())).isoformat()
    for filename in paths:
        log = out / filename
        with original_service()(state, log) as (origin, pid, started):
            date_query = {"date": day, "reported_at": boundary["first_registered_cutoff"]}
            prior = get(origin, expected["market"], date_query | {"reported_at": boundary["before_first_registered_cutoff"]})
            exact = get(origin, expected["market"], date_query)
            current = get(origin, expected["market"], {"view": "current"})
            query = {"managed_run": UNAPPROVED, "strategy": "readback-unapproved", "reported_at": cutoff}
            daily = get(origin, expected["report"], query | {"date": day, "period": "day"})
            weekly = get(origin, expected["report"], query | {"date": monday, "period": "week"})
        pointer, = [json.loads(line.removeprefix("ORIGINAL_05_POINTER ")) for line in log.read_text().splitlines()
                    if line.startswith("ORIGINAL_05_POINTER ")]
        need(pointer["pid"] == pid and pointer["module_sha"] == pin(files()[0])["sha256"]
             and pointer["catalog_sha"] == pin(quotes.AUTHORITY)["sha256"]
             and pointer["prefix"] == sys.prefix, "PORTAL_REOPEN_ACTIVE_MODULE_DRIFT")
        need(prior["status"] == exact["status"] == current["status"] == 200
             and prior["body"]["quotes"]["status"] == "awaiting_registered_05_receipt"
             and exact["body"]["quotes"]["status"] == "received" and exact["body"]["quotes"]["session_row_count"] == 2
             and quotes.instant(exact["body"]["quotes"]["registered_at"]) == quotes.instant(boundary["first_registered_cutoff"])
             and current["body"]["status"] == "no_approved_run" and not current["body"]["runs"]
             and daily["status"] == 404 and daily["body"]["error"] == "MANAGED_CLOSE_NOT_REGISTERED"
             and weekly["status"] == 404 and weekly["body"]["error"] == "MANAGED_WEEK_RUN_NOT_APPROVED",
             "PORTAL_EXACT_REGISTRATION_OR_NO_04_REPORT_EVIDENCE_DRIFT")
        if current["body"]["date"] == day:
            need(current["body"]["last_closed_quotes"] == exact["body"]["quotes"], "CURRENT_AND_DATED_05_RECEIPTS_DIFFER")
        records.append({"process": pointer, "started_at": started, "local_log": pin(log), "before": prior, "first": exact,
                        "current": current, "daily": daily, "weekly": weekly})
    need(records[0]["process"]["pid"] != records[1]["process"]["pid"]
         and all(records[0][key]["body"] == records[1][key]["body"] for key in ("before", "first", "daily", "weekly")),
         "TWO_NATIVE_PORTAL_PROCESSES_DISAGREE_AT_FIXED_OBSERVATION")
    return records


def audit(args, out):
    original_paths = files()
    pinned = {str(path): pin(path) for path in original_paths}
    if args.mode == "current":
        need(args.publication is not None, "WAIT_ACTUAL_002_PUBLICATION_AUDIT")
        batch, publication = published_batch(args.publication)
        day = DAY
    else:
        day, batch = PRIOR
        publication = None
    registry = execution.registry()
    need(not any(run["source_scope"] == execution.CURRENT for run in registry["runs"].values()),
         "ACTUAL_03_APPROVAL_PRESENT_USE_ITS_REAL_RUN_READBACK")
    cutoff = now()
    state = out / "private-copy"
    quote_store = state / "data_support"
    quote_store.mkdir(parents=True)
    snapshots = [
        stable_copy(LOCAL / "data_support/quote_batches.sqlite3", quote_store / "quote_batches.sqlite3"),
        stable_copy(LOCAL / "policies.sqlite3", state / "policies.sqlite3"),
    ]
    phase05 = boundary_check(state, day, batch, cutoff)
    close = execution.sessions(registry["calendar"], include_previous=True)[day]
    phase03 = native("domains.user_config.managed_close", ["--policy-db", str(state / "policies.sqlite3"), "read",
                       "--run-id", UNAPPROVED, "--session", day, "--closed-at", close,
                       "--expected-policy-id", UNAPPROVED, "--expected-ledger-id", UNAPPROVED])
    need(phase03["exit"] == 2 and phase03["body"]["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN", "ORIGINAL_03_READ_DIFFERS")
    original04 = ENGINE / "domains/historical_performance/managed_close_due.py"
    due_argv = [sys.executable, "-I", "-B", __file__, "_readonly_due", cutoff]
    due = subprocess.run(due_argv, cwd=ENGINE, capture_output=True, text=True, check=False, timeout=30)
    phase04 = {"exit": due.returncode, "body": json.loads(due.stdout), "argv": due_argv, "entry": pin(original04)}
    need(phase04["exit"] == 0 and phase04["body"]["status"] == "no_approved_run"
         and phase04["body"]["approved_run_count"] == 0 and not phase04["body"]["sessions"], "ORIGINAL_04_NO_APPROVAL_DUE_DIFFERS")
    native_portal = portal_reopen(out, state, day, phase05, cutoff)
    need({str(path): pin(path) for path in original_paths} == pinned
         and all(pin(Path(copy["original"]["path"])) == copy["original"] for copy in snapshots)
         and pin(quote_store / "quote_batches.sqlite3") == snapshots[0]["private"], "AUTHORITY_OR_SOURCE_DB_CHANGED_DURING_READBACK")
    return {"status": "REGISTERED_05_03_04_TWO_NATIVE_PORTAL_REOPENS_VERIFIED", "observed_at": now(), "session": day,
            "mode": args.mode, "snapshot_cutoff": cutoff, "publication": publication, "installed_runtime": module_pointer(),
            "pinned_source_files": pinned, "copied_original_databases": snapshots, "05": phase05, "03": phase03, "04": phase04,
            "portal_reopens": native_portal, "production_writes": 0, "vendor_requests": 0, "notifications_sent": 0}


def readonly_due(cutoff):
    import os
    from domains.historical_performance.managed_close_due import run_due

    def audit_effect(event, args):
        if event == "open" and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            raise RuntimeError("ORIGINAL_04_READBACK_MAY_NOT_WRITE")
        if event.startswith("socket.") or event == "subprocess.Popen":
            raise RuntimeError("ORIGINAL_04_READBACK_EXTERNAL_CALL_DENIED")
        if event in {"os.mkdir", "os.remove", "os.rename", "os.rmdir"}:
            raise RuntimeError("ORIGINAL_04_READBACK_FILESYSTEM_MUTATION_DENIED")

    sys.addaudithook(audit_effect)
    need(not any(row["source_scope"] == execution.CURRENT for row in execution.registry()["runs"].values()),
         "ACTUAL_03_APPROVAL_PRESENT_USE_ITS_REAL_RUN_READBACK")
    print(json.dumps(run_due(LOCAL, cutoff), ensure_ascii=False))


if __name__ == "__main__":
    if sys.argv[1:2] == ["_readonly_due"]:
        readonly_due(sys.argv[2])
        raise SystemExit(0)
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("status", "historical", "current"))
    parser.add_argument("--publication", type=Path)
    parser.add_argument("--run", default="")
    args = parser.parse_args()
    if args.mode == "status":
        print(json.dumps(pending_status(), ensure_ascii=False, indent=2))
        raise SystemExit(0)
    need(args.run.startswith("run-") and Path(args.run).name == args.run, "FRESH_PRIVATE_OUTPUT_RUN_REQUIRED")
    out = HERE / args.run
    out.mkdir()
    try:
        result = audit(args, out)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as issue:
        result = {"status": "WAITING_OR_REFUSED", "reason": str(issue), "at": now(), "production_writes": 0}
    (out / "RESULT.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(pin(out / "RESULT.json"), ensure_ascii=False))
    raise SystemExit(0 if result["status"].endswith("_VERIFIED") else 75)
