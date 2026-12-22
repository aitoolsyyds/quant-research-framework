"""Run one delayed, explicitly selected Dec 8 close observation through the original gates."""

from argparse import ArgumentParser
from datetime import timedelta
from hashlib import sha256
from http.client import HTTPException
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
from shlex import split as shell_fields
import subprocess
import sys
from time import sleep
from types import SimpleNamespace


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = next(path for path in HERE.parents if path.name == "量化研究")
ORIGINAL = PORTAL / "dec08_licensed_close_capture"
ORIGINAL_PREVIEW = PORTAL / "close_catalog_immutable_release_candidate"
FIRST = ORIGINAL / "MODERATOR_FIRST_ACTUAL_NO_COVERAGE.json"
ATTEMPT = HERE / "attempt-002"
FOLLOW = HERE / "prepare-002"
PROPOSALS = HERE / "proposals"
CONTROLLER = "REF_REDACTED"
sys.path.insert(0, str(ORIGINAL))
import capture as native


def read(path):
    return json.loads(path.read_bytes())


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def import_native(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def unchanged(path, expected):
    need(path.resolve() == path and path.is_file() and path.stat().st_nlink == 1, "EXACT_REGULAR_ORIGINAL_FILE_REQUIRED")
    ref = native.reference(path)
    need(ref == expected, "ORIGINAL_FIRST_ATTEMPT_BYTES_DRIFT")
    return ref


def first_custody(digest):
    original = unchanged(FIRST, {"path": str(FIRST), "bytes": FIRST.stat().st_size, "sha256": digest})
    first = read(FIRST)
    need(first["status"] == "FIRST_EXACT_LICENSED_CAPTURE_HTTP200_NO_CURRENT_ROWS_NO_GRANT"
         and first["capture_actual_wait"]["exit"] == 75 and first["actual_rows"] == 0 and first["expected_rows"] == 2
         and first["publication_attempted"] is first["production_05_registration"] is False, "NO_TERMINAL_EMPTY_FIRST_ATTEMPT")
    exact = ORIGINAL / "attempt-001"
    for key, path in (("capture_start", exact / "START.json"), ("receipt", exact / "RECEIPT.json"),
                      ("response_payload", exact / "licensed_prices_private.csv"),
                      ("follower", ORIGINAL / "prepare-001/RESULT.json"),
                      ("preview_wait", ORIGINAL_PREVIEW / "controller-preview-only-9hlfx_j3/WAIT.json")):
        unchanged(path, first[key])
    receipt, start = read(exact / "RECEIPT.json"), read(exact / "START.json")
    sent = native.close05.instant(receipt["request_started_at"])
    received = native.close05.instant(receipt["response_received_at"])
    dates = native.checked_rows((exact / "licensed_prices_private.csv").read_bytes(), received)
    need(receipt["status"] == "RECEIVED_PARTIAL_PROBE" and receipt["http_status"] == 200 and receipt["http_requests"] == 1
         and receipt["rows_received"] == 0 and receipt["expected_rows"] == 2
         and receipt["entitlement_reference"] == str(native.close05.LICENSE)
         and receipt["response_sha256"] == first["response_payload"]["sha256"]
         and dates == (set(), {(symbol, native.SESSION) for symbol in native.SYMBOLS}, [])
         and start["license"] == native.reference(native.close05.LICENSE)
         and start["next_http_requests_max"] == 1
         and native.close05.instant(start["not_before"]) <= sent <= received < native.close05.instant(start["deadline"])
         and not (exact / "PROPOSED_GRANT.json").exists(), "PREVIOUS_RESPONSE_IS_NOT_EXACT_HEADER_ONLY_WITHIN_SCOPE")
    return original, start


def schedule(digest):
    original, first = first_custody(digest)
    version, close = native.validated_authority()
    not_before, deadline = close + timedelta(minutes=105), close + timedelta(hours=2)
    need(first["session"] == native.SESSION and first["calendar_version"] == version
         and native.close05.instant(first["official_close_at"]) == close
         and native.close05.instant(first["deadline"]) == deadline
         and not_before.isoformat() == "2026-12-08T22:45:00+00:00"
         and deadline.isoformat() == "2026-12-08T23:00:00+00:00", "EXACT_DELAYED_WINDOW_DRIFT")
    return {"session": native.SESSION, "official_close_at": close.isoformat(), "not_before": not_before.isoformat(),
            "deadline": deadline.isoformat(), "calendar_version": version, "next_http_requests_max": 1,
            "first_actual_empty": original}


def window(status, observed):
    begin, end = (native.close05.instant(status[field]) for field in ("not_before", "deadline"))
    need(observed < end, "RETRY_WINDOW_EXPIRED")
    return begin, end


def claim_request(attempt, status, observed):
    begin, _ = window(status, observed)
    need(observed >= begin, "RETRY_WINDOW_NOT_OPEN")
    native.document(attempt / "REQUEST_CLAIM.json", {"at": observed.isoformat(), "request_limit": 1,
                    "source": "CLAIMED_BEFORE_ORIGINAL_HTTP_CALL", "first_actual_empty": status["first_actual_empty"]})


def bounded_transport(connection, status):
    request = connection.request
    issued = False

    def send(*args, **kwargs):
        nonlocal issued
        observed = native.utc()
        begin, _ = window(status, observed)
        need(observed >= begin, "RETRY_WINDOW_NOT_OPEN")
        need(not issued, "SECOND_HTTP_REQUEST_FORBIDDEN")
        issued = True
        return request(*args, **kwargs)

    connection.request = send
    return connection


def watch(attempt, digest):
    status = schedule(digest)
    begin, _ = window(status, native.utc())
    attempt.mkdir(mode=0o700)
    native.document(attempt / "START.json", status | {"pid": os.getpid(), "observed_at": native.utc().isoformat(),
                    "license": native.reference(native.close05.LICENSE), "http_requests_started": 0})
    while native.utc() < begin:
        sleep(min(30, max(.1, (begin - native.utc()).total_seconds())))
    try:
        need(schedule(digest) == status, "RETRY_CALENDAR_OR_FIRST_RECEIPT_CHANGED")
        claim_request(attempt, status, native.utc())
        transport = native.HTTPSConnection
        native.HTTPSConnection = lambda *args, **kwargs: bounded_transport(transport(*args, **kwargs), status)
        try:
            return native.capture(attempt, status["calendar_version"], native.close05.instant(status["official_close_at"]))
        finally:
            native.HTTPSConnection = transport
    except (HTTPException, UnicodeError, OSError, ValueError) as exc:
        # Native transport or credential exception prose can contain sensitive query details.
        safe = str(exc) if isinstance(exc, ValueError) and str(exc).isupper() else type(exc).__name__
        native.document(attempt / "FAILURE.json", {"status": "CAPTURE_FAILED", "reason": safe,
                                                 "observed_at": native.utc().isoformat()})
        return 2


def own_start(attempt, digest):
    expected = schedule(digest)
    started = read(attempt / "START.json")
    need(all(started[key] == value for key, value in expected.items()) and started["pid"] > 0
         and started["license"] == native.reference(native.close05.LICENSE), "RETRY_SELECTED_ATTEMPT_DOES_NOT_MATCH")
    return started


def verify_claim(attempt, started):
    claim = read(attempt / "REQUEST_CLAIM.json")
    at = native.close05.instant(claim["at"])
    begin, _ = window(started, at)
    need(at >= begin and claim["first_actual_empty"] == started["first_actual_empty"]
         and claim["source"] == "CLAIMED_BEFORE_ORIGINAL_HTTP_CALL" and claim["request_limit"] == 1,
         "RETRY_REQUEST_CLAIM_MISMATCH")
    receipt = read(attempt / "RECEIPT.json")
    need(at <= native.close05.instant(receipt["request_started_at"]), "RETRY_RECEIPT_BEFORE_OWN_REQUEST_CLAIM")


def process_identity(attempt, pid):
    result = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "lstart=", "-o", "stat=", "-o", "command="],
                            capture_output=True, text=True, check=False, timeout=5)
    fields = result.stdout.strip().split(maxsplit=6)
    if result.returncode or len(fields) != 7 or fields[5].startswith("Z"):
        return None
    try:
        command = shell_fields(fields[6])
        script = command.index(str(HERE / "retry.py"))
        args = command[script + 1:]
        selected = args[args.index("--attempt") + 1] if "--attempt" in args else str(ATTEMPT)
    except (ValueError, IndexError):
        return None
    return " ".join(fields[:5]) if args and args[0] == "watch" and selected == str(attempt) else None


def bind_follower(attempt):
    follower = import_native("_retry_original_follow", ORIGINAL / "follow_capture.py")
    follower.CAPTURE = attempt
    follower.PREPARE = HERE / "prepare.py"
    follower.identity = lambda pid: process_identity(attempt, pid)
    return follower


def prepare(attempt, folder, grant, batch, cutoff):
    need(grant == attempt / "PROPOSED_GRANT.json" and grant.resolve() == grant, "EXACT_RETRY_GRANT_REQUIRED")
    need(folder.resolve() == folder and folder.is_relative_to(HERE), "EXACT_RETRY_PROPOSAL_ROOT_REQUIRED")
    module = import_native("_retry_original_prepare", PORTAL / "close_authority_release_candidate/prepare_release.py")
    folder.mkdir(mode=0o700, exist_ok=True)
    module.HERE = folder
    return module.prepare(grant, batch, cutoff, False)


def bind_preview(attempt, follower, proposals, digest=None):
    preview = import_native("_retry_original_preview", ORIGINAL_PREVIEW / "publish_current_05.py")
    preview.ATTEMPT, preview.FOLLOW, preview.PREPARER = attempt, follower / "RESULT.json", proposals
    preview.HERE = HERE
    preview.APPROVAL = follower / "CONTROLLER_PUBLISH_APPROVAL.json"
    preview.checked.__globals__["PREPARER"] = proposals
    preview.checked.__globals__["HERE"] = HERE
    if digest is not None:
        validate = preview.validate_actual_follow

        def checked_preview(cutoff, recovery=None):
            started = own_start(attempt, digest)
            if (attempt / "RECEIPT.json").is_file():
                verify_claim(attempt, started)
            return validate(cutoff, recovery)

        preview.validate_actual_follow = checked_preview
    return preview


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("status", "watch", "follow", "preview", "publish"))
    parser.add_argument("--attempt", type=Path, default=ATTEMPT)
    parser.add_argument("--first-result-sha256", required=True)
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--controller-chat")
    parser.add_argument("--approval-sha256")
    parser.add_argument("--audit", type=Path)
    args = parser.parse_args()
    try:
        need(Path(sys.prefix).resolve() == PROJECT / ".venv-qlib", "PROJECT_PYTHON_REQUIRED")
        need(args.attempt == ATTEMPT and ATTEMPT.resolve() == ATTEMPT, "EXACT_ATTEMPT_002_REQUIRED")
        need(not args.wait or args.mode == "preview", "WAIT_ONLY_ON_PREVIEW")
        approval = (args.controller_chat, args.approval_sha256, args.audit)
        if args.mode == "publish":
            need(args.controller_chat == CONTROLLER and args.approval_sha256 is not None and args.audit is not None,
                 "RETRY_EXPLICIT_ORIGINAL_CONTROLLER_PUBLISH_REQUIRED")
        else:
            need(all(value is None for value in approval), "PUBLICATION_OPTIONS_ONLY_ON_PUBLISH")
        if args.mode == "status":
            status = schedule(args.first_result_sha256)
            print(json.dumps(status | {"attempt": str(ATTEMPT), "prepare": str(FOLLOW),
                                       "attempt_already_reserved": ATTEMPT.exists()}, ensure_ascii=False))
            return 0
        if args.mode == "watch":
            return watch(ATTEMPT, args.first_result_sha256)
        own_start(ATTEMPT, args.first_result_sha256)
        if args.mode == "follow":
            FOLLOW.mkdir(mode=0o700)
            return bind_follower(ATTEMPT).wait(FOLLOW)
        return bind_preview(ATTEMPT, FOLLOW, PROPOSALS, args.first_result_sha256).run(
            SimpleNamespace(operation=args.mode, wait=args.wait, controller_chat=args.controller_chat,
                            approval_sha256=args.approval_sha256, audit=args.audit))
    except (ValueError, OSError, KeyError, TypeError) as exc:
        reason = str(exc) if isinstance(exc, ValueError) and str(exc).isupper() else type(exc).__name__
        print(json.dumps({"status": "REJECTED", "reason": reason}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
