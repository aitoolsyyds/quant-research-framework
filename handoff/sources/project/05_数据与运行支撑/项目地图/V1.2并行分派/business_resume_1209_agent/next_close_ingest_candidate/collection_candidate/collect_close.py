"""Run the original one-request Sharadar collector for a separately approved date."""

import argparse
from datetime import date
from functools import partial
from http.client import HTTPException
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
import os
from pathlib import Path
from types import SimpleNamespace


HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("collection_intake", HERE.parent / "ingest.py")
intake = module_from_spec(spec)
spec.loader.exec_module(intake)
NATIVE, CLOSE = intake.native, intake.close05
need, stamp = CLOSE.require, CLOSE.instant
CLAIM_SOURCE = "CLAIMED_BEFORE_ORIGINAL_HTTP_CALL"
SCHEDULE_FIELDS = ("session", "calendar_version", "official_close_at", "not_before", "deadline",
                   "next_http_requests_max")
WAIT = {"CAPTURE_SESSION_NOT_CLOSED", "CAPTURE_PROVIDER_WINDOW_NOT_OPEN"}
SAFE_FAILURES = WAIT | {"CAPTURE_PROVIDER_WINDOW_EXPIRED", "COLLECTION_APPROVED_SCOPE_CHANGED",
                        "COLLECTION_OFFICIAL_INPUT_CHANGED", "COLLECTION_SECOND_HTTP_REQUEST_FORBIDDEN",
                        "COLLECTION_ORIGINAL_TRANSPORT_SCOPE_MISMATCH", "COLLECTION_NATIVE_COMPLETION_MISMATCH",
                        "PROVIDER_HTTP_OR_PAYLOAD_LIMIT", "MISSING_LICENSED_KEY", "LICENSED_KEY_PERMISSIONS",
                        "CLOSE_BATCH_RESPONSE_FIELDS_MISMATCH", "CLOSE_BATCH_RESPONSE_ROW_INVALID",
                        "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH", "CLOSE_BATCH_VENDOR_REVISION_DATE_INVALID",
                        "CLOSE_BATCH_PRICE_INVALID"}


def approved_scope(session, scope_path, scope_sha, controller, observed, *, control):
    plan = intake.preflight.plan(session)
    day = session.isoformat()
    expected_controller = CLOSE.CONTROL if control else intake.CONTROLLER
    need(controller == expected_controller, "COLLECTION_EXPLICIT_CONTROLLER_REQUIRED")
    raw, binding = intake.bytes_with_ref(scope_path)
    need(binding["sha256"] == scope_sha, "COLLECTION_APPROVED_SCOPE_SHA_MISMATCH")
    scope = json.loads(raw)
    need(scope["status"] == (CLOSE.CONTROL if control else intake.SCOPE) and scope["controller_chat"] == controller
         and isinstance(scope["controller_native_evidence_ref"], str) and scope["controller_native_evidence_ref"].strip()
         and scope["date"] == day and scope["declared_use"] == "licensed_existing_valuation_only"
         and scope["symbols"] == list(NATIVE.SYMBOLS)
         and type(scope["approved_request_count"]) is int and scope["approved_request_count"] == 1
         and scope["additional_fee_authorized"] is False
         and scope["production_registration_authorized_by_this_wrapper"] is False,
         "COLLECTION_EXACT_DATED_CONTROLLER_SCOPE_REQUIRED")
    schedule = scope["schedule"]
    attempt = Path(schedule["attempt"])
    need(attempt.is_absolute() and attempt.resolve() == attempt and attempt.parent.is_dir()
         and scope_path != attempt and not scope_path.is_relative_to(attempt),
         "COLLECTION_EXACT_NEW_ATTEMPT_PATH_REQUIRED")
    if control:
        need(scope_path.is_relative_to(HERE) and attempt.is_relative_to(HERE), "COLLECTION_PRIVATE_CONTROL_PATH_REQUIRED")
    else:
        need(not scope_path.is_relative_to(intake.HERE)
             and attempt == intake.HERE.parent / f"licensed-close-{day}", "COLLECTION_EXACT_NEW_ATTEMPT_PATH_REQUIRED")
        registry = CLOSE.authority()
        need(all(day > prior_day for batch in registry["batches"].values() if batch["scope"] == CLOSE.ACTUAL
                 for prior_day in batch["dates"]), "COLLECTION_OLD_OR_ALREADY_CATALOGED_SESSION")
    need(schedule["session"] == day and schedule["calendar_version"] == plan["calendar_version"]
         and stamp(schedule["official_close_at"]) == stamp(plan["official_close_utc"])
         and type(schedule["next_http_requests_max"]) is int and schedule["next_http_requests_max"] == 1
         and schedule.get("first_actual_empty") is None,
         "COLLECTION_OFFICIAL_DATED_SCHEDULE_MISMATCH")
    close, opened, deadline = map(stamp, (schedule["official_close_at"], schedule["not_before"], schedule["deadline"]))
    need(stamp(scope["at"]) <= observed and stamp(scope["at"]) < deadline and close < opened < deadline,
         "COLLECTION_APPROVAL_OR_WINDOW_CLOCK_INVALID")
    return plan, binding, attempt, {field: schedule[field] for field in SCHEDULE_FIELDS}


def review(session, scope_path, scope_sha, controller):
    observed = NATIVE.utc()
    plan, scope, attempt, schedule = approved_scope(session, scope_path, scope_sha, controller, observed, control=False)
    assessment = "ALREADY_RESERVED" if attempt.exists() else "WINDOW_REVIEW_REQUIRED"
    if not attempt.exists():
        try:
            intake.preflight.check_window(plan, schedule["not_before"], schedule["deadline"], observed)
            assessment = "DECLARED_WINDOW_ELIGIBLE_FOR_CONTROLLER"
        except ValueError as error:
            assessment = str(error)
    return {"status": assessment, "attempt": str(attempt), "scope": scope, "schedule": schedule, "network_requests": 0}


class ControlText(StringIO):
    def fileno(self):
        return -1


def collect(session, scope_path, scope_sha, controller, *, emulator=None):
    control = emulator is not None
    clock = emulator.clock if control else NATIVE.utc
    observed = clock()
    plan, sealed, attempt, schedule = approved_scope(session, scope_path, scope_sha, controller, observed, control=control)

    def check_window(when):
        intake.preflight.check_window(plan, schedule["not_before"], schedule["deadline"], when)

    def same_approval():
        need(intake.bytes_with_ref(scope_path)[1] == sealed, "COLLECTION_APPROVED_SCOPE_CHANGED")

    check_window(observed)
    need(not attempt.exists(), "COLLECTION_ATTEMPT_ALREADY_RESERVED")
    attempt.mkdir(mode=0o700)
    sent = None
    try:
        NATIVE.document(attempt / "START.json", schedule | {"pid": os.getpid(), "observed_at": observed.isoformat(),
                        "license": plan["entitlement_reference"], "http_requests_started": 0,
                        "controller_scope": sealed, "isolated_control": control})
        confirmed = approved_scope(session, scope_path, scope_sha, controller, clock(), control=control)
        need(confirmed == (plan, sealed, attempt, schedule), "COLLECTION_OFFICIAL_INPUT_CHANGED")
        claim_at = clock()
        check_window(claim_at)
        NATIVE.document(attempt / "REQUEST_CLAIM.json", {"at": claim_at.isoformat(), "request_limit": 1,
                        "source": CLAIM_SOURCE, "controller_scope": sealed, "isolated_control": control})

        worker = intake.load("original_single_request_worker", Path(NATIVE.__file__))
        transport = emulator.connection if control else worker.HTTPSConnection
        worker.SESSION = session.isoformat()
        worker.checked_rows = partial(NATIVE.checked_rows, session=worker.SESSION)
        worker.utc = clock
        if control:
            # Supply the native credential branch with an in-memory stand-in. No credential file is opened.
            worker.os = SimpleNamespace(O_RDONLY=0, O_NOFOLLOW=0, open=lambda *args: -1,
                                        fdopen=lambda *args: ControlText("ISOLATED_CONTROL_WITHOUT_ACCESS"),
                                        fstat=lambda _: SimpleNamespace(st_uid=os.getuid(), st_mode=0o600),
                                        getuid=os.getuid)
            worker.write = NATIVE.write

        def connect(host, *, timeout):
            need(host == NATIVE.HOST and timeout == 25, "COLLECTION_ORIGINAL_TRANSPORT_SCOPE_MISMATCH")
            connection = transport(host, timeout=timeout)
            original_request = connection.request

            def request(*args, **kwargs):
                nonlocal sent
                need(sent is None, "COLLECTION_SECOND_HTTP_REQUEST_FORBIDDEN")
                same_approval()
                observed_send = clock()
                check_window(observed_send)
                sent = observed_send
                return original_request(*args, **kwargs)

            connection.request = request
            return connection

        def document(path, data):
            if path.name == "PROPOSED_GRANT.json":
                return  # Original dated intake prepares proposals independently from the four source files.
            if path.name == "RECEIPT.json":
                received = stamp(data["response_received_at"])
                check_window(received)
                need(sent is not None and claim_at <= sent <= received, "COLLECTION_NATIVE_COMPLETION_MISMATCH")
                data = data | {"request_started_at": sent.isoformat(), "controller_scope_sha256": sealed["sha256"]}
                if control:
                    data |= {"mode": CLOSE.CONTROL, "receipt_kind": CLOSE.CONTROL}
            NATIVE.document(path, data)

        worker.HTTPSConnection = connect
        worker.document = document
        exit_code = worker.capture(attempt, schedule["calendar_version"], stamp(schedule["official_close_at"]))
        receipt = NATIVE.reference(attempt / "RECEIPT.json")
        return exit_code, {"status": "ORIGINAL_RESPONSE_SEALED" if exit_code == 0 else "ORIGINAL_RESPONSE_INCOMPLETE",
                           "isolated_control": control, "request_calls": int(sent is not None), "receipt": receipt}
    except (HTTPException, UnicodeError, OSError, ValueError, TypeError) as error:
        # Error text from the HTTP or key libraries can carry the credential-bearing request URL.
        reason = str(error) if isinstance(error, ValueError) and str(error) in SAFE_FAILURES else type(error).__name__
        result = {"status": "CAPTURE_FAILED", "reason": reason, "observed_at": clock().isoformat(),
                  "isolated_control": control, "request_calls": int(sent is not None)}
        NATIVE.document(attempt / "FAILURE.json", result)
        return 2, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("review", "collect"))
    parser.add_argument("--session", type=date.fromisoformat, required=True)
    parser.add_argument("--scope", type=Path, required=True)
    parser.add_argument("--scope-sha256", required=True)
    parser.add_argument("--controller", required=True)
    args = parser.parse_args()
    source = (args.session, args.scope, args.scope_sha256, args.controller)
    try:
        code, result = (0, review(*source)) if args.operation == "review" else collect(*source)
    except (ValueError, OSError, KeyError, TypeError) as error:
        reason = str(error) if isinstance(error, ValueError) else type(error).__name__
        code, result = (75 if reason in WAIT else 2), {"status": "REJECTED", "reason": reason, "request_calls": 0}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
