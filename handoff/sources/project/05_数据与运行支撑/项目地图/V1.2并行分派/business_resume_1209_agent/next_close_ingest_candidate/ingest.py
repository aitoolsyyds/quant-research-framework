"""Prepare one exact local close observation for the original 05 inspector."""

import argparse
from datetime import date
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent.parent / "portal"


def load(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


preflight = load("close_capture_preflight", HERE.parent / "close_capture_preflight.py")
prepare = load("native_close_prepare", PORTAL / "close_authority_release_candidate/prepare_release.py")
native = preflight.capture
close05 = native.close05
need, stamp = close05.require, close05.instant
CONTROLLER = "REF_REDACTED"
SCOPE = "EXACT_SAME_LICENSE_DATE_INSTRUMENTS_ONE_REQUEST_APPROVED_BY_ORIGINAL_CONTROLLER"
LEGACY_SCOPE = "EXACT_SAME_LICENSE_DATE_INSTRUMENTS_ONE_DELAYED_REQUEST_APPROVED_BY_ORIGINAL_CONTROLLER"
FILES = ("START.json", "REQUEST_CLAIM.json", "RECEIPT.json", "licensed_prices_private.csv")


def local_file(path):
    need(path.is_absolute() and path.resolve() == path and path.is_relative_to(native.PROJECT)
         and path.is_file() and path.stat().st_nlink == 1, "INTAKE_ORIGINAL_PROJECT_FILE_REQUIRED")
    return path


def bytes_with_ref(path):
    body = local_file(path).read_bytes()
    return body, {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def validate(session, attempt, scope_path, scope_sha, receipt_sha, *, control=False):
    day = session.isoformat()
    plan = preflight.plan(session)
    close_at = stamp(plan["official_close_utc"])
    if control:
        need(attempt.is_relative_to(HERE) and scope_path.is_relative_to(HERE), "INTAKE_CONTROL_DIRECTORY_REQUIRED")
    else:
        need(not attempt.is_relative_to(HERE) and not scope_path.is_relative_to(HERE), "INTAKE_ISOLATED_INPUT_FORBIDDEN")
    scope_raw, scope_ref = bytes_with_ref(scope_path)
    need(scope_sha == scope_ref["sha256"], "INTAKE_CONTROLLER_SCOPE_HASH_MISMATCH")
    scope = json.loads(scope_raw)
    scope_status = (close05.CONTROL,) if control else (SCOPE, LEGACY_SCOPE)
    controller = close05.CONTROL if control else CONTROLLER
    need(scope["status"] in scope_status and scope["controller_chat"] == controller
         and scope["declared_use"] == "licensed_existing_valuation_only"
         and type(scope["approved_request_count"]) is int and scope["approved_request_count"] == 1
         and scope["additional_fee_authorized"] is False
         and scope["production_registration_authorized_by_this_wrapper"] is False
         and scope["symbols"] == list(native.SYMBOLS), "INTAKE_EXACT_CONTROLLER_SCOPE_REQUIRED")
    need(scope["date"] == day, "INTAKE_SCOPE_SESSION_MISMATCH")

    schedule = scope["schedule"]
    need(schedule["attempt"] == str(attempt) and schedule["session"] == day
         and schedule["calendar_version"] == plan["calendar_version"]
         and stamp(schedule["official_close_at"]) == close_at
         and type(schedule["next_http_requests_max"]) is int
         and schedule["next_http_requests_max"] == 1, "INTAKE_ORIGINAL_SCHEDULE_SCOPE_MISMATCH")
    now = native.utc()
    need(now >= close_at, "INTAKE_SESSION_NOT_CLOSED")
    start_at, deadline = map(stamp, (schedule["not_before"], schedule["deadline"]))
    need(close_at < start_at < deadline, "INTAKE_REQUEST_WINDOW_INVALID")

    start_file, claim_file, receipt_file, payload_file = (attempt / name for name in FILES)
    start_raw, start_ref = bytes_with_ref(start_file)
    claim_raw, claim_ref = bytes_with_ref(claim_file)
    receipt_raw, receipt_ref = bytes_with_ref(receipt_file)
    need(receipt_sha == receipt_ref["sha256"], "INTAKE_ORIGINAL_RECEIPT_HASH_MISMATCH")
    start, claim, receipt = map(json.loads, (start_raw, claim_raw, receipt_raw))
    pinned = ("session", "calendar_version", "official_close_at", "not_before", "deadline", "next_http_requests_max")
    need(all(start[key] == schedule[key] for key in pinned)
         and start["license"] == plan["entitlement_reference"]
         and type(start["pid"]) is int and start["pid"] > 0
         and type(start["http_requests_started"]) is int and start["http_requests_started"] == 0
         and schedule.get("first_actual_empty") == start.get("first_actual_empty") == claim.get("first_actual_empty"),
         "INTAKE_ORIGINAL_START_MISMATCH")
    need(claim["source"] == "CLAIMED_BEFORE_ORIGINAL_HTTP_CALL"
         and type(claim["request_limit"]) is int and claim["request_limit"] == 1,
         "INTAKE_ORIGINAL_REQUEST_CLAIM_MISMATCH")
    claimed, requested, received = map(stamp, (claim["at"], receipt["request_started_at"],
                                              receipt["response_received_at"]))
    need(stamp(scope["at"]) <= stamp(start["observed_at"]) <= claimed
         and start_at <= claimed <= requested <= received < deadline and received <= now,
         "INTAKE_ORIGINAL_RECEIPT_OUTSIDE_WINDOW")

    params = {"ticker": ",".join(native.SYMBOLS), "from": day, "to": day, "fields": ",".join(close05.FIELDS),
              "limit": "2", "format": "csv", "sort": "date.asc"}
    expected_mode = close05.CONTROL if control else "already_licensed_read_only_receipt_probe"
    need(receipt["mode"] == expected_mode and receipt.get("receipt_kind") == (close05.CONTROL if control else None)
         and receipt["status"] == "RECEIVED_FULL_PROBE" and receipt["http_status"] == 200
         and type(receipt["http_requests"]) is int and receipt["http_requests"] == 1
         and receipt["provider"] == plan["provider"]
         and receipt["entitlement_reference"] == plan["entitlement_reference"]["path"]
         and receipt["endpoint_without_parameters"] == plan["endpoint_without_parameters"]
         and receipt["parameters_without_credential"] == params
         and receipt["close_observation_basis"] == "provider_daily_EOD_stock_SPLIT_adjusted_close"
         and receipt["provider_first_published_at"] is None
         and receipt["authorized_current_portfolio_run_registered"] is False
         and receipt["operational_close_report_registered"] is False, "INTAKE_ORIGINAL_RECEIPT_SCOPE_MISMATCH")

    payload, payload_ref = bytes_with_ref(payload_file)
    need(payload_ref["sha256"] == receipt["response_sha256"]
         and payload_ref["bytes"] == receipt["response_byte_count"] <= native.CAPTURE_LIMIT,
         "INTAKE_ORIGINAL_RESPONSE_HASH_OR_SIZE_MISMATCH")
    present, missing, updates = native.checked_rows(payload, received, session=day)
    need(not missing and receipt["missing_instruments_with_dates"] == []
         and len(present) == receipt["rows_received"] == receipt["expected_rows"] == len(native.SYMBOLS)
         and receipt["present_instruments_with_dates"] == sorted([symbol, day] for symbol in native.SYMBOLS)
         and updates == receipt["last_updated_values"], "INTAKE_ORIGINAL_RECEIPT_COVERAGE_MISMATCH")
    sources = {"controller_scope": scope_ref, "start": start_ref, "request_claim": claim_ref,
               "receipt": receipt_ref, "payload": payload_ref}
    batch_spec = {"scope": close05.CONTROL if control else close05.ACTUAL, "receipt": receipt_ref,
                  "payload": payload_ref, "dates": [day], "tickers": list(native.SYMBOLS),
                  "corrections": {}, "calendar_version": plan["calendar_version"]}
    need(all(bytes_with_ref(Path(ref["path"]))[1] == ref for ref in sources.values()), "INTAKE_ORIGINAL_INPUT_DRIFT")
    return batch_spec, sources, now.isoformat()


def fulfill(args):
    batch_spec, sources, cutoff = validate(args.session, args.attempt, args.scope, args.scope_sha256,
                                          args.receipt_sha256, control=args.control)
    current = close05.authority()["batches"]
    if args.operation == "compare-existing":
        need(not args.control and current.get(args.batch_id) == batch_spec, "INTAKE_CANONICAL_BATCH_MISMATCH")
        rc, proof = prepare.inspect(prepare.MODULE, args.batch_id, cutoff)
        need(rc == 0 and proof["source_receipt_sha256"] == sources["receipt"]["sha256"]
             and proof["response_sha256"] == sources["payload"]["sha256"], "INTAKE_CANONICAL_INSPECT_REFUSED")
        return {"status": "EXISTING_ORIGINAL_05_BATCH_MATCHED", "inputs": sources, "native_inspect_exit": rc,
                "native_inspect": proof, "formal_database_write": False}

    day = args.session.isoformat()
    if not args.control:
        need(all(day > prior_day for spec in current.values() if spec["scope"] == close05.ACTUAL
                 for prior_day in spec["dates"]), "INTAKE_OLD_OR_ALREADY_CATALOGED_SESSION")
    prefix = "control-close" if args.control else "sharadar-close"
    batch_id = f"{prefix}-{args.session:%Y%m%d}-{sources['receipt']['sha256'][:16]}"
    out = HERE / args.run
    out.mkdir(mode=0o700)
    grant = out / "PROPOSED_GRANT.json"
    native.document(grant, {"batches": {batch_id: batch_spec}})
    old_location = prepare.HERE
    try:
        # The original inspector and original module/catalog pair stay bound to their existing paths.
        prepare.HERE = out
        proposal = prepare.prepare(grant, batch_id, cutoff, args.control)
    finally:
        prepare.HERE = old_location
    need(all(bytes_with_ref(Path(ref["path"]))[1] == ref for ref in sources.values()), "INTAKE_ORIGINAL_INPUT_DRIFT")
    result = {"status": "ISOLATED_CONTROL_ONLY" if args.control else "LOCAL_05_PROPOSAL_READY_FOR_REVIEW",
              "session": day, "batch_id": batch_id, "as_of": cutoff, "inputs": sources,
              "proposed_grant": prepare.reference(grant), "original_05_proposal_result": proposal,
              "publication": False, "formal_database_write": False, "operator_grant_created": False}
    native.document(out / "RESULT.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "compare-existing"))
    parser.add_argument("--session", required=True, type=date.fromisoformat)
    parser.add_argument("--attempt", required=True, type=Path)
    parser.add_argument("--scope", required=True, type=Path)
    parser.add_argument("--scope-sha256", required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--run")
    parser.add_argument("--batch-id")
    parser.add_argument("--control", action="store_true")
    args = parser.parse_args()
    if args.operation == "prepare":
        if args.batch_id or not args.run or not re.fullmatch(r"run-[A-Za-z0-9][A-Za-z0-9._-]*", args.run):
            parser.error("Prepare requires a new --run run-NAME")
    elif args.run or args.control or not args.batch_id:
        parser.error("Compare-existing requires --batch-id and actual inputs")
    try:
        result = fulfill(args)
    except (ValueError, KeyError, OSError, TypeError) as error:
        reason = str(error)
        if isinstance(error, FileNotFoundError):
            reason = "INTAKE_ORIGINAL_FILE_MISSING"
        print(json.dumps({"status": "rejected", "reason": reason, "formal_database_write": False}))
        return 75 if reason == "INTAKE_SESSION_NOT_CLOSED" else 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
