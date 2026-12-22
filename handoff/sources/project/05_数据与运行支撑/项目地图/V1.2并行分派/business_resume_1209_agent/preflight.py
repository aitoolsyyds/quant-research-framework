"""Read the next XNYS close inputs from the original 05/03/04 modules."""

from datetime import date, datetime, timedelta, timezone
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[2] / "Investment_OS_2.0"
STATE = ENGINE / "local"
CAPTURE = HERE.parent / "portal/dec08_licensed_close_capture/capture.py"
DAY = date(2026, 12, 9)

sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches
from domains.historical_performance import close_observation, close_reports, managed_close, managed_week
from domains.user_config import managed_close as ledger, store
from performance import instant


def pin(path):
    if not path.exists():
        return None
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def check_call(args):
    command = [sys.executable, "-B", *map(str, args)]
    result = subprocess.run(command, cwd=ENGINE, capture_output=True, text=True, check=False)
    if result.stderr:
        raise ValueError(result.stderr)
    return {"argv": command, "exit": result.returncode, "body": json.loads(result.stdout)}


def capture_contract(approved, newest, previous, observed_at):
    original = check_call([CAPTURE, "status"])
    assert original["exit"] == 0 and original["body"]["session"] == previous
    specification = spec_from_file_location("original_capture_parser", CAPTURE)
    parser = module_from_spec(specification)
    specification.loader.exec_module(parser)
    spec = approved["batches"][newest]
    payload = close_batches.checked_ref(spec["payload"], "CLOSE_BATCH_RESPONSE_HASH_MISMATCH")
    receipt = json.loads(close_batches.checked_ref(spec["receipt"], "CLOSE_BATCH_CAPTURE_RECEIPT_HASH_MISMATCH"))
    present, missing, _ = parser.checked_rows(payload, instant(receipt["response_received_at"]), previous)
    assert set(present) == {(symbol, previous) for symbol in approved["allowed_instruments"]} and not missing
    try:
        parser.checked_rows(payload, observed_at, DAY.isoformat())
    except ValueError as error:
        assert str(error) == "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH"
    else:
        raise AssertionError("Previous day payload accepted under the new session")
    header = (",".join(close_batches.FIELDS) + "\n").encode()
    present, missing, _ = parser.checked_rows(header, observed_at, DAY.isoformat())
    assert not present and missing == {(symbol, DAY.isoformat()) for symbol in approved["allowed_instruments"]}
    return {"old_capture_status": original, "validator": pin(CAPTURE), "old_real_payload": spec["payload"],
            "old_rows_accepted_for_exact_session": 2, "old_rows_rejected_for_new_session": True,
            "header_only_still_missing": sorted(missing)}


def main():
    now = datetime.now(timezone.utc)
    cutoff = now.isoformat()
    official_state = [STATE / "policies.sqlite3", STATE / "data_support/quote_batches.sqlite3",
                      STATE / "admitted_history.sqlite3", ledger.REGISTRY, close_batches.AUTHORITY,
                      managed_close.CATALOG]
    before = [pin(path) for path in official_state]
    approved_source = close_batches.authority()
    registry = ledger.registry()
    origin = registry["calendar"]
    calendar, anchor, sessions, holidays = managed_week.covered_week(origin, DAY - timedelta(days=DAY.weekday()))
    day = DAY.isoformat()
    previous = next(item for item in reversed(calendar) if item < day)
    active_version = next(name for name, entry in approved_source["calendar_versions"].items()
                          if entry["calendar_review"] == origin["schedule"] and entry["calendar_authority"] == origin["authority"])
    assert managed_close.verified_calendar(approved_source["calendar_versions"][active_version],
                                           include_previous=True) == calendar
    latest_session = close_batches.read(STATE / "data_support", cutoff, False, day=previous)
    newest, = {row["batch_id"] for row in latest_session["revisions"]}
    previous_marks = close_batches.valuation_marks(STATE / "data_support", day=previous, as_of=cutoff)
    assert set(previous_marks["marks"]) == set(approved_source["allowed_instruments"].values())
    same_day_authorized = [name for name, spec in approved_source["batches"].items()
                           if spec["scope"] == close_batches.ACTUAL and day in spec["dates"]]
    no_quote = check_call(["-m", "domains.data_support.close_batches", "read-session", "--state",
                           STATE / "data_support", "--session", day, "--as-of", cutoff])
    assert no_quote["exit"] == 2 and no_quote["body"]["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
    current = close_observation.current(STATE)
    assert current["date"] == previous and current["last_closed_quotes"]["row_count"] == 2
    today_by_schedule = close_observation.session_receipt(STATE, day, cutoff)
    assert today_by_schedule["quotes"]["status"] == "awaiting_market_close"
    local_day = now.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    assert current["market_session"]["date"] == local_day
    assert current["status"] == "no_approved_run" and current["run_setup"]["configuration_status"] == "missing_effective_usd"
    run_id = "0" * 64
    assert not any(approval["source_scope"] == ledger.CURRENT for approval in registry["runs"].values())
    read_close = check_call(["-m", "domains.user_config.managed_close", "--policy-db", STATE / "policies.sqlite3",
                             "read", "--run-id", run_id, "--session", day, "--closed-at", calendar[day],
                             "--expected-policy-id", "unregistered-read-probe", "--expected-ledger-id", run_id])
    assert read_close["exit"] == 2 and read_close["body"]["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
    report_errors = {}
    for label, reader, report_day, reason in (
        ("day", close_reports.managed_day, DAY, "MANAGED_CLOSE_NOT_REGISTERED"),
        ("week", managed_week.read, DAY - timedelta(days=DAY.weekday()), "MANAGED_WEEK_RUN_NOT_APPROVED"),
    ):
        try:
            reader(STATE, run_id, "combined", report_day, cutoff)
        except close_reports.ReadError as error:
            assert str(error) == reason and error.status == 404
            report_errors[label] = {"status": error.status, "reason": str(error)}
        else:
            raise AssertionError(f"Unexpected {label} for a deliberately unregistered run")
    capture = capture_contract(approved_source, newest, previous, now)
    assert not same_day_authorized and before == [pin(path) for path in official_state]
    print(json.dumps({
        "status": "NEXT_XNYS_CLOSE_AWAITING_MARKET_AND_INDEPENDENT_BUSINESS_INPUTS",
        "checked_at": cutoff, "scope": "read_only_canonical_local_inputs",
        "market": {"session": day, "calendar_version": active_version, "close_utc": calendar[day],
                   "close_aedt": instant(calendar[day]).astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
                   "previous_session": previous, "week_opening_anchor": anchor, "week_sessions": sessions,
                   "week_holidays": holidays},
        "prior_registered_batch": {"batch_id": newest, "security_ids": sorted(previous_marks["marks"]),
                                   "registered_at": current["last_closed_quotes"]["registered_at"]},
        "today_authorized_05_batches": same_day_authorized, "today_05_read": no_quote,
        "current": current, "target_session_read": today_by_schedule, "03_read": read_close, "04_refusals": report_errors,
        "required_policy_fields": store.REQUIRED, "capture": capture, "official_files_read_back": before,
        "business_writes": 0, "network_requests": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
