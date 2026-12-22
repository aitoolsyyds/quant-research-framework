"""Exercise the local-only intake preflight with real calendar and authority."""

from datetime import date, datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import close_capture_preflight as preflight

DAY = date(2026, 12, 9)


def invoke(*args, expected_exit=0):
    command = [sys.executable, "-B", *map(str, args)]
    completed = subprocess.run(command, capture_output=True, text=True, check=False)
    assert completed.returncode == expected_exit and not completed.stderr, completed
    return {"argv": command, "body": json.loads(completed.stdout), "exit": completed.returncode}


def rejected(operation, reason):
    try:
        operation()
    except ValueError as error:
        assert str(error) == reason, error
        return {"status": "rejected", "reason": reason}
    raise AssertionError(f"Expected {reason}")


def utc(time):
    return datetime.fromisoformat(f"2026-12-09T{time}+00:00")


def main():
    parser = HERE / "close_capture_preflight.py"
    original = invoke(preflight.ORIGINAL, "status")
    december_8 = invoke(parser, "plan", "--session", "2026-12-08")
    assert original["body"]["official_close_at"] == december_8["body"]["official_close_utc"]
    december_9 = invoke(parser, "plan", "--session", DAY)
    assert december_9["body"]["expected_ticker_rows"] == [["MSFT", str(DAY)], ["WMT", str(DAY)]]
    assert december_9["body"]["official_close_utc"] == "2026-12-09T21:00:00+00:00"
    holiday = invoke(parser, "plan", "--session", "2026-12-25", expected_exit=2)
    assert holiday["body"]["reason"] == "CAPTURE_TRADING_SESSION_NOT_COVERED"
    missing_window = invoke(parser, "check-window", "--session", DAY, expected_exit=2)
    assert missing_window["body"]["reason"] == "CAPTURE_PROVIDER_WINDOW_REQUIRED"
    namespace = preflight.capture.close05
    with patch.object(preflight.capture, "HTTPSConnection", side_effect=AssertionError("network prohibited")):
        scope = preflight.plan(DAY)
        with patch.object(namespace, "LICENSE", HERE / "missing_entitlement.md"):
            missing_license = rejected(lambda: preflight.plan(DAY), "CAPTURE_LOCAL_ENTITLEMENT_REFERENCE_MISSING")
        with patch.object(namespace, "LICENSE_SHA", "0" * 64):
            invalid_license = rejected(lambda: preflight.plan(DAY), "CLOSE_BATCH_LICENSE_SHA_MISMATCH")
        start, deadline = "2026-12-09T22:45:00Z", "2026-12-09T23:00:00Z"
        invalid = rejected(lambda: preflight.check_window(scope, "2026-12-09T21:00:00Z", deadline, utc("21:00:00")),
                           "CAPTURE_PROVIDER_WINDOW_INVALID")
        before_close = rejected(lambda: preflight.check_window(scope, start, deadline, utc("20:59:59.999999")),
                                "CAPTURE_SESSION_NOT_CLOSED")
        before_window = rejected(lambda: preflight.check_window(scope, start, deadline, utc("22:44:59.999999")),
                                 "CAPTURE_PROVIDER_WINDOW_NOT_OPEN")
        eligible = preflight.check_window(scope, start, deadline, utc("22:45:00"))
        assert eligible["status"] == "DECLARED_WINDOW_ELIGIBLE_FOR_REVIEW"
        assert eligible["live_subscription_or_request_authorization_verified"] is False
        expired = rejected(lambda: preflight.check_window(scope, start, deadline, utc("23:00:00")),
                           "CAPTURE_PROVIDER_WINDOW_EXPIRED")
    print(json.dumps({
        "status": "EXACT_DATE_PROVIDER_SCOPE_VERIFIED_IN_READ_ONLY_PREFLIGHT",
        "at": datetime.now(timezone.utc).isoformat(),
        "old_native_status": original, "old_date_plan": december_8, "next_date_plan": december_9,
        "holiday": holiday, "missing_window": missing_window, "missing_license": missing_license,
        "invalid_license": invalid_license, "invalid_window": invalid,
        "preclose": before_close, "before_window": before_window, "at_window_start": eligible,
        "at_deadline": expired, "window_fixture_not_actual_provider_schedule": True,
        "preflight_sha256": sha256(parser.read_bytes()).hexdigest(), "provider_network_requests": 0,
        "approval_or_registration_changes": 0,
    }, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
