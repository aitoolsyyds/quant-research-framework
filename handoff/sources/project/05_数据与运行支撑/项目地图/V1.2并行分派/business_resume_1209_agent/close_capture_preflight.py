"""Validate the original close collection scope for one trading date, without collecting."""

import argparse
from datetime import date, datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from zoneinfo import ZoneInfo

ORIGINAL = Path(__file__).resolve().parent.parent / "portal/dec08_licensed_close_capture/capture.py"
SPEC = spec_from_file_location("original_licensed_close_capture", ORIGINAL)
capture = module_from_spec(SPEC)
SPEC.loader.exec_module(capture)


def plan(session):
    market = capture.close05
    market.require(market.LICENSE.is_file(), "CAPTURE_LOCAL_ENTITLEMENT_REFERENCE_MISSING")
    market.checked_bytes(market.LICENSE, market.LICENSE_SHA, "CLOSE_BATCH_LICENSE_SHA_MISMATCH")
    version, old_close = capture.validated_authority()
    authority = market.authority()
    calendar = capture.managed_close.verified_calendar(authority["calendar_versions"][version])
    day = session.isoformat()
    market.require(day in calendar, "CAPTURE_TRADING_SESSION_NOT_COVERED")
    market.require(market.instant(calendar[capture.SESSION]) == old_close, "CAPTURE_HISTORICAL_ANCHOR_CHANGED")
    market.verified_identity(authority["allowed_instruments"])
    close = market.instant(calendar[day])
    return {
        "session": day,
        "calendar_version": version,
        "official_close_utc": close.isoformat(),
        "official_close_aedt": close.astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
        "source": authority["source_id"],
        "provider": authority["provider"],
        "entitlement_reference": capture.reference(market.LICENSE),
        "endpoint_without_parameters": f"https://{capture.HOST}{capture.ENDPOINT}",
        "expected_source_fields": market.FIELDS,
        "expected_ticker_rows": [[symbol, day] for symbol in capture.SYMBOLS],
        "normalized_usage": authority["valuation_basis"],
        "expected_instruments": authority["allowed_instruments"],
        "provider_first_publication_known": False,
        "live_subscription_or_request_authorization_verified": False,
        "network_requests": 0,
    }


def check_window(scope, start, deadline, observed):
    market = capture.close05
    market.require(bool(start and deadline), "CAPTURE_PROVIDER_WINDOW_REQUIRED")
    earliest, latest = market.instant(start), market.instant(deadline)
    close = market.instant(scope["official_close_utc"])
    market.require(close < earliest < latest, "CAPTURE_PROVIDER_WINDOW_INVALID")
    market.require(observed >= close, "CAPTURE_SESSION_NOT_CLOSED")
    market.require(observed >= earliest, "CAPTURE_PROVIDER_WINDOW_NOT_OPEN")
    market.require(observed < latest, "CAPTURE_PROVIDER_WINDOW_EXPIRED")
    return {
        **scope,
        "request_not_before": earliest.isoformat(),
        "request_deadline_exclusive": latest.isoformat(),
        "scope": "local_plan_only",
        "status": "DECLARED_WINDOW_ELIGIBLE_FOR_REVIEW",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("plan", "check-window"))
    parser.add_argument("--session", type=date.fromisoformat, required=True)
    parser.add_argument("--request-not-before")
    parser.add_argument("--request-deadline")
    args = parser.parse_args()
    try:
        binding = plan(args.session)
        if args.operation == "plan":
            binding.update(status="SOURCE_AND_CALENDAR_PREFLIGHT", provider_window_bound=False)
        else:
            binding = check_window(binding, args.request_not_before, args.request_deadline, datetime.now(timezone.utc))
    except (ValueError, KeyError, OSError, TypeError) as error:
        reason = str(error) if isinstance(error, ValueError) else type(error).__name__
        print(json.dumps({"status": "rejected", "reason": reason, "network_requests": 0}))
        return 75 if reason in {"CAPTURE_SESSION_NOT_CLOSED", "CAPTURE_PROVIDER_WINDOW_NOT_OPEN"} else 2
    print(json.dumps(binding, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
