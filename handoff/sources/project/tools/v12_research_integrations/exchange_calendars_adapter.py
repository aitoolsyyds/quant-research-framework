"""Check official sessions and preview the next daily-close trigger locally."""

from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import distribution

from apscheduler.triggers.date import DateTrigger
import exchange_calendars as xcals

from domains.data_support.calendar_preview import baseline
from domains.historical_performance.data import instant


def scheduler_receipt():
    package = distribution("APScheduler")
    if package.version != "3.11.3" or (package.metadata.get("License") or "").strip() != "MIT":
        raise ValueError("PINNED_SCHEDULER_PACKAGE_MISMATCH")
    licenses = [path for path in package.files or ()
                if path.name.lower().startswith("license") and path.parts[0].endswith(".dist-info")]
    if not licenses:
        raise ValueError("PINNED_SCHEDULER_LICENSE_UNAVAILABLE")
    return {"version": package.version, "license": "MIT",
            "license_sha256": sha256(package.locate_file(licenses[0]).read_bytes()).hexdigest()}


def preview(_project, request):
    source = baseline()
    sessions = source.pop("sessions")
    calendar = xcals.get_calendar(source["market"])
    generated = {
        date.date().isoformat(): calendar.session_close(date).to_pydatetime()
        for date in calendar.sessions_in_range(source["start"], source["end"])
    }
    expected = {day: instant(at) for day, at in sessions.items()}
    if expected != generated:
        raise ValueError("CALENDAR_PACKAGE_OFFICIAL_MISMATCH")
    cutoff = instant(request["as_of"]) if "as_of" in request else datetime.now(timezone.utc)
    future = next(((day, at) for day, at in expected.items() if at > cutoff), None)
    next_session = None
    if future is not None:
        day, at = future
        trigger = DateTrigger(run_date=at, timezone=timezone.utc)
        next_session = {"session_date": day, "earliest_check_at": trigger.get_next_fire_time(None, cutoff).isoformat()}
    return {**source, "confirmed_sessions": len(expected), "as_of": cutoff.isoformat(),
            "scheduler": scheduler_receipt(), "next_session": next_session,
            "mode": "preview_only", "job_started": False}
