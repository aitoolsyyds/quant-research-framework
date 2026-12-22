"""Build as-of market-session and weekly views from a sealed 04 Portal database."""
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from history import PortalHistory
from performance import document, instant, money, percent, require, timestamp


NOTICE_KINDS = {"session_ready", "session_late", "weekly_ready", "weekly_late", "correction"}
CHANNEL = "portal_local_inbox"


def calendar_week(calendar, week, market, scope, as_of):
    monday = date.fromisoformat(week)
    require(monday.weekday() == 0, "WEEK_MUST_START_ON_MONDAY")
    require(calendar["scope"] == scope and calendar["market_timezone"] == market.key
            and calendar.get("calendar_id") and instant(calendar["available_at"]) <= as_of,
            "CALENDAR_NOT_AVAILABLE_OR_INCOMPATIBLE")
    source = calendar["weeks"][week]
    require(source["complete"] is True and source["sessions"], "CALENDAR_WEEK_NOT_COMPLETE")
    sessions, previous = [], None
    for item in source["sessions"]:
        session_date = date.fromisoformat(item["session_date"])
        opening, close = instant(item["open_at"]), instant(item["close_at"])
        require(0 <= (session_date - monday).days < 7 and (previous is None or previous < session_date)
                and opening < close and opening.astimezone(market).date() == close.astimezone(market).date() == session_date,
                "CALENDAR_SESSION_INVALID")
        sessions.append((item["session_date"], opening, close))
        previous = session_date
    return sessions


def source_snapshot(store, run_id, as_of):
    with store.transaction() as db:
        run = store.read_record(db, "run", run_id)
        cfg = store.read_record(db, "config", run["config_id"])
        avail = store.read_owner(db, "config", run["account_id"])
        active = store.effective_at(avail, run["strategy_id"], instant(run["started_at"]))
        require(active == cfg and document(cfg)[1] == run["config_sha256"] and cfg["status"] == "effective",
                "RUN_EFFECTIVE_CONFIG_MISMATCH")
        publications = [item for item in store.read_owner(db, "publication", run_id)
                        if instant(item["feedback_available_at"]) <= as_of]
        revisions = []
        previous = None
        for publication in sorted(publications, key=lambda item: instant(item["feedback_available_at"])):
            report = store.read_record(db, "report", publication["report_id"])["report"]
            require(publication["supersedes"] == previous and report["report_id"] == publication["report_id"]
                    and report["account_id"] == run["account_id"] and report["currency"] == cfg["currency"]
                    and instant(report["first_input_complete_at"]) <= instant(publication["feedback_available_at"])
                    and instant(publication["last_verified_at"]) <= as_of,
                    "REPORT_AVAILABILITY_OR_SCOPE_MISMATCH")
            previous = publication["report_id"]
            revisions.append((publication, report))
        return run, cfg, revisions


def latest_in_session(points, opening, close):
    selected = None
    for previous, current in zip(points, points[1:]):
        observation = instant(current["at"])
        if opening <= observation <= close:
            selected = (selected[0] if selected else previous), current
    return selected


def day_result(session, grace, as_of, revisions):
    day, opening, close = session
    due = close + grace
    result = {"key": day, "session_open_at": timestamp(opening.isoformat()),
              "session_close_at": timestamp(close.isoformat()), "receipt_due_at": timestamp(due.isoformat())}
    matches = [(publication, latest_in_session(report["valuations"], opening, close))
               for publication, report in revisions] if as_of >= close else []
    match = matches[-1][1] if matches else None
    if match is None:
        status = "pending_close" if as_of < close else "awaiting_receipt" if as_of < due else "receipt_delayed"
        return {**result, "status": status}
    previous, current = match
    first_receipt = next(publication["feedback_available_at"] for publication, valuation in matches if valuation)
    publication = matches[-1][0]
    starting_nav, ending_nav = Decimal(previous["nav"]), Decimal(current["nav"])
    return {**result, "status": "ready", "valuation_kind": "last_settled_valuation_in_session",
            "publication_at": publication["feedback_available_at"], "first_source_receipt_at": first_receipt,
            "receipt_timing": "late" if instant(first_receipt) > due else "within_deadline",
            "report_id": publication["report_id"], "event_upper_seq": current["event_upper_seq"],
            "opening_valuation_at": previous["at"], "valuation_as_of": current["at"],
            "opening_nav": money(starting_nav), "closing_nav": money(ending_nav),
            "net_return_pct": percent(ending_nav / starting_nav - 1),
            "fees": money(Decimal(current["cumulative_fees"]) - Decimal(previous["cumulative_fees"]))}


def week_result(week, days, as_of):
    missing = [day["key"] for day in days if day["status"] != "ready"]
    result = {"key": week, "expected_sessions": len(days), "ready_sessions": len(days) - len(missing),
              "missing_sessions": missing}
    if not days:
        return {**result, "status": "no_applicable_sessions"}
    if instant(days[-1]["session_close_at"]) > as_of:
        return {**result, "status": "pending_close"}
    if missing:
        status = "receipt_delayed" if as_of >= instant(days[-1]["receipt_due_at"]) else "awaiting_receipt"
        return {**result, "status": status}
    if any(left["valuation_as_of"] != right["opening_valuation_at"] or left["closing_nav"] != right["opening_nav"]
           for left, right in zip(days, days[1:])):
        return {**result, "status": "valuation_gap"}
    opening, closing = Decimal(days[0]["opening_nav"]), Decimal(days[-1]["closing_nav"])
    return {**result, "status": "ready", "valuation_kind": "last_settled_valuations",
            "opening_nav": money(opening), "closing_nav": money(closing),
            "fees": money(sum(Decimal(day["fees"]) for day in days)),
            "net_return_pct": percent(closing / opening - 1),
            "valuation_as_of": days[-1]["valuation_as_of"], "report_id": days[-1]["report_id"],
            "event_upper_seq": days[-1]["event_upper_seq"], "publication_at": days[-1]["publication_at"]}


def build_state(source, run_id, policy, calendar, week, at):
    as_of = instant(at)
    header = {"run_id": run_id, "week": week, "as_of": timestamp(at)}
    if not policy or policy["status"] != "effective":
        return {**header, "status": "no_effective_policy", "reason": "POLICY_MISSING_OR_INACTIVE"}
    if not instant(policy["recorded_at"]) <= instant(policy["effective_at"]) <= as_of:
        return {**header, "status": "no_effective_policy", "reason": "POLICY_NOT_YET_EFFECTIVE"}
    require(policy["policy_id"] and policy["channel"] == CHANNEL
            and isinstance(policy["notices"], list) and set(policy["notices"]) <= NOTICE_KINDS,
            "POLICY_NOTIFICATION_CONTRACT_INVALID")
    require(type(policy["receipt_grace_minutes"]) is int and policy["receipt_grace_minutes"] >= 0,
            "POLICY_RECEIPT_GRACE_INVALID")
    market, display = ZoneInfo(policy["market_timezone"]), ZoneInfo(policy["display_timezone"])
    sessions = calendar_week(calendar, week, market, policy["scope"], as_of)
    run, cfg, revisions = source_snapshot(source, run_id, as_of)
    require((run["account_id"], run["strategy_id"], cfg["currency"]) ==
            (policy["account_id"], policy["strategy_id"], policy["currency"]), "RUN_POLICY_SCOPE_MISMATCH")
    require(instant(run["started_at"]) <= as_of, "RUN_NOT_YET_STARTED")
    require(all(report["scope"] == policy["scope"] for _, report in revisions), "REPORT_POLICY_SCOPE_MISMATCH")
    active_at = max(instant(run["started_at"]), instant(policy["effective_at"]))
    applicable = [session for session in sessions if session[2] > active_at]
    grace = timedelta(minutes=policy["receipt_grace_minutes"])
    days = [day_result(session, grace, as_of, revisions) for session in applicable]
    publication = revisions[-1][0] if revisions else None
    feedback = source.feedback(run_id, at) if publication else None
    require(not publication or feedback and feedback["report_id"] == publication["report_id"], "FEEDBACK_SOURCE_CHANGED")
    return {**header, "status": "evaluated", "scope": policy["scope"], "account_id": run["account_id"],
            "strategy_id": run["strategy_id"], "config_id": cfg["config_id"], "config_sha256": run["config_sha256"],
            "policy_id": policy["policy_id"], "policy_sha256": document(policy)[1],
            "calendar_id": calendar["calendar_id"], "calendar_sha256": document(calendar)[1],
            "market_timezone": market.key, "display_timezone": display.key,
            "observed_market_date": as_of.astimezone(market).date().isoformat(),
            "observed_display_date": as_of.astimezone(display).date().isoformat(),
            "report_id": publication["report_id"] if publication else None,
            "last_verified_at": publication["last_verified_at"] if publication else None,
            "feedback": feedback, "sessions": days, "weekly": week_result(week, days, as_of)}
