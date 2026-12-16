"""Derive a read-only week from one approved run's visible native daily versions."""
from datetime import timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from domains.user_config import managed_close as native
from performance import build_report, document, instant, require

from . import admitted, managed_batch_close as batch, managed_close as reports
from .close_reports import METRICS, ReadError


def covered_week(origin, monday):
    authority = native.reference(origin["authority"])
    calendar = native.sessions(origin, include_previous=True)
    weekdays = [(monday + timedelta(days=i)).isoformat() for i in range(5)]
    if not (authority["start"] <= weekdays[0] <= weekdays[-1] <= authority["end"]):
        raise ReadError("MANAGED_WEEK_CALENDAR_NOT_COVERED", 404)
    holidays = {day: authority["holidays"][day] for day in weekdays if day in authority["holidays"]}
    sessions = [day for day in weekdays if day not in holidays]
    require(sessions and [day for day in weekdays if day in calendar] == sessions,
            "MANAGED_WEEK_CALENDAR_SESSION_MISMATCH")
    prior = monday - timedelta(days=1)
    while prior.weekday() >= 5 or prior.isoformat() in authority["holidays"]:
        prior -= timedelta(days=1)
    anchor = prior.isoformat() if prior.isoformat() >= authority["start"] else authority["previous_session"]
    if anchor not in calendar:
        raise ReadError("MANAGED_WEEK_OPENING_SESSION_NOT_COVERED", 404)
    tz = ZoneInfo(authority["timezone"])
    info = []
    for day in sessions:
        local = instant(calendar[day]).astimezone(tz)
        early = authority["early_closes"].get(day)
        require(local.date().isoformat() == day and local.strftime("%H:%M") == (early or authority["normal_close"]),
                "MANAGED_WEEK_CALENDAR_CLOSE_MISMATCH")
        info.append({"date": day, "close_at": calendar[day], "close_type": "early" if early else "regular"})
    return calendar, anchor, info, [{"date": day, "reason": reason} for day, reason in holidays.items()]


def cut_identity(row):
    """Exact NAV inputs, excluding the clock when the same mark became usable."""
    positions = {(leg["instrument_id"], Decimal(leg["quantity"]), leg["mark"]["as_of"],
                  Decimal(leg["mark"]["price"])) for leg in row["positions"]}
    return row["as_of"], row["event_upper_seq"], Decimal(row["cash"]), Decimal(row["fees_to_date"]), positions


def select_daily_rows(archive, run, strategy, dates, reported):
    with archive.transaction() as db:
        history = {day: archive.read_owner(db, reports.KIND, reports.key(run, day)) for day in dates}
        if any(row["strategy"] != strategy for records in history.values() for row in records):
            raise ReadError("MANAGED_WEEK_STRATEGY_MISMATCH", 404)
        return {day: reports.selected_daily(archive, db, records, strategy, reported)
                for day, records in history.items() if records}


def read(state, run, strategy, monday, reported):
    archive = admitted.PortalHistory(admitted.history_path(state))
    if instant(reported) > instant(archive.now()):
        raise ReadError("MANAGED_WEEK_QUERY_FUTURE", 400)
    registry = native.registry()
    approval = registry["runs"].get(run)
    if approval is None:
        raise ReadError("MANAGED_WEEK_RUN_NOT_APPROVED", 404)
    isolated = approval["source_scope"] == native.CONTROL
    require(approval["source_scope"] == native.CURRENT or (isolated and batch.isolated_folder(state)),
            "MANAGED_WEEK_RUN_SCOPE_MISMATCH")
    origin = registry["calendar"]
    calendar, anchor, sessions, holidays = covered_week(origin, monday)
    market_days = [session["date"] for session in sessions]
    baseline_day = approval["opening_baseline"]["session_date"]
    days = [day for day in market_days if day > baseline_day]
    if days and days != market_days:
        anchor = baseline_day
    policy_store = native.replay.shared_store(state / "policies.sqlite3")
    with policy_store.transaction() as db:
        config, _, chain, receipts = native.context(policy_store, db, run, approval["policy_id"], approval, calendar)
    if config["strategy_id"] != strategy:
        raise ReadError("MANAGED_WEEK_STRATEGY_MISMATCH", 404)
    scope = batch.CONTROL if isolated else reports.CURRENT
    common = {"schema": "04.managed-week-read.v1", "strategy": strategy, "period": "week",
              "date": monday.isoformat(), "week": monday.isoformat(), "reported_at": reported}
    selected = {}
    if days and archive.path.is_file():
        selected = select_daily_rows(archive, run, strategy, [anchor, *days], reported)
    pending = []
    for session in sessions:
        day = session["date"]
        if day <= baseline_day:
            session["status"] = "before_run_started"
            continue
        visible = bool(selected.get(day, (None, None))[0])
        if not visible:
            pending.append(day)
        session["status"] = "daily_report_visible" if visible else (
            "awaiting_market_close" if instant(reported) < instant(session["close_at"]) else "daily_report_not_visible")
    summary = {"scope": scope, "source_run_id": run, "opening_session": anchor if days else None,
               "sessions": sessions, "holidays": holidays}
    if days != market_days:
        summary["coverage"] = {"included_sessions": days,
                               "before_run_sessions": [day for day in market_days if day <= baseline_day]}
    if not days:
        return {**common, "status": "outside_run_coverage", "phase": "uncovered",
                "reason": "managed_week_before_run", "missing_sessions": [], "metrics": None,
                "managed_week": summary}
    if pending:
        return {**common, "status": "not_yet_reported", "phase": "pending",
                "reason": "one_or_more_managed_daily_reports_not_visible", "missing_sessions": pending,
                "metrics": None, "managed_week": summary}

    opening_visible = bool(selected.get(anchor, (None, None))[0])
    used_days = ([anchor] if opening_visible else []) + days
    verified = {}
    for day in used_days:
        row, source = selected[day]
        require(source.get("kind") == batch.SOURCE_KIND and row["scope"] == scope
                and row["source_run_id"] == run and row["strategy_id"] == strategy
                and row["account_id"] == config["account_id"] and row["policy_id"] == approval["policy_id"]
                and row["policy_sha256"] == approval["policy_sha256"] and row["session_date"] == day
                and source["native_receipts"][-1] == receipts.get(day),
                "MANAGED_WEEK_DAILY_BINDING_MISMATCH")
        ledger = batch.read_bound_inputs(state, run, day, source, row)
        require(ledger["cash_flow_policy"] == "no_external_cash_flows"
                and ledger["return_basis"] == "net_total_return" and ledger["currency"] == config["currency"]
                and ledger["valuation_basis"] == "split_normalized_daily_close"
                and ledger["cost_policy"] == "03_cumulative_fees",
                "MANAGED_WEEK_CASH_FLOW_OR_VALUATION_CONTRACT_MISMATCH")
        verified[day] = row, source, ledger

    first, first_binding, start_ledger = verified[days[0]]
    previous = anchor
    for day in days:
        _, binding, inputs = verified[day]
        prior, closing = binding["native_receipts"]
        expected_opening = batch.opening_input(origin, calendar, approval, chain, receipts, previous, closing)
        require(prior == expected_opening and closing["previous_session_date"] == previous,
                "MANAGED_WEEK_OPENING_NATIVE_SNAPSHOT_MISMATCH")
        if previous in verified:
            _, _, prior_ledger = verified[previous]
            require(cut_identity(prior_ledger["valuations"][-1]) == cut_identity(inputs["valuations"][0]),
                    "MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH")
        previous = day
    opening = first_binding["native_receipts"][0]
    start = opening["event_upper_seq"]
    finish = receipts[days[-1]]["event_upper_seq"]
    require(all(event["kind"] != "initial_cash" for event in chain[start + 1:finish + 1]),
            "MANAGED_WEEK_EXTERNAL_CASH_FLOW_UNSUPPORTED")
    last, _, ending_ledger = verified[days[-1]]
    first_available = max((row["registered_at"] for row, _, _ in verified.values()), key=instant)
    opening_available = first["registered_at"]
    if opening_visible:
        opening_available = max(opening_available, verified[anchor][0]["registered_at"], key=instant)
    valuations = [{**start_ledger["valuations"][0], "available_at": opening_available}]
    for day in days:
        row, _, ledger = verified[day]
        valuations.append({**ledger["valuations"][-1], "available_at": row["registered_at"]})
    deps = [{"date": day, "report_id": verified[day][0]["report"]["report_id"],
             "receipt_id": verified[day][0]["receipt_id"], "registered_at": verified[day][0]["registered_at"]}
            for day in used_days]
    version = document({"week": common["week"], "run": run, "calendar": origin, "daily": deps})[1]
    opening_basis = ("approved_opening_settle_pinned_by_first_daily_report" if opening.get("kind") == batch.OPENING_SETTLE
                     else "previous_session_close_pinned_by_first_daily_report")
    ledger = {**ending_ledger, "valuations": valuations, "execution_assumptions": {
        "native_close_confirmed": True, "daily_version_digest": version,
        "opening_basis": opening_basis,
    }}
    result = build_report(ledger)
    require(result["first_input_complete_at"] == first_available
            and result["opening_nav"] == first["report"]["opening_nav"]
            and result["closing_nav"] == last["report"]["closing_nav"]
            and result["source_ledger_id"] == last["ledger_snapshot_id"]
            and result["event_upper_seq"] == finish, "MANAGED_WEEK_REPORT_MISMATCH")
    daily_links = [dependency | {"ledger_snapshot_id": verified[dependency["date"]][0]["ledger_snapshot_id"]}
                   for dependency in deps]
    return {**common, "status": "ready", "phase": "ready", "missing_sessions": [],
            "source_ready_at_utc": first_available, "valuation_as_of": result["valuation_as_of"],
            "valuation_basis": result["valuation_basis"], "metrics": {name: result[name] for name in METRICS},
            "original_report": result, "ledger_snapshot_id": last["ledger_snapshot_id"], "ledger_event_upper_seq": finish,
            "period_version": {"reported_at": first_available, "sha256": version},
            "managed_week": {**summary, "account_id": config["account_id"], "policy_id": approval["policy_id"],
                             "policy_sha256": approval["policy_sha256"],
                             "opening_basis": opening_basis,
                             "opening_snapshot_id": opening["ledger_snapshot_id"], "daily_dependencies": daily_links}}
