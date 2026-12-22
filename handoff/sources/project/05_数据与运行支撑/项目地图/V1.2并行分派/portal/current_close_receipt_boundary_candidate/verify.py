"""Recheck the actual current-close input boundary without authorizing or writing a run."""

from datetime import date, datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import sys
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("moderator_current_chain_audit_20261209") / "audit_current.py"
spec = importlib.util.spec_from_file_location("_read_existing_close_audit", PRIOR)
prior = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prior)

from domains.historical_performance import managed_close_due, managed_week
from domains.user_config import managed_opening


def guard(event, args):
    prior.guard(event, args)
    if event == "sqlite3.connect":
        uri = urlsplit(str(args[0]))
        prior.require(uri.scheme == "file" and parse_qs(uri.query).get("mode") == ["ro"],
                      "AUDIT_ONLY_READ_ONLY_SQLITE_HANDLES")
    if event == "subprocess.Popen":
        raise ValueError("AUDIT_NO_OTHER_PROCESS")


def clock(value):
    return datetime.fromisoformat(value)


def sessions_at(now, registry):
    origin = registry["calendar"]
    calendar = prior.native.sessions(origin, include_previous=True)
    schedule = prior.native.reference(origin["schedule"])
    authority = prior.native.reference(origin["authority"])
    official = schedule[origin["calendar_rows"]]
    tz = ZoneInfo(authority["timezone"])
    today = now.astimezone(tz).date()
    completed = [day for day in calendar if clock(calendar[day]) <= now]
    latest = completed[-1]
    ongoing = next((row for row in official if row["date"] == today.isoformat()), None)
    upcoming = [row for row in official if clock(row["close_at"]) > now]
    week = today - timedelta(days=today.weekday())
    _, anchor, week_sessions, holidays = managed_week.covered_week(origin, week)
    for row in week_sessions:
        row["business_clock_status"] = "closed" if clock(row["close_at"]) <= now else "not_yet_closed"
    return calendar, authority, {
        "observed_at_utc": prior.stamp(now),
        "observed_at_new_york": now.astimezone(tz).isoformat(),
        "observed_at_melbourne": now.astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
        "local_exchange_date": today.isoformat(), "latest_closed_trading_session": latest,
        "latest_market_close": calendar[latest], "exchange_session_today": ongoing,
        "first_future_market_close": upcoming[0] if upcoming else None,
        "week_of": week.isoformat(), "week_opening_previous_session": anchor,
        "week_sessions": week_sessions, "week_holidays": holidays,
        "earliest_complete_week_calendar_boundary": week_sessions[-1]["close_at"],
    }


def valuation_only(days, cutoff):
    source = prior.close_batches.authority()
    result = {}
    for day in days:
        lookup = prior.refuse(lambda: prior.close_batches.valuation_marks(prior.SOURCE_DB.parent, day=day, as_of=cutoff))
        if lookup["status"] == "read":
            verified = lookup.pop("data")
            result[day] = {
                "status": "licensed_marks_seen",
                "marks_count": len(verified["marks"]), "known_as_of": verified["known_as_of"],
                "available_security_ids": sorted(verified["marks"]),
                "proof": {sid: {key: row[key] for key in ("batch_id", "observed_at", "revision_source_received_at",
                                                        "registered_at", "source_receipt_sha256", "mark_sha256")}
                          for sid, row in verified["provenance"].items()},
            }
        else:
            result[day] = lookup
    approved = [entry for entry in source["batches"].values() if entry["scope"] == prior.close_batches.ACTUAL]
    return {"source_id": source["source_id"], "basis": source["valuation_basis"],
            "authorized_symbol_id_pairs": source["allowed_instruments"],
            "envelopes": [{k: entry[k] for k in ("dates", "tickers", "receipt", "payload", "calendar_version")}
                          for entry in approved],
            "provider_first_publication": None, "days": result}


def policy_wall_clock_cut(now, calendar):
    days = list(calendar)
    possible = [day for index, day in enumerate(days) if index > 0 and clock(calendar[days[index-1]]) >= now]
    if not possible:
        return None
    next_session = possible[0]
    opening = days[days.index(next_session)-1]
    return {"hypothesis": "a real policy became effective only at the observed time and remained effective",
            "earliest_possible_session_before_evidence_confirmation": next_session,
            "requires_prior_settle_session": opening, "requires_prior_settle_exchange_close": calendar[opening],
            "first_session_close": calendar[next_session],
            "past_policy_versions_inserted_or_assumed": False,
            "actually_approved": False}


def input_contract(calendar, quote, today, next_possible):
    source = prior.close_batches.authority()
    current = calendar["local_exchange_date"]
    after = quote["days"][current]
    return {
        "schema": "candidate_managed_close_input_contract.v1",
        "kind": "input_requirements_only_no_approvals_or_enqueue",
        "05": {
            "source_id": source["source_id"],
            "scope": prior.close_batches.ACTUAL, "valuation_basis": source["valuation_basis"],
            "market_and_currency": [source["market_calendar"], source["currency"]],
            "session_to_capture_if_authorized": today, "current_observation": after,
            "csv_header_exact": prior.close_batches.FIELDS,
            "capture_receipt_required": ["status", "http_status", "provider", "entitlement_reference",
                                         "request_started_at", "response_received_at", "response_sha256",
                                         "response_byte_count", "expected_rows", "rows_received", "last_updated_values",
                                         "provider_first_published_at", "close_observation_basis"],
            "authority_descriptor_required": ["scope", "receipt[path,sha256]", "payload[path,sha256]",
                                               "dates", "tickers", "corrections", "calendar_version"],
            "exchange_observation_cut": calendar["exchange_session_today"]["close_at"] if calendar["exchange_session_today"] else None,
            "source_receipt_and_registry_entry_must_reference_the_same_original_bytes": True,
            "mark_coverage_rule": "For each of the two actual 03 snapshots, cover every held permanent security ID.",
            "empty_positions": "Approved cash-only ledger needs no marks. A cash-only ledger or policy is never assumed.",
            "valuation_marks_are_not_execution_prices": True,
        },
        "03": {
            "scope": prior.native.CURRENT, "approved_run_file": str(prior.native.REGISTRY),
            "account": managed_opening.ACCOUNT, "mode": managed_opening.MODE,
            "requested_user_config_field_names": list(prior.REQUIRED),
            "opening_plan_schema": managed_opening.PLAN_SCHEMA,
            "approved_settlement_source_schema": managed_opening.SOURCE_SCHEMA,
            "policy_at_three_cuts": ["previous_session_close", "actual_admission", "first_session_close_when_due"],
            "approval_fields": ["source_scope", "policy_scope", "policy_id", "policy_sha256", "config_sha256",
                                "native_snapshot_ids", "opening_baseline", "opening_admission"],
            "native_pair_fields_for_04": ["run_id", "account_id", "strategy_id", "policy_id", "policy_sha256",
                                           "session_date", "closed_at", "recorded_at", "ledger_snapshot_id",
                                           "event_upper_seq", "previous_session_date", "previous_close_ledger_id",
                                           "positions", "cash", "fees_to_date"],
            "earliest_date_under_new_policy_hypothesis": next_possible,
        },
        "04": {"source": "canonical managed_batch_close / managed_week",
               "daily_evidence": ["same 03 run and account", "same effective risk policy", "adjacent original 03 cuts",
                                  "05 observed <= received <= registered <= quote cutoff",
                                  "versioned receipt_id, report_id, event_upper_seq and ledger_snapshot_id"],
               "weekly_evidence": ["approved opening basis", "visible daily reports for every included official session",
                                   "same ledger through the sequence", "no unsupported intervening external cash flows"],
               "week_first_visible_after": ["final included XNYS close", "all 05 inputs actually visible",
                                            "latest 04 daily registration"],
               "no_real_report_or_notification_generated_here": True},
    }


def verify():
    now = datetime.now(timezone.utc)
    cutoff = prior.stamp(now)
    registry = prior.native.registry()
    tracked = [
        prior.POLICY_DB, prior.SOURCE_DB, prior.native.REGISTRY, prior.close_batches.AUTHORITY,
        prior.ENGINE / "domains/user_config/managed_opening.py",
        prior.ENGINE / "domains/historical_performance/managed_close_due.py",
        prior.admitted.history_path(prior.LOCAL), prior.LOCAL / "opportunities.sqlite3",
        prior.FIXTURE / "test_registry.json", prior.FIXTURE / "private/policies.sqlite3",
        prior.FIXTURE / "private/admitted_history.sqlite3", prior.FIXTURE / "private/data_support/quote_batches.sqlite3",
    ]
    before = [prior.pin(path) for path in tracked]
    schedule, _, current = sessions_at(now, registry)
    latest, today = current["latest_closed_trading_session"], current["local_exchange_date"]
    possible = policy_wall_clock_cut(now, schedule)
    marks = valuation_only(dict.fromkeys((current["week_opening_previous_session"], latest, today)), cutoff)
    batch_proofs = prior.quote_evidence(now, today, latest)
    official = prior.official_chain(now, latest, schedule[latest])
    due = managed_close_due.run_due(prior.LOCAL, cutoff)
    prior.require(due["status"] == "no_approved_run" and not due["sessions"] and not due["errors"],
                  "ACTUAL_DUE_ENTRY_CHANGED_REVIEW_NEW_APPROVAL_BEFORE_ACTION")
    first = prior.existing_control(now)
    reopened = prior.existing_control(now)
    prior.require(first == reopened and first["native_03_04_and_portal_same_run_ledger"],
                  "ISOLATED_NATIVE_AND_INDEPENDENT_LOOPBACK_REOPEN_DRIFT")
    prior.require([prior.pin(path) for path in tracked] == before, "READ_ONLY_INPUT_CHANGED_DURING_CHECK")
    return {
        "status": "CURRENT_CHAIN_BLOCKED_AT_ACTUAL_APPROVAL_AND_NOT_YET_RECEIVED_INPUTS",
        "calendar": current, "current_05_valuation_marks": marks, "canonical_05_receipt_cut_replay": batch_proofs,
        "canonical_current_03_04_and_portal": official, "actual_native_due_entry": due,
        "same_book_existing_isolated_control_only": first, "isolated_loopback_restart_match": True,
        "new_approval_created": False, "shared_state_writes": 0, "external_requests": 0,
        "external_notifications": 0, "tracked_source_refs": before,
        "candidate_input_contract": input_contract(current, marks, today, possible),
    }


if __name__ == "__main__":
    sys.addaudithook(guard)
    print(json.dumps(verify(), ensure_ascii=False, indent=2))
