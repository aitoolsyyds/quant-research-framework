"""Save and reopen an explicit paper-simulation decision time before run approval."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
DATA = next(parent for parent in HERE.parents if parent.name == "05_数据与运行支撑")
sys.path.insert(0, str(DATA / "Investment_OS_2.0"))
from domains.historical_performance.close_observation import next_opening_window
from domains.user_config import managed_close as native, managed_opening, opening_draft, replay
from performance import document, instant, require, timestamp


KIND = "02_managed_first_decision_schedule"
STATUS = "scheduled_pending_run_approval"


def private_store(state):
    require(state.is_absolute() and state.resolve() == state and state != HERE
            and state.is_relative_to(HERE) and state.is_dir(), "FIRST_DECISION_PRIVATE_STATE_REQUIRED")
    return replay.shared_store(state / "policies.sqlite3")


def current_binding(store, db, scope, at):
    require(scope in opening_draft.SCOPES, "FIRST_DECISION_STOCK_SCOPE_REQUIRED")
    versions = store.scope_records(db, scope)
    _, draft = opening_draft.latest(store, db, scope, as_of=at)
    require(draft is not None, "FIRST_DECISION_PORTAL_DRAFT_REQUIRED")
    policy = replay.effective(store, db, scope, at)
    status = opening_draft.binding_status(store, db, scope, at, versions, policy)
    require(status == "pending_run_approval", "FIRST_DECISION_PORTAL_DRAFT_OR_POLICY_CHANGED")
    _, registry = native.registry_binding()
    calendar = registry["calendar"]
    window = next_opening_window(calendar, native.sessions(calendar, include_previous=True), instant(draft["saved_at"]))
    require(window is not None, "FIRST_DECISION_NO_VALID_NATIVE_WINDOW")
    return {"policy_scope": scope, "strategy_id": draft["strategy_id"], "policy_id": draft["policy_id"],
            "policy_sha256": draft["policy_sha256"], "draft_saved_at": draft["saved_at"],
            "portal_draft": {"draft_id": draft["draft_id"], "sha256": document(draft)[1]},
            "calendar_sha256": document(calendar)[1], "window": window}


def latest(store, db, scope):
    owner = document([replay.ACCOUNT, scope])[1]
    return owner, max(store.read_owner(db, KIND, owner), key=lambda value: instant(value["saved_at"]), default=None)


def decision_time(value, current, at):
    decision = timestamp(value)
    window = current["window"]
    require(instant(window["baseline_close_at"]) < instant(decision) < instant(window["first_open_at"]),
            "FIRST_DECISION_OUTSIDE_NATIVE_WINDOW")
    require(instant(at) < instant(decision), "FIRST_DECISION_DEADLINE_PASSED")
    return decision


def identity(schedule):
    return {"schedule_id": schedule["schedule_id"], "sha256": document(schedule)[1]}


def recheck(store, db, scope, at, expected):
    """Read the exact current schedule in the caller's transaction."""
    _, schedule = latest(store, db, scope)
    require(schedule is not None, "FIRST_DECISION_SCHEDULE_REQUIRED")
    body = {key: value for key, value in schedule.items() if key != "schedule_id"}
    require(schedule["schedule_id"] == document(body)[1] and schedule["status"] == STATUS
            and instant(schedule["saved_at"]) <= instant(at), "FIRST_DECISION_RECORD_DIGEST_OR_CLOCK")
    require(expected is None or identity(schedule) == expected, "FIRST_DECISION_SCHEDULE_SUPERSEDED")
    current = current_binding(store, db, scope, at)
    require(schedule["binding"] == current, "FIRST_DECISION_DRAFT_POLICY_OR_CALENDAR_SUPERSEDED")
    decision_time(schedule["first_decision_at"], current, at)
    return schedule


def inspect(state, scope, *, clock=replay.now):
    store = private_store(state)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        at = timestamp(clock().isoformat())
        _, current = latest(store, db, scope)
        return {"status": "schedule_record_present" if current else "decision_time_required",
                "observed_at": at, "binding": current_binding(store, db, scope, at),
                "schedule_revision": current["schedule_id"] if current else ""}


def save(state, scope, *, portal_draft, calendar_sha256, first_decision_at, expected_revision, clock=replay.now):
    store = private_store(state)
    with replay.transaction(store) as db:
        at = timestamp(clock().isoformat())
        binding = current_binding(store, db, scope, at)
        require(portal_draft == binding["portal_draft"], "FIRST_DECISION_PORTAL_DRAFT_SUPERSEDED")
        require(calendar_sha256 == binding["calendar_sha256"], "FIRST_DECISION_CALENDAR_SUPERSEDED")
        proposed = {"status": STATUS, "binding": binding, "first_decision_at": decision_time(first_decision_at, binding, at)}
        owner, previous = latest(store, db, scope)
        if previous and all(previous[key] == value for key, value in proposed.items()):
            return recheck(store, db, scope, at, identity(previous))
        head = previous["schedule_id"] if previous else ""
        require(head == expected_revision, "FIRST_DECISION_SCHEDULE_REVISION_CHANGED")
        require(not previous or instant(previous["saved_at"]) < instant(at), "FIRST_DECISION_CLOCK_NOT_ADVANCED")
        opening_owner = document([replay.ACCOUNT, scope, binding["strategy_id"], binding["window"]["first_session"]])[1]
        require(not store.read_owner(db, managed_opening.KIND, opening_owner), "FIRST_DECISION_OPENING_ALREADY_ADMITTED")
        body = proposed | {"previous_revision": head or None, "saved_at": at}
        identifier = document(body)[1]
        return store.put(db, KIND, identifier, owner, body | {"schedule_id": identifier})


def read(state, scope, *, expected=None, clock=replay.now):
    store = private_store(state)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        return recheck(store, db, scope, timestamp(clock().isoformat()), expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--scope", choices=sorted(opening_draft.SCOPES), required=True)
    commands = parser.add_subparsers(dest="operation", required=True)
    commands.add_parser("inspect")
    commands.add_parser("read")
    writer = commands.add_parser("save")
    for option in ("--draft-id", "--draft-sha256", "--calendar-sha256", "--first-decision-at", "--expected-revision"):
        writer.add_argument(option, required=True)
    args = parser.parse_args()
    try:
        if args.operation == "save":
            result = save(args.state, args.scope, portal_draft={"draft_id": args.draft_id, "sha256": args.draft_sha256},
                          calendar_sha256=args.calendar_sha256, first_decision_at=args.first_decision_at,
                          expected_revision=args.expected_revision)
        elif args.operation == "read":
            result = read(args.state, args.scope)
        else:
            result = inspect(args.state, args.scope)
    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
