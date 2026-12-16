"""Bind a proposed first paper decision to the saved funding draft and market window."""
from domains.historical_performance.close_observation import next_opening_window

from . import managed_close, managed_opening, opening_draft, replay
from .store import ACCOUNT, check, document, instant, parse_at


KIND = "02_managed_first_decision_schedule"
PENDING = "scheduled_pending_run_approval"


def latest(store, db, scope):
    owner = document([ACCOUNT, scope])[1]
    rows = store.read_owner(db, KIND, owner)
    return owner, max(rows, key=lambda row: instant(row["saved_at"]), default=None)


def binding(store, db, scope, at):
    versions = store.scope_records(db, scope)
    policy_state = store.state_for(versions, scope, at)
    policy = policy_state["effective"]
    if not policy or policy["currency"] != "USD":
        return "missing_effective_usd", None, policy_state["revision"]
    draft_status = opening_draft.binding_status(store, db, scope, at, versions, policy)
    if draft_status != "pending_run_approval":
        return "draft_" + draft_status, None, policy_state["revision"]
    _, draft = opening_draft.latest(store, db, scope, as_of=at)
    calendar = managed_close.registry()["calendar"]
    window = next_opening_window(calendar, managed_close.sessions(calendar, include_previous=True),
                                 instant(draft["saved_at"]))
    if window is None:
        return "window_unavailable", None, policy_state["revision"]
    details = {"policy_scope": scope, "strategy_id": draft["strategy_id"], "policy_id": draft["policy_id"],
               "policy_sha256": draft["policy_sha256"], "draft_saved_at": draft["saved_at"],
               "portal_draft": {"draft_id": draft["draft_id"], "sha256": document(draft)[1]},
               "calendar_sha256": document(calendar)[1], "window": window}
    owner = document([ACCOUNT, scope, details["strategy_id"], window["first_session"]])[1]
    if store.read_owner(db, managed_opening.KIND, owner):
        return "opening_admitted", details, policy_state["revision"]
    if instant(at) >= instant(window["first_open_at"]):
        return "window_expired", details, policy_state["revision"]
    return "available", details, policy_state["revision"]


def decision_time(value, current, at):
    check(isinstance(value, str) and len(value) <= 40, "INVALID_TIME", 400)
    selected = parse_at(value)
    window = current["window"]
    check(instant(window["baseline_close_at"]) < instant(selected) < instant(window["first_open_at"]),
          "FIRST_DECISION_OUTSIDE_NATIVE_WINDOW", 422)
    check(instant(at) < instant(selected), "FIRST_DECISION_DEADLINE_PASSED", 409)
    return selected


def identity(schedule):
    return {"schedule_id": schedule["schedule_id"], "sha256": document(schedule)[1]}


def matching(schedule, current, at):
    body = {key: value for key, value in schedule.items() if key != "schedule_id"}
    return (schedule["schedule_id"] == document(body)[1] and schedule["status"] == PENDING
            and schedule["binding"] == current and instant(schedule["saved_at"]) <= instant(at))


def recheck(store, db, scope, at, expected):
    """Recheck the saved record in the consumer's policy transaction."""
    status, current, _ = binding(store, db, scope, at)
    check(status == "available", "FIRST_DECISION_BINDING_UNAVAILABLE", 409)
    _, schedule = latest(store, db, scope)
    check(schedule and matching(schedule, current, at) and identity(schedule) == expected,
          "FIRST_DECISION_SCHEDULE_SUPERSEDED", 409)
    decision_time(schedule["first_decision_at"], current, at)
    return schedule


def inspect_at(store, db, scope, at):
    status, current, _ = binding(store, db, scope, at)
    _, previous = latest(store, db, scope)
    schedule = None
    if status == "available" and previous and matching(previous, current, at):
        if instant(previous["first_decision_at"]) <= instant(at):
            status = "decision_expired"
        else:
            status = PENDING
            schedule = previous
    return {"status": status, "binding": current, "schedule": schedule,
            "schedule_revision": previous["schedule_id"] if previous else ""}


def inspect(store, scope):
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        return inspect_at(store, db, scope, store.now())


def save(store, scope, expected_policy_revision, *, draft_id, draft_sha256, calendar_sha256,
         expected_schedule_revision, first_decision_at):
    with replay.transaction(store) as db:
        at = store.now()
        status, current, policy_revision = binding(store, db, scope, at)
        check(policy_revision == expected_policy_revision, "OPENING_DRAFT_POLICY_CHANGED", 409)
        check(status == "available", "FIRST_DECISION_BINDING_UNAVAILABLE", 409)
        check(current["portal_draft"] == {"draft_id": draft_id, "sha256": draft_sha256},
              "FIRST_DECISION_PORTAL_DRAFT_SUPERSEDED", 409)
        check(current["calendar_sha256"] == calendar_sha256, "FIRST_DECISION_CALENDAR_SUPERSEDED", 409)
        proposed = {"status": PENDING, "binding": current, "first_decision_at": decision_time(first_decision_at, current, at)}
        owner, previous = latest(store, db, scope)
        if previous and matching(previous, current, at) and previous["first_decision_at"] == proposed["first_decision_at"]:
            return previous
        head = previous["schedule_id"] if previous else ""
        check(head == expected_schedule_revision, "FIRST_DECISION_SCHEDULE_REVISION_CHANGED", 409)
        check(not previous or instant(previous["saved_at"]) < instant(at), "CLOCK_NOT_ADVANCED", 409)
        value = proposed | {"previous_revision": head or None, "saved_at": at}
        identifier = document(value)[1]
        return store.put(db, KIND, identifier, owner, value | {"schedule_id": identifier})
