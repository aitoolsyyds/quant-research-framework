"""Prepare an unapproved cash opening from the Portal's saved choices."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import stat
from tempfile import NamedTemporaryFile

from . import first_decision, managed_close, managed_opening, opening_draft, replay
from .store import ACCOUNT, MODE, document, instant
from performance import require


STATUS = managed_opening.PROPOSAL_PENDING
APP_SCHEMA = "03.managed_opening_approval_application.v1"
OUTPUT = managed_opening.FIRST_OPENING_PROPOSALS


def selected_inputs(store, scope):
    with store.transaction() as db:
        return selected_inputs_at(store, db, scope, store.now())


def selected_inputs_at(store, db, scope, at):
    replay.verify_namespace(store, db)
    status, binding, _ = first_decision.binding(store, db, scope, at)
    if status != "available":
        return at, status, None
    _, schedule = first_decision.latest(store, db, scope)
    if not schedule:
        return at, "missing_first_decision", None
    schedule_ref = first_decision.identity(schedule)
    schedule = first_decision.recheck(store, db, scope, at, schedule_ref)
    window = schedule["binding"]["window"]
    if instant(at) < instant(window["baseline_close_at"]):
        return at, "wait_for_baseline_close", {"first_decision_at": schedule["first_decision_at"], "window": window}
    _, draft = opening_draft.latest(store, db, scope, as_of=at)
    require({"draft_id": draft["draft_id"], "sha256": document(draft)[1]} == binding["portal_draft"],
            "CASH_PROPOSAL_DRAFT_CHANGED")
    policy = replay.effective(store, db, scope, at)
    replay.effective(store, db, scope, window["baseline_close_at"], expected=policy)
    require((policy["config_id"], document(policy)[1]) == (binding["policy_id"], binding["policy_sha256"]),
            "CASH_PROPOSAL_POLICY_CHANGED")
    return at, "ready_for_proposal", {"binding": binding, "schedule": schedule_ref,
        "first_decision_at": schedule["first_decision_at"], "policy": policy,
        "initial_cash": draft["initial_cash"], "fee_bps": draft["fee_bps"]}


def save_once(path, payload):
    with NamedTemporaryFile(dir=path.parent, prefix=".proposal-") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
        try:
            os.link(stream.name, path)
        except FileExistsError:
            pass
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "CASH_PROPOSAL_FILE_INVALID")
        return stream.read(len(payload) + 128)


def first_recording(output, selection, at, now):
    identity = document(selection)[1]
    body = {"selection_sha256": identity, "created_at": at}
    actual = save_once(output / f"recording.{identity}.json", document(body)[0].encode())
    recorded = json.loads(actual)
    require(set(recorded) == set(body) and recorded["selection_sha256"] == identity
            and actual == document(recorded)[0].encode(), "CASH_PROPOSAL_RECORDING_CHANGED")
    timestamp = instant(recorded["created_at"])
    require(instant(selection["binding"]["window"]["baseline_close_at"]) <= timestamp
            < instant(selection["first_decision_at"]) and timestamp <= instant(now()),
            "CASH_PROPOSAL_RECORDING_CLOCK_INVALID")
    return recorded["created_at"]


def artifact(output, name, value):
    payload = document(value)[0].encode() + b"\n"
    digest = sha256(payload).hexdigest()
    path = output / f"{name}-{digest}.json"
    require(save_once(path, payload) == payload, "CASH_PROPOSAL_ARTIFACT_CHANGED")
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": digest}


def snapshot(seq, kind, as_of, recorded_at, previous, cash):
    body = {"kind": kind, "event_upper_seq": seq, "as_of": as_of, "recorded_at": recorded_at,
            "previous_ledger_id": previous, "cash": cash, "positions": {}, "fees_to_date": "0.00",
            "marks": {}, "marks_ref": None, "nav_exact": cash}
    return body | {"ledger_id": managed_close.engine.hash_body(body)}


def materials(output, selection, recorded_at, origin, *, emit=None):
    if emit is None:
        emit = artifact
    binding, policy = selection["binding"], selection["policy"]
    scope, strategy = binding["policy_scope"], binding["strategy_id"]
    window, policy_sha = binding["window"], binding["policy_sha256"]
    initial_cash = selection["initial_cash"]
    opened = snapshot(0, "initial_cash", window["baseline_close_at"], recorded_at, None, initial_cash)
    closed = snapshot(1, "settle", window["baseline_close_at"], recorded_at, opened["ledger_id"], initial_cash)
    config = {"scope": managed_close.CURRENT, "mode": MODE, "account_id": ACCOUNT, "strategy_id": strategy,
              "asset_class": "common_stock", "currency": "USD", "fee_bps": selection["fee_bps"],
              "portal_policy": {"config_id": policy["config_id"], "sha256": policy_sha, "configuration": policy}}
    candidate = {"config": config, "events": [opened, closed]}
    run = managed_close.engine.hash_body(candidate)
    source = {"schema": managed_opening.SOURCE_SCHEMA, "scope": managed_opening.REAL_SOURCE, "run_id": run,
              "session_date": window["baseline_session"], "ledger_snapshot_id": closed["ledger_id"],
              "market_as_of": closed["as_of"], "received_at": recorded_at, "proposal_status": STATUS, "input_origin": origin,
              "portal_draft": binding["portal_draft"], "first_decision_schedule": selection["schedule"],
              "first_decision_at": selection["first_decision_at"], "effective_calendar_sha256": binding["calendar_sha256"]}
    source_ref = emit(output, "settlement", source)
    plan = {"schema": managed_opening.PLAN_SCHEMA, "run_id": run, "first_session": window["first_session"],
            "candidate": candidate, "settlement_source": source_ref}
    plan_ref = emit(output, "plan", plan)
    registration = {"source_scope": managed_close.CURRENT, "policy_scope": scope, "strategy_id": strategy,
                    "policy_id": policy["config_id"], "policy_sha256": policy_sha, "config_sha256": document(config)[1],
                    "opening_baseline": {"session_date": window["baseline_session"], "event_upper_seq": 1,
                                         "ledger_snapshot_id": closed["ledger_id"]},
                    "native_snapshot_ids": {"0": opened["ledger_id"], "1": closed["ledger_id"]},
                    "opening_admission": {"plan_sha256": plan_ref["sha256"], "settlement_source": source_ref}}
    bundle = {"scope": managed_close.CURRENT, "status": STATUS, "run_id": run, "plan": plan_ref,
              "unapproved_registration_fields": registration}
    application = {"schema": APP_SCHEMA, "scope": managed_close.CURRENT, "bundle": bundle, "run_id": run,
                   "owner": document([ACCOUNT, scope, strategy, window["first_session"]])[1],
                   "policy_scope": scope, "strategy_id": strategy, "policy_sha256": policy_sha,
                   "first_session": window["first_session"], "first_decision_at": selection["first_decision_at"],
                   "initial_cash": initial_cash, "fee_bps": selection["fee_bps"], "purpose": "cash_opening_only",
                   "publishers": None, "created_at": recorded_at, "input_origin": origin}
    return {"status": STATUS, "run_id": run, "plan": plan_ref, "settlement_source": source_ref,
            "application": emit(output, "application", application), "application_sha256": document(application)[1]}


def propose(scope, *, state=managed_opening.LOCAL_STATE, output=OUTPUT):
    require(scope in opening_draft.SCOPES, "CASH_PROPOSAL_STOCK_SCOPE_REQUIRED")
    canonical = state == managed_opening.LOCAL_STATE
    require(state.is_absolute() and state.resolve() == state and state.is_dir()
            and output.is_absolute() and output.resolve() == output and output.is_relative_to(replay.PROJECT),
            "CASH_PROPOSAL_STATE_AND_OUTPUT_PATH_REQUIRED")
    if canonical:
        require(output == OUTPUT, "CASH_PROPOSAL_CANONICAL_OUTPUT_REQUIRED")
    else:
        require(not state.is_relative_to(managed_opening.LOCAL_STATE)
                and not output.is_relative_to(managed_opening.LOCAL_STATE)
                and not output.is_relative_to(state) and not state.is_relative_to(output),
                "CASH_PROPOSAL_ISOLATED_STATE_OR_OUTPUT_REQUIRED")
    store = replay.shared_store(state / "policies.sqlite3")
    at, status, selection = selected_inputs(store, scope)
    if status != "ready_for_proposal":
        return {"status": status, "observed_at": at, "window": selection}
    output.mkdir(mode=0o700, exist_ok=True)
    recorded_at = first_recording(output, selection, at, store.now)
    origin = "canonical_portal_state" if canonical else "isolated_portal_fixture"
    result = materials(output, selection, recorded_at, origin)
    _, final_status, final_selection = selected_inputs(store, scope)
    require(final_status == status and final_selection == selection, "CASH_PROPOSAL_INPUTS_CHANGED_BEFORE_READBACK")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=opening_draft.SCOPES, required=True)
    args = parser.parse_args()
    try:
        result = propose(args.scope)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        result = {"status": "rejected", "reason": getattr(error, "code", str(error))}
    print(json.dumps(result, ensure_ascii=False))
    return 2 if result["status"] == "rejected" else 0


if __name__ == "__main__":
    raise SystemExit(main())
