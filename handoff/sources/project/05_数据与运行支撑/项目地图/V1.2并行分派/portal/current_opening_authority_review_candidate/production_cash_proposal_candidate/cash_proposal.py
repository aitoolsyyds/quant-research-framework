"""Generate a cash opening proposal from the native Portal without changing any ledger."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys

HERE = Path(__file__).resolve().parent
FORMAL_OUTPUT = HERE / "proposals"
sys.path.insert(0, str(HERE.parent / "approval_release_candidate"))
from issuer import APP, cold, document, instant, io, require
from provenance import presentation
from domains.user_config import first_decision, managed_close as native, managed_opening as opening, opening_draft, replay


STATUS = "WAIT_INDEPENDENT_APPROVAL"


def directories(state, output):
    require(state.is_absolute() and state.resolve() == state and state.is_dir(),
            "CASH_PROPOSAL_STATE_PATH_REQUIRED")
    require(output.is_absolute() and output.resolve() == output and output != HERE and output.is_relative_to(HERE),
            "CASH_PROPOSAL_PRIVATE_OUTPUT_REQUIRED")
    if state == opening.LOCAL_STATE:
        require(output == FORMAL_OUTPUT, "CASH_PROPOSAL_CANONICAL_OUTPUT_REQUIRED")
        return
    require(state.is_relative_to(HERE) and state != HERE and not output.is_relative_to(state)
            and not state.is_relative_to(output) and output != FORMAL_OUTPUT, "CASH_PROPOSAL_ISOLATED_STATE_OR_OUTPUT_REQUIRED")


def inputs(store, scope):
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        at = store.now()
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
        replay.effective(store, db, scope, draft["saved_at"], expected=policy)
        replay.effective(store, db, scope, window["baseline_close_at"], expected=policy)
        require((policy["config_id"], document(policy)[1]) == (binding["policy_id"], binding["policy_sha256"]),
                "CASH_PROPOSAL_POLICY_CHANGED")
        cash = cold.cash_amount(draft["initial_cash"])
        require(native.engine.decimal(cash) <= native.engine.decimal(policy["budget"]),
                "CASH_PROPOSAL_CASH_ABOVE_POLICY")
        return at, "ready_for_proposal", {"binding": binding, "schedule": schedule_ref,
            "first_decision_at": schedule["first_decision_at"], "policy": policy, "initial_cash": cash, "fee_bps": draft["fee_bps"]}


def first_recording(output, selection, at, clock):
    """Reserve the first actual proposal timestamp for identical inputs without a writer lock."""
    body = {"selection_sha256": document(selection)[1], "created_at": at}
    path = output / f"recording.{body['selection_sha256']}.json"
    if not path.exists():
        with io["sibling_bytes"](path, document(body)[0].encode(), 0o600) as temp:
            try:
                os.link(temp, path)
            except FileExistsError:
                pass
        io["fsync_dir"](output)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "CASH_PROPOSAL_RECORDING_FILE_INVALID")
        raw = stream.read(4096)
    value = json.loads(raw)
    require(set(value) == set(body) and raw == document(value)[0].encode()
            and value["selection_sha256"] == body["selection_sha256"], "CASH_PROPOSAL_RECORDING_BINDING_CHANGED")
    first = instant(value["created_at"])
    require(instant(selection["binding"]["window"]["baseline_close_at"]) <= first
            < instant(selection["first_decision_at"]) and first <= instant(clock()), "CASH_PROPOSAL_RECORDING_CLOCK_INVALID")
    return value["created_at"]


def materials(output, selection, recorded_at, origin):
    binding, policy = selection["binding"], selection["policy"]
    scope, strategy = binding["policy_scope"], binding["strategy_id"]
    window, policy_sha = binding["window"], binding["policy_sha256"]
    opened = cold.snapshot(0, "initial_cash", window["baseline_close_at"], recorded_at, None, selection["initial_cash"])
    closed = cold.snapshot(1, "settle", window["baseline_close_at"], recorded_at, opened["ledger_id"], opened["cash"])
    config = {"scope": native.CURRENT, "mode": replay.MODE, "account_id": replay.ACCOUNT, "strategy_id": strategy,
        "asset_class": "common_stock", "currency": "USD", "fee_bps": selection["fee_bps"],
        "portal_policy": {"config_id": policy["config_id"], "sha256": policy_sha, "configuration": policy}}
    candidate = {"config": config, "events": [opened, closed]}
    run = native.engine.hash_body(candidate)
    source = {"schema": opening.SOURCE_SCHEMA, "scope": opening.REAL_SOURCE, "run_id": run,
        "session_date": window["baseline_session"], "ledger_snapshot_id": closed["ledger_id"],
        "market_as_of": closed["as_of"], "received_at": recorded_at, "proposal_status": STATUS, "input_origin": origin,
        "portal_draft": binding["portal_draft"], "first_decision_schedule": selection["schedule"],
        "first_decision_at": selection["first_decision_at"], "effective_calendar_sha256": binding["calendar_sha256"]}
    source_ref = cold.immutable_json(output, "settlement", source)
    plan = {"schema": opening.PLAN_SCHEMA, "run_id": run, "first_session": window["first_session"],
        "candidate": candidate, "settlement_source": source_ref}
    plan_ref = cold.immutable_json(output, "plan", plan)
    row = {"source_scope": native.CURRENT, "policy_scope": scope, "strategy_id": strategy, "policy_id": policy["config_id"],
        "policy_sha256": policy_sha, "config_sha256": document(config)[1], "opening_baseline": {
            "session_date": window["baseline_session"], "event_upper_seq": 1, "ledger_snapshot_id": closed["ledger_id"]},
        "native_snapshot_ids": {"0": opened["ledger_id"], "1": closed["ledger_id"]},
        "opening_admission": {"plan_sha256": plan_ref["sha256"], "settlement_source": source_ref}}
    bundle = {"scope": native.CURRENT, "status": STATUS, "run_id": run, "plan": plan_ref,
        "unapproved_registration_fields": row}
    owner = document([replay.ACCOUNT, scope, strategy, window["first_session"]])[1]
    application = {"schema": APP, "scope": native.CURRENT, "owner": owner, "run_id": run, "bundle": bundle,
        "policy_scope": scope, "strategy_id": strategy, "policy_sha256": policy_sha, "first_session": window["first_session"],
        "first_decision_at": selection["first_decision_at"], "initial_cash": selection["initial_cash"],
        "fee_bps": selection["fee_bps"], "purpose": "cash_opening_only", "publishers": None, "created_at": recorded_at,
        "input_origin": origin}
    application_ref = cold.immutable_json(output, "application", application)
    io["fsync_dir"](output)
    application_sha = document(application)[1]
    return {"status": STATUS, "run_id": run, "plan": plan_ref, "settlement_source": source_ref,
        "application": application_ref, "application_sha256": application_sha,
        "presentation": presentation(application, application_sha)}


def propose(scope, *, state=opening.LOCAL_STATE, output=FORMAL_OUTPUT):
    require(scope in opening_draft.SCOPES, "CASH_PROPOSAL_STOCK_SCOPE_REQUIRED")
    directories(state, output)
    store = replay.shared_store(state / "policies.sqlite3")
    at, status, selection = inputs(store, scope)
    if status != "ready_for_proposal":
        return {"status": status, "observed_at": at, "window": selection}
    output.mkdir(mode=0o700, exist_ok=True)
    created_at = first_recording(output, selection, at, store.now)
    origin = "canonical_portal_state" if state == opening.LOCAL_STATE else "isolated_portal_fixture"
    result = materials(output, selection, created_at, origin)
    _, final_status, final_selection = inputs(store, scope)
    require(final_status == status and final_selection == selection, "CASH_PROPOSAL_INPUTS_CHANGED_BEFORE_READBACK")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=sorted(opening_draft.SCOPES), required=True)
    args = parser.parse_args()
    try:
        result = propose(args.scope)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
