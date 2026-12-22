"""Build a cash-only same-book opening in isolated project state."""
from datetime import timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_close as native, managed_opening as opening, managed_open_sources as sources, replay
from performance import document, instant, require, timestamp

INTENT = "03_opening_cash_intent_candidate"
SETTLED = "03_opening_cash_settlement_candidate"
SCOPES = {"value", "short_term", "combined"}


def isolated_state(path):
    require(path.is_absolute() and path.resolve() == path and path.is_relative_to(HERE)
            and path != opening.LOCAL_STATE and path.is_dir(), "COLD_START_ISOLATED_STATE_REQUIRED")
    return replay.shared_store(path / "policies.sqlite3")


def now_text(clock):
    at = clock()
    require(at.utcoffset() is not None, "COLD_START_CLOCK_OFFSET_REQUIRED")
    return timestamp(at.astimezone(timezone.utc).isoformat())


def cash_amount(value):
    cash = native.engine.decimal(value)
    require(cash > 0 and cash == native.engine.dollars(cash), "COLD_START_POSITIVE_USD_CENTS_REQUIRED")
    return f"{cash:.2f}"


def choose_dates(first_session, captured_at):
    cal = native.registry()["calendar"]
    opens_at, closes = sources.session_times(cal, first_session)
    days = list(closes)
    previous = days[days.index(first_session) - 1]
    next_future_close = next((day for day in days if instant(closes[day]) > instant(captured_at)), None)
    require(previous == next_future_close, "COLD_START_FIRST_SESSION_MUST_FOLLOW_NEXT_FUTURE_CLOSE")
    return {"calendar": cal, "baseline_session": previous, "baseline_close": closes[previous],
            "first_session": first_session, "first_open": opens_at, "first_close": closes[first_session]}


def capture(state, *, strategy, expected_policy_id, initial_cash, fee_bps, first_session, first_decision_at,
            strategy_id=None, clock=replay.now):
    """Reserve one control intent per account, strategy and first session."""
    store = isolated_state(state)
    strategy_id = strategy if strategy_id is None else strategy_id
    require(strategy in SCOPES and isinstance(expected_policy_id, str) and expected_policy_id
            and type(fee_bps) is int and 0 <= fee_bps <= 100, "COLD_START_EXACT_POLICY_AND_FEE_REQUIRED")
    require(isinstance(strategy_id, str) and bool(strategy_id) and strategy_id.strip() == strategy_id,
            "COLD_START_EXACT_STRATEGY_ID_REQUIRED")
    amount = cash_amount(initial_cash)
    decision_at = timestamp(first_decision_at)
    owner = document([replay.ACCOUNT, strategy, strategy_id, first_session])[1]
    requested = {"policy_id": expected_policy_id, "initial_cash": amount, "fee_bps": fee_bps,
                 "first_session": first_session, "first_decision_at": decision_at}
    with replay.transaction(store) as db:
        at = now_text(clock)
        dates = choose_dates(first_session, at)
        require(instant(dates["baseline_close"]) < instant(decision_at) < instant(dates["first_open"]),
                "COLD_START_DECISION_OUTSIDE_BETWEEN_SESSION_WINDOW")
        policy = replay.effective(store, db, strategy, at)
        require(policy["config_id"] == expected_policy_id, "COLD_START_POLICY_ID_CHANGED")
        require(native.engine.decimal(amount) <= native.engine.decimal(policy["budget"]), "COLD_START_CASH_ABOVE_POLICY")
        old = store.read_record(db, INTENT, owner, required=False)
        if old is not None:
            require(old["request"] == requested and old.get("strategy_id", old["strategy"]) == strategy_id
                    and old["policy_sha256"] == document(policy)[1],
                    "COLD_START_FIRST_SESSION_ALREADY_RESERVED_WITH_DIFFERENT_INPUT")
            return old
        intent = {"owner": owner, "scope": opening.CONTROL_SOURCE, "strategy": strategy, "strategy_id": strategy_id,
                  "request": requested,
                  "captured_at": at, "policy": policy, "policy_sha256": document(policy)[1], **dates}
        store.put(db, INTENT, owner, owner, intent)
        return intent


def snapshot(seq, kind, as_of, recorded_at, previous, cash):
    body = {"kind": kind, "event_upper_seq": seq, "as_of": as_of, "recorded_at": recorded_at,
            "previous_ledger_id": previous, "cash": cash, "positions": {}, "fees_to_date": "0.00",
            "marks": {}, "marks_ref": None, "nav_exact": cash}
    return body | {"ledger_id": native.engine.hash_body(body)}


def check_reentry(store, db, intent, at):
    require(instant(at) < instant(intent["request"]["first_decision_at"]),
            "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
    require(native.registry()["calendar"] == intent["calendar"], "COLD_START_CALENDAR_RELEASE_CHANGED")
    for cutoff in (intent["captured_at"], intent["baseline_close"], at):
        replay.effective(store, db, intent["strategy"], cutoff, expected=intent["policy"])


def settle(state, owner, *, clock=replay.now):
    """Seal a private cash-only settlement only after the actual baseline close."""
    store = isolated_state(state)
    with replay.transaction(store) as db:
        intent = store.read_record(db, INTENT, owner)
        at = now_text(clock)
        require(instant(intent["captured_at"]) < instant(intent["baseline_close"]) <= instant(at),
                "COLD_START_WAIT_FOR_ACTUAL_BASELINE_CLOSE")
        check_reentry(store, db, intent, at)
        saved = store.read_record(db, SETTLED, owner, required=False)
        if saved is not None:
            return saved
        initial = snapshot(0, "initial_cash", intent["captured_at"], intent["captured_at"], None,
                           intent["request"]["initial_cash"])
        closing = snapshot(1, "settle", intent["baseline_close"], at, initial["ledger_id"], initial["cash"])
        config = {"scope": native.CONTROL, "asset_class": "common_stock", "currency": "USD", "mode": replay.MODE,
                  "account_id": replay.ACCOUNT, "strategy_id": intent.get("strategy_id", intent["strategy"]),
                  "fee_bps": intent["request"]["fee_bps"],
                  "portal_policy": {"config_id": intent["policy"]["config_id"], "sha256": intent["policy_sha256"],
                                    "configuration": intent["policy"]}}
        candidate = {"config": config, "events": [initial, closing]}
        run = native.engine.hash_body(candidate)
        scope = {"schema": opening.SOURCE_SCHEMA, "scope": opening.CONTROL_SOURCE, "run_id": run,
                 "session_date": intent["baseline_session"], "ledger_snapshot_id": closing["ledger_id"],
                 "market_as_of": closing["as_of"], "received_at": at}
        saved = {"owner": owner, "candidate": candidate, "source": scope, "run_id": run, "sealed_at": at}
        store.put(db, SETTLED, owner, owner, saved)
        return saved


def immutable_json(directory, prefix, data):
    raw = (json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
    digest = sha256(raw).hexdigest()
    path = directory / f"{prefix}-{digest}.json"
    handle = NamedTemporaryFile(dir=directory, prefix=".candidate-", delete=False)
    temp = Path(handle.name)
    try:
        with handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temp, path)
        except FileExistsError:
            require(path.resolve() == path and path.read_bytes() == raw, "COLD_START_IMMUTABLE_ARTIFACT_DRIFT")
    finally:
        temp.unlink()
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": digest}


def bundle(state, owner, directory, *, clock=replay.now):
    """Return original plan shape and an incomplete control-only registration row."""
    store = isolated_state(state)
    require(directory.is_absolute() and directory.resolve() == directory and directory.is_relative_to(HERE)
            and directory.is_dir(), "COLD_START_ISOLATED_OUTPUT_REQUIRED")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        intent = store.read_record(db, INTENT, owner)
        settled = store.read_record(db, SETTLED, owner)
        at = now_text(clock)
        require(instant(settled["sealed_at"]) <= instant(at), "COLD_START_SOURCE_NOT_YET_VISIBLE")
        check_reentry(store, db, intent, at)
    source_ref = immutable_json(directory, "settlement", settled["source"])
    plan = {"schema": opening.PLAN_SCHEMA, "run_id": settled["run_id"], "first_session": intent["first_session"],
            "candidate": settled["candidate"], "settlement_source": source_ref}
    plan_ref = immutable_json(directory, "plan", plan)
    config, events = (settled["candidate"][name] for name in ("config", "events"))
    require(config["strategy_id"] == intent.get("strategy_id", intent["strategy"]),
            "COLD_START_SETTLED_STRATEGY_ID_DRIFT")
    expected = {"source_scope": native.CONTROL, "policy_scope": intent["strategy"], "strategy_id": config["strategy_id"],
                "policy_id": intent["policy"]["config_id"], "policy_sha256": intent["policy_sha256"],
                "config_sha256": document(config)[1],
                "opening_baseline": {"session_date": intent["baseline_session"], "event_upper_seq": events[-1]["event_upper_seq"],
                                     "ledger_snapshot_id": events[-1]["ledger_id"]},
                "native_snapshot_ids": {str(event["event_upper_seq"]): event["ledger_id"] for event in events},
                "opening_admission": {"plan_sha256": plan_ref["sha256"], "settlement_source": source_ref}}
    return {"scope": opening.CONTROL_SOURCE, "status": "WAIT_INDEPENDENT_APPROVAL", "run_id": settled["run_id"],
            "plan": plan_ref, "unapproved_registration_fields": expected}


def existing_approval_window(state, owner, run_id, authorized_at, *, clock=replay.now):
    """Check times after an external verifier has authenticated the supplied approval."""
    store = isolated_state(state)
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        intent = store.read_record(db, INTENT, owner)
        settled = store.read_record(db, SETTLED, owner)
        at = now_text(clock)
        require(run_id == settled["run_id"] and instant(settled["sealed_at"]) <= instant(authorized_at) <= instant(at),
                "COLD_START_WRONG_RUN_OR_APPROVAL_CLOCK")
        check_reentry(store, db, intent, at)
        return {"status": "CONTROL_CLOCKS_VALIDATED", "run_id": run_id, "as_of": at,
                "first_decision_at": intent["request"]["first_decision_at"]}
