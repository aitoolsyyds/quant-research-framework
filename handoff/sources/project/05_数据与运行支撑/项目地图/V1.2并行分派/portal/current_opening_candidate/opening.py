"""Receive an already approved native opening run without creating authority."""

import argparse
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
CANONICAL_REGISTRY = ENGINE / "domains/user_config/managed_close_registry.json"
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_close as native
from domains.user_config import replay
from domains.user_config.store import ACCOUNT, MODE
from historical_portfolio import hash_body
from performance import document, instant, require, timestamp

PLAN_SCHEMA = "03.managed_opening_plan.v1"
SOURCE_SCHEMA = "03.opening_settlement_source.v1"
REGISTRY_SCHEMA = "03.managed_daily_close.registry.v1"
KIND = "03_managed_opening_admission"
REAL_SOURCE = "approved_native_settlement"
CONTROL_SOURCE = "isolated_synthetic_test_only"


def pinned_json(path, expected):
    require(path.is_absolute() and path.resolve() == path and path.is_file() and
            path.is_relative_to(replay.PROJECT) and native.DIGEST.fullmatch(expected),
            "OPENING_PINNED_PROJECT_FILE_REQUIRED")
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == expected, "OPENING_FILE_DIGEST_DRIFT")
    return json.loads(raw)


def selected_authority(registry_path, registry_sha, scope):
    if scope == native.CURRENT:
        require(registry_path == native.REGISTRY == CANONICAL_REGISTRY and registry_sha == native.REGISTRY_SHA,
                "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
        return native.registry(), REAL_SOURCE
    require(scope == native.CONTROL and registry_path.is_relative_to(HERE) and registry_path != CANONICAL_REGISTRY,
            "OPENING_CONTROL_REQUIRES_ISOLATED_AUTHORITY")
    registry = pinned_json(registry_path, registry_sha)
    require(registry["schema"] == REGISTRY_SCHEMA and registry.get("scope") == CONTROL_SOURCE and
            registry["calendar"] == native.registry()["calendar"], "OPENING_ISOLATED_AUTHORITY_SCOPE_OR_CALENDAR")
    return registry, CONTROL_SOURCE


def prepare(state_dir, native_plan_path, *, plan_sha256, approved_registry_path, registry_sha256):
    """Validate supplied evidence and derive the only permitted native opening."""
    require(not state_dir.is_symlink() and state_dir.resolve() == state_dir and state_dir.is_dir(),
            "OPENING_CANONICAL_STATE_DIRECTORY_REQUIRED")
    plan = pinned_json(native_plan_path, plan_sha256)
    require(set(plan) == {"schema", "run_id", "first_session", "candidate", "settlement_source"} and
            plan["schema"] == PLAN_SCHEMA and set(plan["candidate"]) == {"config", "events"},
            "OPENING_PLAN_SCHEMA_MISMATCH")
    candidate = plan["candidate"]
    config, events = candidate["config"], candidate["events"]
    scope = config["scope"]
    if scope == native.CONTROL:
        require(state_dir.is_relative_to(HERE) and native_plan_path.is_relative_to(HERE),
                "OPENING_CONTROL_PLAN_AND_STATE_MUST_BE_ISOLATED")
    registry, source_kind = selected_authority(approved_registry_path, registry_sha256, scope)
    run = plan["run_id"]
    require(native.DIGEST.fullmatch(run) and run == hash_body(candidate), "OPENING_NATIVE_RUN_ID_MISMATCH")
    approval = registry["runs"].get(run)
    require(approval is not None, "OPENING_NO_APPROVED_NATIVE_RUN")
    authorization = approval.get("opening_admission")
    require(approval["source_scope"] == scope and authorization is not None and
            authorization["plan_sha256"] == plan_sha256 and
            authorization["settlement_source"] == plan["settlement_source"], "OPENING_APPROVAL_INPUT_BINDING_MISMATCH")
    source_ref = plan["settlement_source"]
    source_path = replay.PROJECT / source_ref["path"]
    require(scope != native.CONTROL or source_path.is_relative_to(HERE), "OPENING_CONTROL_SOURCE_MUST_BE_ISOLATED")
    source = pinned_json(source_path, source_ref["sha256"])
    calendar = native.sessions(registry["calendar"], include_previous=True)
    dates = list(calendar)
    first = date.fromisoformat(plan["first_session"]).isoformat()
    require(first == plan["first_session"] and first in dates and dates.index(first) > 0,
            "OPENING_FIRST_TRADING_SESSION_OR_PREVIOUS_UNKNOWN")
    previous = dates[dates.index(first) - 1]
    baseline = approval["opening_baseline"]
    require(bool(events) and baseline["session_date"] == previous and
            baseline["event_upper_seq"] == len(events) - 1 and baseline["ledger_snapshot_id"] == events[-1]["ledger_id"]
            and events[-1]["kind"] == "settle" and timestamp(events[-1]["as_of"]) == calendar[previous],
            "OPENING_EXACT_PREVIOUS_SETTLED_SESSION_REQUIRED")
    require(source["schema"] == SOURCE_SCHEMA and source["scope"] == source_kind and
            source["run_id"] == run and source["session_date"] == previous and source["ledger_snapshot_id"] ==
            baseline["ledger_snapshot_id"] and source["market_as_of"] == calendar[previous],
            "OPENING_SETTLEMENT_SOURCE_SCOPE_OR_SNAPSHOT_MISMATCH")
    require(instant(source["market_as_of"]) <= instant(source["received_at"]) <=
            instant(authorization["authorized_at"]) <= replay.now(), "OPENING_SOURCE_OR_APPROVAL_CLOCK_INVALID")
    frozen = config["portal_policy"]
    policy = frozen["configuration"]
    require(config["asset_class"] == "common_stock" and config["currency"] == policy["currency"] == "USD" and
            config["account_id"] == ACCOUNT and config["mode"] == MODE and approval["config_sha256"] == document(config)[1]
            and approval["policy_scope"] == policy["strategy_id"] and
            approval["policy_id"] == frozen["config_id"] == policy["config_id"] and
            approval["policy_sha256"] == frozen["sha256"] == document(policy)[1],
            "OPENING_POLICY_ACCOUNT_OR_SCOPE_MISMATCH")
    require(events[0]["kind"] == "initial_cash" and not events[0]["positions"] and
            0 < native.engine.decimal(events[0]["cash"]) <= native.engine.decimal(policy["budget"]) and
            all(event["kind"] in native.NATIVE_KINDS and native.engine.decimal(event["cash"]) >= 0 and
                native.engine.decimal(event["fees_to_date"]) >= 0 and len(event["positions"]) <= policy["max_positions"]
                for event in events), "OPENING_NATIVE_CASH_SCOPE_OR_POSITION_LIMIT_MISMATCH")
    require(approval["native_snapshot_ids"] == {str(i): event["ledger_id"] for i, event in enumerate(events)},
            "OPENING_EXACT_NATIVE_SNAPSHOT_SET_REQUIRED")
    store = replay.shared_store(state_dir / "policies.sqlite3")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        recheck_policy(store, db, approval, policy, calendar[first], calendar[previous], store.now())
    owner = document([ACCOUNT, approval["policy_scope"], config["strategy_id"], first])[1]
    return candidate, approval, calendar, {
        "schema": "03.managed_opening_admission.v1", "run_id": run, "scope": scope,
        "policy_id": approval["policy_id"], "policy_sha256": approval["policy_sha256"],
        "first_session": first, "opening_baseline": baseline, "opening_as_of": calendar[previous],
        "opening_source_received_at": source["received_at"], "authorized_at": authorization["authorized_at"],
        "plan_sha256": plan_sha256, "registry_sha256": registry_sha256,
        "settlement_source_sha256": source_ref["sha256"], "ownership_key": owner,
    }


def recheck_policy(store, db, approval, policy, first_close, opening_close, now):
    replay.effective(store, db, approval["policy_scope"], opening_close, expected=policy)
    replay.effective(store, db, approval["policy_scope"], now, expected=policy)
    if instant(first_close) <= instant(now):
        replay.effective(store, db, approval["policy_scope"], first_close, expected=policy)


def admit(state_dir, native_plan_path, *, plan_sha256, approved_registry_path, registry_sha256):
    candidate, approval, calendar, receipt = prepare(
        state_dir, native_plan_path, plan_sha256=plan_sha256,
        approved_registry_path=approved_registry_path, registry_sha256=registry_sha256,
    )
    # The candidate can read real authority but may mutate only its own sandbox.
    require(state_dir.is_relative_to(HERE) and state_dir != HERE, "OPENING_CANDIDATE_WRITES_ONLY_ISOLATED_STATE")
    store = replay.shared_store(state_dir / "policies.sqlite3")
    run, owner, policy_id = (receipt[key] for key in ("run_id", "ownership_key", "policy_id"))
    expected = candidate["config"]["portal_policy"]["configuration"]
    with replay.transaction(store) as db:
        at = store.now()
        recheck_policy(store, db, approval, expected, calendar[receipt["first_session"]],
                       receipt["opening_as_of"], at)
        previous = store.read_record(db, KIND, run, required=False)
        claimed = store.read_owner(db, KIND, owner)
        if previous is not None:
            require(claimed == [previous] and receipt == {k: v for k, v in previous.items() if k != "admitted_at"} and
                    instant(receipt["authorized_at"]) <= instant(previous["admitted_at"]) <= instant(at),
                    "OPENING_RUN_EVIDENCE_OR_OWNER_DRIFT")
            native.context(store, db, run, policy_id, approval, calendar)
            return {"status": "replayed", "receipt": previous}
        require(not claimed, "OPENING_SESSION_ALREADY_OWNED")
        for statement in replay.TRANSACTION_SCHEMA[:2]:
            db.execute(statement)
        seed = SimpleNamespace(candidate=candidate, events=candidate["events"])
        replay.stage_native(db, seed, run)
        native.context(store, db, run, policy_id, approval, calendar)
        at = store.now()
        recheck_policy(store, db, approval, expected, calendar[receipt["first_session"]],
                       receipt["opening_as_of"], at)
        complete = receipt | {"admitted_at": at}
        require(instant(complete["authorized_at"]) <= instant(at), "OPENING_COMMIT_CLOCK_BEFORE_AUTHORIZATION")
        store.put(db, KIND, run, owner, complete)
    return {"status": "admitted", "receipt": complete}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "admit"))
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--native-plan", type=Path, required=True)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--approved-registry", type=Path, required=True)
    parser.add_argument("--registry-sha256", required=True)
    args = parser.parse_args()
    keys = {"plan_sha256": args.plan_sha256, "approved_registry_path": args.approved_registry,
            "registry_sha256": args.registry_sha256}
    try:
        if args.operation == "prepare":
            _, _, _, receipt = prepare(args.state_dir, args.native_plan, **keys)
            result = {"status": "validated_read_only", "receipt": receipt}
        else:
            result = admit(args.state_dir, args.native_plan, **keys)
    except (ValueError, OSError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
