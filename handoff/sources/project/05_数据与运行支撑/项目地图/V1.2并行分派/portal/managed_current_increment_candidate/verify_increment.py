"""Verify the opening-target candidate in a private copy of the native book."""

from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

import managed_increment as candidate
from managed_increment import HERE, ENGINE_ROOT, native, managed_opening as opening, replay, engine
from domains.historical_performance import managed_close_once
from domains.data_support import close_batches
from domains.user_config.store import ACCOUNT, SimulationPolicies
from performance import document, instant


BASE = HERE.parent / "current_opening_candidate/acceptance-1lk7gf4c"
ACTUAL_QUOTES = ENGINE_ROOT / "local/data_support/quote_batches.sqlite3"
SESSION = "2026-12-07"
OPEN = "2026-12-07T14:30:00Z"
RECEIPT_CLOCK = "2026-12-07T14:30:03Z"
SECURITY = "SHARADAR:198508"
EXECUTABLE = "100"


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def write(path, body):
    with path.open("x", encoding="utf8") as file:
        json.dump(body, file, indent=2)
        file.write("\n")
    return path


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": pin(path)}


def reject(call, reason):
    try:
        call()
    except ValueError as error:
        assert str(error) == reason, str(error)
        return reason
    raise AssertionError("expected " + reason)


def chain_adapter(root):
    source = Path(native.__file__)
    mirror = root / source.name
    shutil.copyfile(source, mirror)
    subprocess.run(["patch", "--silent", str(mirror)], input=(HERE / "managed_close_adapter.patch").read_bytes(),
                   check=True, cwd=root)
    patched = mirror.read_text()
    exec(patched[patched.index("def read_chain("):patched.index("def context(")], native.__dict__)
    native.MANAGED_INCREMENT_READER = True
    sys.modules["domains.user_config.managed_increment"] = candidate


def setup(root, *, cap, received="2026-12-07T14:30:02Z", stale=False, open_execution_policy=None,
          funding_settings=None, target_weight="0.50"):
    root.mkdir()
    state = root / "state"
    state.mkdir()
    store = SimulationPolicies(state / "policies.sqlite3")
    store.initialize()
    copied = replay.shared_store(BASE / "before_commit/state/policies.sqlite3")
    with copied.transaction() as existing:
        policies = {policy["config_id"]: policy for policy in copied.read_owner(existing, "config", ACCOUNT)}
    original = read(BASE / "real_quotes_through_existing_engines/plan-main.json")
    config = original["candidate"]["config"]
    seed = original["candidate"]["events"][0]
    if funding_settings is not None:
        policy = policies[config["portal_policy"]["config_id"]]
        draft = policies[policy["draft_id"]]
        draft.update(funding_settings)
        policy.update(funding_settings)
        policy["confirmation"]["draft_sha256"] = document(draft)[1]
        config["portal_policy"].update(sha256=document(policy)[1], configuration=policy)
        seed["cash"] = str(engine.dollars(engine.decimal(policy["budget"])))
        seed.pop("ledger_id")
        seed["ledger_id"] = engine.hash_body(seed)
    with store.transaction(write=True) as private:
        for policy in policies.values():
            store.put(private, "config", policy["config_id"], ACCOUNT, policy)
    if open_execution_policy is not None:
        config["open_execution_policy"] = open_execution_policy
    settle = {"as_of": "2026-12-04T21:00:00Z", "cash": seed["cash"], "event_upper_seq": 1,
              "fees_to_date": "0.00", "kind": "settle", "positions": {}, "previous_ledger_id": seed["ledger_id"]}
    settle["ledger_id"] = engine.hash_body(settle)
    packet = {"config": config, "events": [seed, settle]}
    run = engine.hash_body(packet)
    authority = read(BASE / "real_quotes_through_existing_engines/registry-main.json")
    approved = authority["runs"].pop(original["run_id"])
    approved["config_sha256"] = document(config)[1]
    approved["policy_sha256"] = config["portal_policy"]["sha256"]
    source = write(root / "settlement.json", {
        "schema": opening.SOURCE_SCHEMA, "scope": opening.CONTROL_SOURCE, "run_id": run,
        "session_date": "2026-12-04", "market_as_of": settle["as_of"], "received_at": "2026-12-04T21:00:01Z",
        "ledger_snapshot_id": settle["ledger_id"],
    })
    plan = write(root / "opening-plan.json", {
        "schema": opening.PLAN_SCHEMA, "run_id": run, "first_session": SESSION,
        "candidate": packet, "settlement_source": ref(source),
    })
    approved["opening_admission"] = {"plan_sha256": pin(plan), "settlement_source": ref(source),
                                     "authorized_at": "2026-12-04T21:00:02Z"}
    approved["native_snapshot_ids"] = {"0": seed["ledger_id"], "1": settle["ledger_id"]}
    approved["opening_baseline"] = {"session_date": "2026-12-04", "ledger_snapshot_id": settle["ledger_id"],
                                    "event_upper_seq": settle["event_upper_seq"]}
    target = {"schema": candidate.TARGET_SCHEMA, "publisher": "02", "scope": candidate.CONTROL,
              "run_id": run, "expected_ledger_id": seed["ledger_id"] if stale else settle["ledger_id"],
              "expected_event_upper_seq": settle["event_upper_seq"], "strategy_id": config["strategy_id"],
              "account_id": config["account_id"], "policy_id": approved["policy_id"],
              "policy_sha256": approved["policy_sha256"], "currency": "USD", "asset_class": "common_stock",
              "session_date": SESSION, "decision_at": "2026-12-07T14:29:00Z", "earliest_execution_at": OPEN,
              "expires_at": "2026-12-07T14:35:00Z", "weights": {SECURITY: target_weight},
              "cash_weight": str(1 - engine.decimal(target_weight)),
              "price_limits": {SECURITY: {"buy_cap": cap}}, "fee_cap": "1.00"}
    target_id = engine.hash_body(target)
    target_ref = ref(write(root / "02-target.json", target))
    quote_ref = ref(write(root / "05-execution-evidence.json", {
        "schema": candidate.INPUT_SCHEMA, "publisher": "05", "scope": candidate.CONTROL, "currency": "USD",
        "run_id": run, "target_id": target_id, "session_date": SESSION, "price_use": "raw_open_execution",
        "observed_at": OPEN, "received_at": received,
        "quotes": {SECURITY: {"raw_open": EXECUTABLE, "executable_quantity": "50"}},
    }))
    approved["increment_catalog"] = ref(write(root / "increment-catalog.json", {
        "schema": candidate.CATALOG_SCHEMA, "scope": candidate.CONTROL, "run_id": run,
        "sessions": {SESSION: {"target_id": target_id, "target": target_ref, "market": quote_ref,
                               "target_received_at": "2026-12-07T14:29:01Z"}},
    }))
    authority["runs"][run] = approved
    return state, write(root / "authority.json", authority), plan, run, target_id


def test_case(root, *, cap, received_utc=None, expected_error=None, stale=False):
    cases = setup(root, cap=cap, stale=stale, **({"received": received_utc} if received_utc else {}))
    state, registry, plan, run, target_id = cases
    now = [instant("2026-12-04T21:00:03Z")]
    shared = replay.shared_store

    def controlled_store(path):
        store = shared(path)
        store.clock = lambda: now[0]
        return store

    def receive():
        return candidate.receive(state, run, SESSION, target_id,
                                 control_registry=registry, control_sha=pin(registry))

    with patch.object(opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: now[0]), \
            patch.object(replay, "shared_store", controlled_store):
        opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry, registry_sha256=pin(registry))
        with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)):
            now[0] = instant(RECEIPT_CLOCK)
            if expected_error:
                return {"error": reject(receive, expected_error)}
            rollback = None
            if cap == "100":
                context = native.context

                def fault_after_staging(store, db, *args):
                    output = context(store, db, *args)
                    if len(output[2]) == 3:
                        raise ValueError("ISOLATED_FAILURE_AFTER_EVENT_AND_RECEIPT")
                    return output

                with patch.object(native, "context", fault_after_staging):
                    failure = reject(receive, "ISOLATED_FAILURE_AFTER_EVENT_AND_RECEIPT")
                private = replay.shared_store(state / "policies.sqlite3")
                with private.transaction() as db:
                    total, = db.execute("SELECT count(*) FROM portfolio_events WHERE run_id=?", (run,)).fetchone()
                    receipt = private.read_record(db, candidate.RECEIPT_KIND, f"{run}/{target_id}", required=False)
                    assert total == 2 and receipt is None
                rollback = {"failure": failure, "events_after_rollback": total, "receipts_after_rollback": 0}
            result = receive()
            now[0] = instant("2026-12-07T14:36:00Z")
            assert receive() == {"status": "replayed", "receipt": result["receipt"]}
            store = replay.shared_store(state / "policies.sqlite3")
            approved = native.registry()["runs"][run]
            calendar = native.sessions(native.registry()["calendar"], include_previous=True)
            with store.transaction() as db:
                _, _, chain, _ = native.context(store, db, run, approved["policy_id"], approved, calendar)
                if cap == "99":
                    assert result["status"] == "risk_rejected" and len(chain) == 2
                    assert result["receipt"]["risk"]["reason"] == "MANAGED_TARGET_EXECUTION_PRICE_LIMIT"
                    return {"risk_rejection": result, "events": len(chain)}
                event = chain[-1]
                assert result["status"] == "admitted" and len(chain) == 3
                assert event["previous_ledger_id"] == chain[-2]["ledger_id"]
                assert event["recorded_at"] == RECEIPT_CLOCK and event["as_of"] == OPEN
                assert event["cash"] == "599.60" and event["positions"] == {SECURITY: "4"}
                assert event["fees_to_date"] == "0.40"
            with replay.transaction(store) as db:
                zeroed = {key: value for key, value in event.items() if key != "ledger_id"} | {"cash": "1000.00"}
                db.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=?",
                           (engine.encoded(zeroed | {"ledger_id": engine.hash_body(zeroed)}), run, 2))
                tamper = reject(lambda: native.context(store, db, run, approved["policy_id"], approved, calendar),
                                "MANAGED_TARGET_ATOMIC_RECEIPT_OR_EXECUTION_MISMATCH")
                db.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=?",
                           (engine.encoded(event), run, 2))
    with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)):
        (state / "data_support").mkdir()
        private_quotes = state / "data_support/quote_batches.sqlite3"
        shutil.copyfile(ACTUAL_QUOTES, private_quotes)
        source = close_batches.authority()["source_id"]
        result_close = managed_close_once.run_once(state, run, date.fromisoformat(SESSION), source,
                                                    "2026-12-08T05:57:34.992972Z", isolated=True)
        assert result_close["status"] == "completed", result_close
        assert result_close["native_close"]["event_upper_seq"] == event["event_upper_seq"] + 1
        assert result_close["daily_report"]["ledger_snapshot_id"] == result_close["native_close"]["ledger_snapshot_id"]
    return {"intake": result, "rollback": rollback, "event": event, "tamper_rejection": tamper, "original_close": result_close,
            "actual_close_quotes_checksum_matches_private_copy": pin(private_quotes) == pin(ACTUAL_QUOTES)}


def verify(root):
    originals = [Path(native.__file__), Path(opening.__file__), native.REGISTRY, ACTUAL_QUOTES]
    checksums = {str(path): pin(path) for path in originals}
    chain_adapter(root)
    current = reject(lambda: candidate.receive(opening.LOCAL_STATE, "0" * 64, SESSION, "1" * 64, preflight=True),
                     "MANAGED_TARGET_NO_APPROVED_CURRENT_RUN")
    success = test_case(root / "full_open", cap="100")
    risk = test_case(root / "risk_denied", cap="99")
    late = test_case(root / "late_quote", cap="100", received_utc="2026-12-07T14:30:04Z",
                     expected_error="MANAGED_TARGET_CLOCK_OR_SOURCE_VISIBILITY")
    stale = test_case(root / "stale_snapshot", cap="100", stale=True, expected_error="MANAGED_TARGET_STALE_LEDGER")
    assert checksums == {str(path): pin(path) for path in originals}
    return {"status": "PASS_ISOLATED_MANAGED_TARGET_AND_ORIGINAL_CLOSE", "current_production_probe": current,
            "isolated_simulation_clock": True, "full_open": success, "risk_denied": risk,
            "late_quote": late, "stale_snapshot": stale, "source_checksums_unchanged": checksums,
            "production_writes": 0, "live_orders": 0, "external_calls": 0}


if __name__ == "__main__":
    root = Path(mkdtemp(prefix="acceptance-", dir=HERE))
    print(write(root / "RESULT.json", verify(root)))
