"""Exercise isolated authority, exact native settlement and the original close consumers."""

import argparse
from copy import deepcopy
from datetime import date, datetime, timedelta
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_opening as candidate
from domains.user_config.managed_opening import CANONICAL_REGISTRY, CONTROL_SOURCE, native, replay
from domains.data_support import close_batches
from domains.historical_performance import managed_close, managed_close_once
from domains.user_config.store import ACCOUNT, SimulationPolicies
from performance import document, instant

ORIGINAL = HERE.parent / "wave33/moderator_current_status_d0e71lkc"
AUDIT = HERE.parent / "moderator_current_chain_audit_20261209/audit_current.py"
ACTUAL_QUOTES = ENGINE / "local/data_support/quote_batches.sqlite3"
ACTUAL_POLICY_DB = ENGINE / "local/policies.sqlite3"
QUOTE_CUTOFF = "2026-12-08T05:57:34.992972Z"
hash_body = native.engine.hash_body


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def write(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return path


def read(path):
    return json.loads(path.read_bytes())


def rejected(operation, reason):
    try:
        operation()
    except ValueError as error:
        assert getattr(error, "code", str(error)) == reason, str(error)
    else:
        raise AssertionError("Expected rejection " + reason)
    return reason


def make_case(root, *, first, baseline, suffix="main", prepare_state=True, scope=native.CONTROL):
    state = root / "state"
    if prepare_state:
        state.mkdir(parents=True)
    prior_db = replay.shared_store(ORIGINAL / "private/policies.sqlite3")
    with prior_db.transaction() as db:
        configs = prior_db.read_owner(db, "config", ACCOUNT)
        raw_cfg, = db.execute("SELECT config FROM portfolio_runs").fetchone()
        prior_events = [json.loads(body) for (body,) in db.execute("SELECT snapshot FROM portfolio_events ORDER BY seq LIMIT 3")]
    original_config = json.loads(raw_cfg)
    policies = deepcopy(configs)
    for policy in policies:
        # These historical clocks belong only to this explicit synthetic settlement control.
        for clock in ("saved_at", "effective_at"):
            if policy.get(clock):
                policy[clock] = policy[clock].replace("2026-12-04", baseline)
    effective, = (policy for policy in policies if policy["status"] == "effective")
    original_config["portal_policy"] = {
        "config_id": effective["config_id"], "sha256": document(effective)[1], "configuration": effective,
    }
    original_config["scope"] = scope
    if suffix == "alternate":
        original_config["fee_bps"] = "9"
    events = []
    for event in prior_events:
        rest = {k: v for k, v in event.items() if k != "ledger_id"}
        rest |= {"as_of": rest["as_of"].replace("2026-12-04", baseline),
                 "previous_ledger_id": events[-1]["ledger_id"] if events else None}
        events.append(rest | {"ledger_id": hash_body(rest)})
    configuration = {"config": original_config, "events": events}
    run = hash_body(configuration)
    opening = events[-1]
    main_authority = native.registry()
    received_at = replay.now().isoformat()
    source_path = write(root / f"settlement-{suffix}.json", {
        "schema": candidate.SOURCE_SCHEMA, "scope": CONTROL_SOURCE, "run_id": run, "session_date": baseline,
        "market_as_of": opening["as_of"], "received_at": received_at, "ledger_snapshot_id": opening["ledger_id"],
    })
    source_ref = {"path": str(source_path.relative_to(replay.PROJECT)), "sha256": pin(source_path)}
    plan = write(root / f"plan-{suffix}.json", {
        "schema": candidate.PLAN_SCHEMA, "run_id": run, "first_session": first,
        "candidate": configuration, "settlement_source": source_ref,
    })
    sealed_policy = original_config["portal_policy"]
    approved = {
        "source_scope": scope, "policy_scope": effective["strategy_id"], "policy_id": sealed_policy["config_id"],
        "policy_sha256": sealed_policy["sha256"], "config_sha256": document(original_config)[1],
        "opening_baseline": {"session_date": baseline, "event_upper_seq": opening["event_upper_seq"],
                             "ledger_snapshot_id": opening["ledger_id"]},
        "native_snapshot_ids": {str(event["event_upper_seq"]): event["ledger_id"] for event in events},
        "opening_admission": {"plan_sha256": pin(plan), "settlement_source": source_ref,
                              "authorized_at": replay.now().isoformat()},
    }
    registry = write(root / f"registry-{suffix}.json", {
        "schema": main_authority["schema"], "scope": CONTROL_SOURCE, "calendar": main_authority["calendar"],
        "runs": {run: approved},
    })
    if prepare_state:
        store = SimulationPolicies(state / "policies.sqlite3")
        store.initialize()
        with store.transaction(write=True) as db:
            for policy in policies:
                store.put(db, "config", policy["config_id"], ACCOUNT, policy)
    return state, plan, registry, run


def bindings(state, plan, registry):
    return state, plan, {"plan_sha256": pin(plan), "approved_registry_path": registry,
                         "registry_sha256": pin(registry)}


def execute(state, plan, registry):
    _, _, keys = bindings(state, plan, registry)
    return candidate.admit(state, plan, **keys)


def prepare(state, plan, registry):
    _, _, keys = bindings(state, plan, registry)
    return candidate.prepare(state, plan, **keys)


def crash_worker(mode, state, plan, registry):
    assert os.getpid() == os.getpgrp() and state.resolve() == state and state.is_relative_to(HERE)
    if mode == "before_commit":
        original = native.context

        def validated(*args, **kwargs):
            original(*args, **kwargs)
            os.kill(os.getpid(), signal.SIGKILL)

        with patch.object(native, "context", validated):
            execute(state, plan, registry)
    else:
        assert mode == "after_commit" and execute(state, plan, registry)["status"] == "admitted"
        os.kill(os.getpid(), signal.SIGKILL)
    raise AssertionError("Crash was not injected")


def crash(mode, state, plan, registry):
    proc = subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()), "crash", mode, str(state), str(plan), str(registry)],
                          start_new_session=True, capture_output=True, text=True, timeout=20)
    assert proc.returncode == -signal.SIGKILL, proc.stderr
    with replay.shared_store(state / "policies.sqlite3").transaction() as db:
        native_exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='portfolio_runs'").fetchone()
        receipts = db.execute("SELECT count(*) FROM portal_records WHERE kind=?", (candidate.KIND,)).fetchone()[0]
        assert bool(native_exists) == receipts == (mode == "after_commit")
    result = execute(state, plan, registry)
    assert result["status"] == ("admitted" if mode == "before_commit" else "replayed")
    assert execute(state, plan, registry)["receipt"] == result["receipt"]
    return {"process_exit": proc.returncode, "durable_before_retry": receipts, "on_retry": result["status"]}


def exact_portal():
    spec = importlib.util.spec_from_file_location("_current_opening_original_portal", AUDIT)
    service = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(service)
    return service


def canonical_consumers(state, registry_path, run, admission):
    auth = read(registry_path)["runs"][run]
    policy_id = auth["policy_id"]
    core = read(registry_path)["calendar"]
    closes = native.sessions(core, include_previous=True)
    source = close_batches.authority()["source_id"]
    (state / "data_support").mkdir()
    shutil.copyfile(ACTUAL_QUOTES, state / "data_support/quote_batches.sqlite3")
    with patch.multiple(native, REGISTRY=registry_path, REGISTRY_SHA=pin(registry_path)):
        store = replay.shared_store(state / "policies.sqlite3")
        once = managed_close_once.run_once(state, run, date(2026, 12, 7), source, QUOTE_CUTOFF, isolated=True)
        assert once["status"] == "completed", once
        report = once["daily_report"]
        day = managed_close.read(state, run, once["strategy"], "2026-12-07", report["registered_at"])
        first = native.finish(store, run, "2026-12-07", closes["2026-12-07"], policy_id,
                              auth["opening_baseline"]["ledger_snapshot_id"], read_only=True)["receipt"]
        assert instant(first["recorded_at"]) >= instant(admission["admitted_at"]) > instant(QUOTE_CUTOFF)
        assert first["previous_session_date"] == "2026-12-04" and first["previous_close_ledger_id"] == auth["opening_baseline"]["ledger_snapshot_id"]
        assert once["native_close"]["ledger_snapshot_id"] == first["ledger_snapshot_id"]
        assert day["source_run_id"] == run and day["ledger_snapshot_id"] == once["native_close"]["ledger_snapshot_id"]
        portal = exact_portal()
        scope = {"strategy": once["strategy"], "date": "2026-12-07", "managed_run": run}
        with portal.serve(state) as base:
            unadmitted_status, unadmitted = portal.get(
                base, "/api/research-close", **scope, period="day",
                reported_at=(datetime.fromisoformat(admission["admitted_at"]) - timedelta(microseconds=1)).isoformat())
            before_status, before = portal.get(base, "/api/research-close", **scope, period="day",
                                               reported_at=(datetime.fromisoformat(report["registered_at"]) - timedelta(microseconds=1)).isoformat())
            day_status, actual = portal.get(base, "/api/research-close", **scope, period="day", reported_at=report["registered_at"])
            week_status, week = portal.get(base, "/api/research-close", **scope, period="week", reported_at=report["registered_at"])
        assert unadmitted_status == before_status == day_status == week_status == 200
        assert unadmitted["reason"] == "managed_native_close_not_visible", unadmitted["reason"]
        assert before["reason"] == "managed_daily_report_not_visible"
        assert actual["managed_close"] == day and actual["ledger_event_upper_seq"] == once["native_close"]["event_upper_seq"]
        assert week["managed_week"]["source_run_id"] == run
        assert week["missing_sessions"] == [f"2026-12-{d:02d}" for d in range(8, 12)], week["missing_sessions"]
    return {"run_id": run, "verified_previous_session_settle_id": first["previous_close_ledger_id"],
            "cash_equity_close_snapshot_id": actual["ledger_snapshot_id"], "event_upper_seq": actual["ledger_event_upper_seq"],
            "original_04_receipt_id": report["receipt_id"], "original_04_report_id": report["report_id"],
            "original_04_quote_cutoff": report["quote_cutoff"], "original_04_registered_at": report["registered_at"],
            "latest_close_native_03_recorded_at": once["native_close"]["recorded_at"],
            "portal_before_opening_admission": unadmitted["reason"],
            "portal_prior_microsecond": before["reason"], "portal_daily": actual["status"],
            "portal_weekly": week["status"], "weekly_missing_daily_sessions": week["missing_sessions"],
            "source_proof": {"dedicated_private_quote_store_equal_to_actual": pin(ACTUAL_QUOTES) ==
                             pin(state / "data_support/quote_batches.sqlite3")}}


def verify(root):
    official_inputs = [CANONICAL_REGISTRY, ACTUAL_POLICY_DB, ACTUAL_QUOTES, ORIGINAL / "private/policies.sqlite3"]
    seeds = {str(p): pin(p) for p in official_inputs}
    outcomes = {}
    for mode in ("before_commit", "after_commit"):
        folder = root / mode
        folder.mkdir()
        state, plan, authority, run = make_case(folder, first="2026-12-07", baseline="2026-12-04")
        outcomes[mode] = crash(mode, state, plan, authority)
    main = root / "real_quotes_through_existing_engines"
    main.mkdir()
    state, plan, authority, run = make_case(main, first="2026-12-07", baseline="2026-12-04")
    actual = execute(state, plan, authority)
    receipt = actual["receipt"]
    assert actual["status"] == "admitted" and execute(state, plan, authority)["receipt"] == receipt
    assert instant(receipt["opening_as_of"]) < instant(receipt["opening_source_received_at"]) <= instant(receipt["admitted_at"])
    _, other, duplicate, _ = make_case(main, first="2026-12-07", baseline="2026-12-04", prepare_state=False, suffix="alternate")
    failures = [rejected(lambda: execute(state, other, duplicate), "OPENING_SESSION_ALREADY_OWNED")]
    bad = read(authority)
    bad["runs"][run]["opening_baseline"]["session_date"] = "2026-12-02"
    wrong_day = write(main / "wrong-prior-session.json", bad)
    failures.append(rejected(lambda: prepare(state, plan, wrong_day), "OPENING_EXACT_PREVIOUS_SETTLED_SESSION_REQUIRED"))
    current = root / "canonical_authority_probe"
    current.mkdir()
    _, purported, impostor, _ = make_case(current, first="2026-12-07", baseline="2026-12-04", scope=native.CURRENT)
    failures.append(rejected(lambda: prepare(ENGINE / "local", purported, CANONICAL_REGISTRY), "OPENING_NO_APPROVED_NATIVE_RUN"))
    failures.append(rejected(lambda: prepare(ENGINE / "local", purported, impostor),
                             "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY"))
    results = canonical_consumers(state, authority, run, receipt)
    assert execute(state, plan, authority)["receipt"] == receipt
    store = replay.shared_store(state / "policies.sqlite3")
    saved_policy = read(plan)["candidate"]["config"]["portal_policy"]["configuration"]
    with store.transaction(write=True) as db:
        now = store.now()
        replacement = saved_policy | {"config_id": "isolated-test-policy-change", "saved_at": now,
                                      "effective_at": now, "budget": "100001.00"}
        store.put(db, "config", replacement["config_id"], ACCOUNT, replacement)
    failures.append(rejected(lambda: execute(state, plan, authority), "POLICY_VERSION_CHANGED"))
    with store.transaction(write=True) as db:
        now = store.now()
        withdrawal = {"config_id": "isolated-test-withdrawal", "strategy_id": "value", "mode": "paper_simulation",
                      "status": "withdrawn", "saved_at": now, "effective_at": now}
        store.put(db, "config", withdrawal["config_id"], ACCOUNT, withdrawal)
    failures.append(rejected(lambda: execute(state, plan, authority), "POLICY_NOT_AVAILABLE"))
    assert seeds == {str(p): pin(p) for p in official_inputs}
    return {"status": "PASS_ISOLATED_OPENING_ADMISSION_AND_ORIGINAL_CLOSE_READBACK", "private_workspace": str(root),
            "native_opening_receipt": receipt, "interruption_recovery": outcomes, "verified_rejections": failures,
            "original_03_04_portal": results, "canonical_inputs_verified_unchanged": seeds,
            "production_writes": 0, "new_production_approvals": 0, "orders": 0, "external_calls": 0}


if __name__ == "__main__":
    if len(sys.argv) == 6 and sys.argv[1] == "crash":
        crash_worker(sys.argv[2], *(Path(p) for p in sys.argv[3:]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.parse_args()
        work = Path(mkdtemp(prefix="acceptance-", dir=HERE))
        data = verify(work)
        write(work / "RESULT.json", data)
        print(work / "RESULT.json")
