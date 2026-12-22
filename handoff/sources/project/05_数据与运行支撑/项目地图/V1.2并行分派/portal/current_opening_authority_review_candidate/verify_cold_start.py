"""Exercise the 03 cash-only path with an isolated clock and in-memory control approval."""
from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cold_start as cold

opening, native, replay = cold.opening, cold.native, cold.replay
from domains.user_config.store import SimulationPolicies
from performance import document, instant


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def denies(action, expected):
    try:
        action()
    except (ValueError, KeyError) as error:
        assert getattr(error, "code", str(error)) == expected, str(error)
        return expected
    raise AssertionError("UNEXPECTED_PRIVATE_ACCEPTANCE:" + expected)


def policy(store, scope, clock, max_positions=4):
    settings = {"budget": "1000.00", "currency": "USD", "risk_preference": "isolated fixture",
                "max_order_qty": "4", "max_positions": max_positions, "max_position_pct": "25",
                "max_gross_exposure_pct": "100", "max_drawdown_pct": "20",
                "limit_action": "block_new", "drawdown_action": "pause_and_review"}
    revision = store.state(scope)["revision"]
    draft = store.mutate("draft", scope, revision, "isolated_test_only", settings=settings)
    clock[0] += timedelta(seconds=1)
    return store.mutate("activate", scope, draft["config_id"], "isolated_test_only",
                        draft_id=draft["config_id"], draft_hash=document(draft)[1], confirmed=True)


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    root = Path(mkdtemp(prefix="control-fixture-", dir=HERE))
    baselines = [opening.CANONICAL_REGISTRY, opening.LOCAL_STATE / "policies.sqlite3"]
    original = [digest(path) for path in baselines]

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root)
        if event == "sqlite3.connect":
            address = args[0]
            assert address.startswith(root.as_uri() + "/") or address.startswith(str(root) + "/"), address
        assert not event.startswith(("socket.", "subprocess.", "fcntl."))

    sys.addaudithook(fence)
    calendar = native.registry()["calendar"]
    dates = native.sessions(calendar, include_previous=True)
    baseline, first = "2026-12-09", "2026-12-10"
    baseline_close = instant(dates[baseline])
    first_open = instant(cold.sources.session_times(calendar, first)[0])
    decision = first_open - timedelta(minutes=30)
    clock = [baseline_close - timedelta(hours=5)]
    store = SimulationPolicies(root / "policies.sqlite3", clock=lambda: clock[0])
    store.initialize()
    old_scope, prior_clock = opening.CONTROL_DIR, replay.now
    with patch.object(SimulationPolicies, "now", lambda _: cold.now_text(lambda: clock[0])),          patch.object(replay, "now", lambda: clock[0]), patch.object(opening, "CONTROL_DIR", root):
        value = policy(store, "value", clock)
        clock[0] += timedelta(seconds=1)
        short = policy(store, "short_term", clock)
        clock[0] += timedelta(seconds=1)
        combined = policy(store, "combined", clock)
        clock[0] += timedelta(seconds=1)
        common = {"fee_bps": 5, "first_session": first, "first_decision_at": decision.isoformat(),
                  "clock": lambda: clock[0]}
        strategy_id = "isolated_live_cash_opening"
        inputs = common | {"strategy": "value", "strategy_id": strategy_id,
                           "expected_policy_id": value["config_id"], "initial_cash": "500.00"}
        failures = {"old_session": denies(lambda: cold.capture(root, **(inputs | {"first_session": baseline})),
                                         "COLD_START_FIRST_SESSION_MUST_FOLLOW_NEXT_FUTURE_CLOSE"),
                    "above_policy_cash": denies(lambda: cold.capture(root, **(inputs | {"initial_cash": "1000.01"})),
                                                "COLD_START_CASH_ABOVE_POLICY"),
                    "canonical_state": denies(lambda: cold.capture(opening.LOCAL_STATE, **inputs),
                                              "COLD_START_ISOLATED_STATE_REQUIRED")}
        intent = cold.capture(root, **inputs)
        assert cold.capture(root, **inputs) == intent
        legacy = cold.capture(root, **{key: val for key, val in inputs.items() if key != "strategy_id"})
        assert legacy["strategy_id"] == "value" and legacy["owner"] != intent["owner"]
        failures["same_scope_and_day_different_amount"] = denies(
            lambda: cold.capture(root, **(inputs | {"initial_cash": "499.00"})),
            "COLD_START_FIRST_SESSION_ALREADY_RESERVED_WITH_DIFFERENT_INPUT")
        other = [cold.capture(root, **(common | {"strategy": name, "expected_policy_id": policy_row["config_id"],
                                                  "initial_cash": "100.00"}))
                 for name, policy_row in (("short_term", short), ("combined", combined))]
        failures["before_scheduled_close"] = denies(lambda: cold.settle(root, intent["owner"], clock=lambda: clock[0]),
                                                    "COLD_START_WAIT_FOR_ACTUAL_BASELINE_CLOSE")
        clock[0] += timedelta(seconds=1)
        store.mutate("withdraw", "short_term", short["config_id"], "isolated_test_only",
                     active_id=short["config_id"], confirmed=True)
        clock[0] += timedelta(seconds=1)
        policy(store, "combined", clock, max_positions=3)
        clock[0] = baseline_close + timedelta(seconds=10)
        failures["withdrawn_before_settle"] = denies(lambda: cold.settle(root, other[0]["owner"], clock=lambda: clock[0]),
                                                    "POLICY_NOT_AVAILABLE")
        failures["changed_version_before_settle"] = denies(lambda: cold.settle(root, other[1]["owner"], clock=lambda: clock[0]),
                                                          "POLICY_VERSION_CHANGED")

        original_settlement = cold.settle(root, intent["owner"], clock=lambda: clock[0])
        clock[0] += timedelta(seconds=1)
        assert cold.settle(root, intent["owner"], clock=lambda: clock[0]) == original_settlement
        bundle = cold.bundle(root, intent["owner"], root, clock=lambda: clock[0])
        assert cold.bundle(root, intent["owner"], root, clock=lambda: clock[0]) == bundle
        registration = bundle["unapproved_registration_fields"]
        assert (registration["policy_scope"], registration["strategy_id"]) == ("value", strategy_id)
        assert intent["owner"] == document([replay.ACCOUNT, "value", strategy_id, first])[1]
        assert "authorized_at" not in registration["opening_admission"]
        plan = replay.PROJECT / bundle["plan"]["path"]
        assert digest(plan) == bundle["plan"]["sha256"]
        source = replay.PROJECT / registration["opening_admission"]["settlement_source"]["path"]
        events = original_settlement["candidate"]["events"]
        assert events[0]["kind"] == "initial_cash" and events[-1]["kind"] == "settle"
        assert int(events[-1]["event_upper_seq"]) == 1 and events[-1]["positions"] == {}
        assert instant(events[0]["as_of"]) < instant(events[1]["as_of"]) < instant(events[1]["recorded_at"])
        assert json.loads(source.read_bytes())["scope"] == opening.CONTROL_SOURCE
        with store.transaction() as db:
            assert db.execute("SELECT count(*) FROM sqlite_master WHERE name='portfolio_runs'").fetchone()[0] == 0
            assert store.read_record(db, opening.KIND, bundle["run_id"], required=False) is None

        # The candidate never creates this approval. Supply it in memory to test the
        # real 03 receiver against the new immutable plan inside the isolated fixture.
        fixture_approval = registration | {"opening_admission": registration["opening_admission"] |
                                                         {"authorized_at": cold.now_text(lambda: clock[0])}}
        in_memory = {"runs": {bundle["run_id"]: fixture_approval}, "calendar": calendar}
        marker = root / "IN_MEMORY_APPROVAL_NOT_A_FILE"
        proof = document(in_memory)[1]
        real_selector = opening.selected_authority

        def isolated_authority(path, sha, scope):
            if (path, sha, scope) == (marker, proof, native.CONTROL):
                return in_memory, opening.CONTROL_SOURCE
            return real_selector(path, sha, scope)

        options = {"plan_sha256": bundle["plan"]["sha256"], "approved_registry_path": marker, "registry_sha256": proof}
        assert not marker.exists()
        failures["no_opening_approval_available"] = denies(
            lambda: opening.prepare(root, plan, **options), "OPENING_PINNED_PROJECT_FILE_REQUIRED")
        authorized = fixture_approval["opening_admission"]["authorized_at"]
        checked = cold.existing_approval_window(root, intent["owner"], bundle["run_id"], authorized,
                                                clock=lambda: clock[0])
        assert checked["status"] == "CONTROL_CLOCKS_VALIDATED"
        failures["approval_wrong_run"] = denies(
            lambda: cold.existing_approval_window(root, intent["owner"], "0" * 64, authorized, clock=lambda: clock[0]),
            "COLD_START_WRONG_RUN_OR_APPROVAL_CLOCK")
        failures["approval_before_source"] = denies(
            lambda: cold.existing_approval_window(root, intent["owner"], bundle["run_id"],
                                                   baseline_close.isoformat(), clock=lambda: clock[0]),
            "COLD_START_WRONG_RUN_OR_APPROVAL_CLOCK")
        with patch.object(opening, "selected_authority", isolated_authority):
            _, _, _, validated = opening.prepare(root, plan, **options)
            assert validated["opening_baseline"] == registration["opening_baseline"]
            admitted = opening.admit(root, plan, **options)
            repeated = opening.admit(root, plan, **options)
            assert admitted["status"] == "admitted" and repeated == {"status": "replayed", "receipt": admitted["receipt"]}
        assert not marker.exists()
        with store.transaction() as db:
            config, _, chain, closed = native.context(store, db, bundle["run_id"], registration["policy_id"],
                                                       fixture_approval, dates)
            assert config["scope"] == native.CONTROL and config["strategy_id"] == strategy_id
            assert config["portal_policy"]["configuration"]["strategy_id"] == registration["policy_scope"] == "value"
            assert config["strategy_id"] != registration["policy_scope"] and chain == events and closed == {}
            target = {"strategy_id": strategy_id, "expected_ledger_id": chain[-1]["ledger_id"],
                      "expected_event_upper_seq": chain[-1]["event_upper_seq"], "decision_at": decision.isoformat(),
                      "weights": {}}
            securities, selected_policy = cold.sources.context_before_target(
                store, db, bundle["run_id"], first, target, fixture_approval, dates)
            assert not securities and selected_policy["config_id"] == value["config_id"]
            failures["target_uses_policy_scope_as_strategy_id"] = denies(
                lambda: cold.sources.context_before_target(
                    store, db, bundle["run_id"], first, target | {"strategy_id": "value"}, fixture_approval, dates),
                "OPEN_INPUT_STALE_OR_WRONG_BOOK")

        clock[0] = decision
        failures["settle_retry_at_first_decision"] = denies(lambda: cold.settle(root, intent["owner"], clock=lambda: clock[0]),
                                                           "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
        failures["bundle_later_than_first_decision"] = denies(lambda: cold.bundle(root, intent["owner"], root, clock=lambda: clock[0]),
                                                             "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
        failures["approval_late_at_first_decision"] = denies(
            lambda: cold.existing_approval_window(root, intent["owner"], bundle["run_id"],
                                                   decision.isoformat(), clock=lambda: clock[0]),
            "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
    assert opening.CONTROL_DIR == old_scope and replay.now is prior_clock and [digest(path) for path in baselines] == original
    return {"status": "PASS_ISOLATED_CASH_SETTLEMENT_PLAN_AND_ORIGINAL_ADMISSION",
            "fixture_root": str(root), "fixture_scope": opening.CONTROL_SOURCE,
            "negative_cases": failures, "xny_baseline": baseline, "first_session": first,
            "native_event_kinds": [row["kind"] for row in events], "native_opening_receipt": admitted["receipt"],
            "native_reentry": repeated["status"], "plan": bundle["plan"], "source_sha256": digest(source),
            "original_open_target_book_binding": {"policy_scope": registration["policy_scope"], "strategy_id": strategy_id},
            "settled_events": events, "real_approval_record_created": False, "real_account_created": False,
            "production_sources_unchanged": True, "network_calls": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
