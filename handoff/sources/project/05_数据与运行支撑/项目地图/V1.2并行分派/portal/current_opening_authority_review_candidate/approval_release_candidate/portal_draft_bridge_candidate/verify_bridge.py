"""Replay the native Portal allocation through the original 03 opening in a private store."""
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import verify_issuer as prior

release, cold = prior.release, prior.cold
opening, native, replay = prior.opening, prior.native, prior.replay
document, instant = prior.document, prior.instant
deny, read_sha = prior.deny, prior.read_sha


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    original_source = Path(cold.__file__)
    overlay = HERE / "cold_start_overlay.py"
    assert read_sha(original_source) == "5b96c013417d7c3a1f62157bdc35857bd47c0e7a9d5e593dae34e14a9d31fb28"
    # The overlay has the exact original storage/package roots. Only this process imports it.
    exec(compile(overlay.read_bytes(), str(overlay), "exec"), cold.__dict__)
    root = Path(mkdtemp(prefix="isolated-portal-bridge-", dir=HERE))
    state, catalog = root / "state", root / "registry"
    state.mkdir()
    catalog.mkdir()
    original_paths = [opening.CANONICAL_REGISTRY, opening.LOCAL_STATE / "policies.sqlite3",
                      Path(opening.__file__), Path(native.__file__), Path(cold.opening_draft.__file__)]
    production_before = {str(path): read_sha(path) for path in original_paths}

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), path
        if event == "sqlite3.connect":
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/"), args[0]
        assert not event.startswith(("socket.", "subprocess."))

    sys.addaudithook(fence)
    calendar = native.registry()["calendar"]
    static_calendar = native.sealed(native.REGISTRY, native.REGISTRY_SHA)["calendar"]
    calendar_pins = {"static_registry_base": document(static_calendar)[1],
                     "effective_operating_calendar": document(calendar)[1]}
    assert calendar_pins["static_registry_base"] != calendar_pins["effective_operating_calendar"]
    days = native.sessions(calendar, include_previous=True)
    baseline, first = "2026-12-09", "2026-12-10"
    close = instant(days[baseline])
    first_open = instant(cold.sources.session_times(calendar, first)[0])
    decision = first_open - timedelta(minutes=41)
    clock_value = [close - timedelta(minutes=30)]
    clock = lambda: clock_value[0]
    store = prior.SimulationPolicies(state / "policies.sqlite3", clock=clock)
    store.initialize()
    refused = {}

    def preview(scope="value", when=decision):
        return cold.preview_portal_draft(state, scope, first_decision_at=when.isoformat(), clock=clock)

    def capture(value):
        return cold.capture(state, **value["capture_input"], clock=clock)

    def save(scope, policy, strategy, amount, fee, previous=""):
        return cold.opening_draft.save(store, scope, policy["config_id"], previous,
                                        opening_strategy_id=strategy, initial_cash=amount, fee_bps=fee)

    with patch.object(prior.SimulationPolicies, "now", lambda _: cold.now_text(clock)), \
         patch.object(replay, "now", clock), patch.object(opening, "CONTROL_DIR", root):
        refused["missing_portal_draft"] = deny(preview, "COLD_START_PORTAL_DRAFT_REQUIRED")
        configs = {scope: prior.policy(store, scope, clock_value) for scope in ("value", "short_term", "combined")}
        refused["cash_above_budget"] = deny(lambda: save("value", configs["value"], "EQUITY_ALPHA", "1000.01", "6"),
                                            "OPENING_DRAFT_CASH_EXCEEDS_BUDGET")
        clock_value[0] += timedelta(seconds=1)
        initial = save("value", configs["value"], "EQUITY_ALPHA", "200.38", "6")
        first_preview = preview()
        assert first_preview["status"] == "wait_for_baseline_close"
        refused["decision_at_open"] = deny(lambda: preview(when=first_open), "COLD_START_DECISION_OUTSIDE_BETWEEN_SESSION_WINDOW")
        refused["decision_at_baseline_close"] = deny(lambda: preview(when=close),
                                                     "COLD_START_DECISION_OUTSIDE_BETWEEN_SESSION_WINDOW")
        digest_before = read_sha(store.path)
        assert preview() == first_preview and read_sha(store.path) == digest_before
        refused["capture_before_close"] = deny(lambda: capture(first_preview), "COLD_START_WAIT_FOR_ACTUAL_BASELINE_CLOSE")
        assert read_sha(store.path) == digest_before
        clock_value[0] += timedelta(seconds=1)
        latest = save("value", configs["value"], "EQUITY_ALPHA", "824.26", "7", previous=initial["draft_id"])
        negative_other = save("short_term", configs["short_term"], "SHORT_CONTROL", "100.00", "1")
        short_preview = preview("short_term")
        assert short_preview["capture_input"]["portal_draft"]["draft_id"] == negative_other["draft_id"]
        prior.policy(store, "short_term", clock_value)
        refused["policy_replaced"] = deny(lambda: preview("short_term"), "POLICY_VERSION_CHANGED")
        combined = save("combined", configs["combined"], "COMBINED_CONTROL", "91.13", "2")
        assert preview("combined")["capture_input"]["portal_draft"]["draft_id"] == combined["draft_id"]
        clock_value[0] += timedelta(seconds=1)
        store.mutate("withdraw", "combined", configs["combined"]["config_id"], "isolated_test_only",
                     active_id=configs["combined"]["config_id"], confirmed=True)
        refused["policy_withdrawn"] = deny(lambda: preview("combined"), "POLICY_NOT_AVAILABLE")

        clock_value[0] = close + timedelta(seconds=4)
        current = preview()
        assert current["status"] == "ready_for_isolated_capture"
        assert current["window"] == first_preview["window"] and current["window"]["first_session"] == first
        expected_ref = {"draft_id": latest["draft_id"], "sha256": document(latest)[1]}
        assert current["capture_input"]["portal_draft"] == expected_ref
        assert current["capture_input"]["first_decision_at"] == cold.timestamp(decision.isoformat())
        refused["superseded_draft"] = deny(lambda: capture(first_preview), "COLD_START_PORTAL_DRAFT_SUPERSEDED")
        inputs = current["capture_input"]
        assert inputs["portal_calendar_sha256"] == calendar_pins["effective_operating_calendar"]
        refused["static_base_wrong_for_opening_clock"] = deny(lambda: capture(current | {
            "capture_input": inputs | {"portal_calendar_sha256": calendar_pins["static_registry_base"]}}),
            "COLD_START_CALENDAR_RELEASE_CHANGED")
        refused["wrong_draft_sha"] = deny(lambda: capture(current | {
            "capture_input": inputs | {"portal_draft": expected_ref | {"sha256": "0" * 64}}}),
            "COLD_START_PORTAL_DRAFT_SUPERSEDED")
        refused["same_digest_changed_cash"] = deny(lambda: capture(current | {
            "capture_input": inputs | {"initial_cash": "824.25"}}), "COLD_START_PORTAL_DRAFT_CAPTURE_INPUT_DRIFT")
        refused["same_digest_changed_strategy"] = deny(lambda: capture(current | {
            "capture_input": inputs | {"strategy_id": "UNRELATED"}}), "COLD_START_PORTAL_DRAFT_CAPTURE_INPUT_DRIFT")
        refused["no_roll_from_saved_baseline"] = deny(lambda: capture(current | {
            "capture_input": inputs | {"first_session": "2026-12-11"}}), "COLD_START_FIRST_SESSION_MUST_FOLLOW_NEXT_FUTURE_CLOSE")
        intent = capture(current)
        assert capture(preview()) == intent and instant(intent["captured_at"]) > close
        owner = intent["owner"]
        clock_value[0] += timedelta(seconds=3)
        sealed = cold.settle(state, owner, clock=clock)
        assert cold.settle(state, owner, clock=clock) == sealed
        assert [event["kind"] for event in sealed["candidate"]["events"]] == ["initial_cash", "settle"]
        actual = cold.now_text(clock)
        for event in sealed["candidate"]["events"]:
            assert event["cash"] == "824.26" and event["recorded_at"] == actual
            assert instant(event["as_of"]) == close
        assert sealed["source"]["portal_draft"] == expected_ref and sealed["source"]["first_decision_at"] == inputs["first_decision_at"]
        bundle = cold.bundle(state, owner, root, clock=clock)
        assert bundle["status"] == "WAIT_INDEPENDENT_APPROVAL"
        assert not list(catalog.iterdir())
        draft = release.draft(state, catalog, owner, bundle, purpose="cash_opening_only", clock=clock)
        immutable = release.publish_control(state, catalog, draft, document(draft)[1], clock=clock,
            conversation=prior.conversation(draft, clock_value[0], "按上述范围执行"))["registry"]
        registry_file = replay.PROJECT / immutable["path"]
        plan_file = replay.PROJECT / bundle["plan"]["path"]
        options = {"plan_sha256": bundle["plan"]["sha256"], "approved_registry_path": registry_file,
                   "registry_sha256": immutable["sha256"]}
        prepared = opening.prepare(state, plan_file, **options)[3]
        receipt = opening.admit(state, plan_file, **options)
        assert receipt["status"] == "admitted" and prepared["registry_sha256"] == immutable["sha256"]
        assert receipt["receipt"]["ownership_key"] == owner and receipt["receipt"]["plan_sha256"] == bundle["plan"]["sha256"]
        assert prior.source.message(prior.conversation(draft, clock_value[0])["approved"], "user") == "授权"
        assert native.REGISTRY_TRUSTED_HEAD_SHA is None
        live_identity, live = native.registry_binding()
        assert live_identity["path"] == opening.CANONICAL_REGISTRY and not live["runs"]
        assert release.reference(immutable)["calendar"] == live["calendar"] == calendar
        refused["private_registry_is_not_current"] = deny(lambda: opening.selected_authority(
            registry_file, immutable["sha256"], native.CURRENT), "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
        clock_value[0] += timedelta(seconds=1)
        revised = save("value", configs["value"], "EQUITY_ALPHA", "801.00", "7", previous=latest["draft_id"])
        refused["revision_after_close_requires_next_window"] = deny(preview, "COLD_START_DECISION_OUTSIDE_BETWEEN_SESSION_WINDOW")
        next_first_open = instant(cold.sources.session_times(calendar, "2026-12-11")[0])
        next_decision = next_first_open - timedelta(minutes=41)
        assert preview(when=next_decision)["capture_input"]["portal_draft"]["draft_id"] == revised["draft_id"]
        refused["draft_changed_after_settlement"] = deny(
            lambda: cold.bundle(state, owner, root, clock=clock), "COLD_START_PORTAL_DRAFT_SUPERSEDED")
        refused["draft_changed_before_private_reissue"] = deny(
            lambda: release.publish_control(state, catalog, draft, document(draft)[1], clock=clock,
                conversation=prior.conversation(draft, clock_value[0], "按上述范围执行")),
            "COLD_START_PORTAL_DRAFT_SUPERSEDED")
        assert opening.admit(state, plan_file, **options)["status"] == "replayed"
        clock_value[0] = next_decision
        refused["no_catchup_at_first_decision"] = deny(
            lambda: preview(when=next_decision), "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
        assert production_before == {str(path): read_sha(path) for path in original_paths}

    return {"status": "PASS_PORTAL_DRAFT_TO_PRIVATE_NATIVE_OPENING",
            "fixture": str(root), "draft": expected_ref, "opening_window": current["window"],
            "scheduled_decision_at": inputs["first_decision_at"], "saved_at": latest["saved_at"],
            "capture_at": intent["captured_at"], "actual_snapshot_recorded_at": actual, "events": sealed["candidate"]["events"],
            "cash": draft["initial_cash"], "strategy_id": draft["strategy_id"], "policy_scope": draft["policy_scope"],
            "settlement_source": bundle["unapproved_registration_fields"]["opening_admission"]["settlement_source"],
            "plan": bundle["plan"], "private_immutable_registry": immutable, "original_03_receipt": receipt,
            "private_refused": refused, "read_only_preview_exact_db_digest": True,
            "production_file_digests_unchanged": production_before, "live_static_registry_sha256": live_identity["sha256"],
            "calendar_pins": calendar_pins, "production_run_or_approval_created": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
