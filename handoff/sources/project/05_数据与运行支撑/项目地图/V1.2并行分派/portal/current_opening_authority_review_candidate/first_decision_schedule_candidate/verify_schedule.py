"""Run the schedule entry and its cold-start consumer against private native stores."""
from contextlib import redirect_stdout
from datetime import timedelta
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "approval_release_candidate")]
import first_decision_schedule as schedule
import verify_issuer as previous

cold, release = previous.cold, previous.release
native, opening, replay = previous.native, previous.opening, previous.replay
document, instant, read_sha, deny = previous.document, previous.instant, previous.read_sha, previous.deny


def cli(state, *arguments):
    output = StringIO()
    with patch.object(sys, "argv", ["first_decision_schedule.py", "--state", str(state), "--scope", "value", *arguments]), redirect_stdout(output):
        code = schedule.main()
    return code, json.loads(output.getvalue())


def early_policy(store, scope, clock_value):
    before = store.state(scope)["revision"]
    draft = store.mutate("draft", scope, before, "isolated_schedule_test", settings=previous.deposit_settings())
    clock_value[0] += timedelta(microseconds=1)
    return store.mutate("activate", scope, draft["config_id"], "isolated_schedule_test",
                        draft_id=draft["config_id"], draft_hash=document(draft)[1], confirmed=True)


def make_draft(store, scope, policy, strategy, previous_draft="", cash="250.00"):
    return schedule.opening_draft.save(store, scope, policy["config_id"], previous_draft,
                                       opening_strategy_id=strategy, initial_cash=cash, fee_bps="3")


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    overlay = HERE / "bridge_overlay.py"
    exec(compile(overlay.read_bytes(), str(overlay), "exec"), cold.__dict__)
    root = Path(mkdtemp(prefix="isolated-first-decision-", dir=HERE))
    live_test, stage_test, catalog = (root / name for name in ("actual-clock", "controlled-clock", "registry"))
    for path in (live_test, stage_test, catalog):
        path.mkdir()
    anchors = [opening.CANONICAL_REGISTRY, opening.LOCAL_STATE / "policies.sqlite3",
               Path(native.__file__), Path(opening.__file__), Path(schedule.opening_draft.__file__)]
    before = {str(path): read_sha(path) for path in anchors}

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert Path(os.fsdecode(args[0])).resolve().is_relative_to(root), args[0]
        if event == "sqlite3.connect":
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/"), args[0]
        assert not event.startswith(("socket.", "subprocess."))

    sys.addaudithook(fence)
    assert cli(opening.LOCAL_STATE, "inspect") == (2, {"status": "rejected", "reason": "FIRST_DECISION_PRIVATE_STATE_REQUIRED"})
    real_store = previous.SimulationPolicies(live_test / "policies.sqlite3")
    real_store.initialize()
    policy = early_policy(real_store, "value", [replay.now()])
    portal_draft = make_draft(real_store, "value", policy, "ACTUAL_CLOCK_TEST")
    no_schedule = cli(live_test, "read")
    assert no_schedule == (2, {"status": "rejected", "reason": "FIRST_DECISION_SCHEDULE_REQUIRED"})
    exact_before = read_sha(real_store.path)
    inspect_code, inspected = cli(live_test, "inspect")
    assert inspect_code == 0 and read_sha(real_store.path) == exact_before
    bound = inspected["binding"]
    window = bound["window"]
    baseline, first_open = instant(window["baseline_close_at"]), instant(window["first_open_at"])
    cutoff = baseline + (first_open - baseline) / 2
    clock_before = replay.now()
    real_code, actual = cli(live_test, "save", "--draft-id", portal_draft["draft_id"], "--draft-sha256",
                           document(portal_draft)[1], "--calendar-sha256", bound["calendar_sha256"], "--first-decision-at",
                           cutoff.isoformat(), "--expected-revision", inspected["schedule_revision"])
    assert real_code == 0 and cli(live_test, "read") == (0, actual)
    assert clock_before <= instant(actual["saved_at"]) <= replay.now()
    assert actual["status"] == schedule.STATUS and "run_id" not in actual

    native_window = native.registry()["calendar"]
    market_days = native.sessions(native_window, include_previous=True)
    close = instant(market_days["2026-12-09"])
    open_at = instant(cold.sources.session_times(native_window, "2026-12-10")[0])
    clock_value = [close - timedelta(minutes=30)]
    clock = lambda: clock_value[0]
    test_store = previous.SimulationPolicies(stage_test / "policies.sqlite3", clock=clock)
    test_store.initialize()
    refused = {}
    with patch.object(previous.SimulationPolicies, "now", lambda _: cold.now_text(clock)), \
         patch.object(replay, "now", clock), patch.object(opening, "CONTROL_DIR", root), patch.object(release, "HERE", root):
        refused["missing_portal_draft"] = deny(lambda: schedule.inspect(stage_test, "value", clock=clock),
                                              "FIRST_DECISION_PORTAL_DRAFT_REQUIRED")
        active = early_policy(test_store, "value", clock_value)
        clock_value[0] += timedelta(seconds=1)
        draft = make_draft(test_store, "value", active, "CONTROL_STRATEGY")
        expected = schedule.inspect(stage_test, "value", clock=clock)["binding"]
        assert expected["portal_draft"]["draft_id"] == draft["draft_id"]
        first_time = open_at - timedelta(minutes=42)
        fixed = {"portal_draft": expected["portal_draft"], "calendar_sha256": expected["calendar_sha256"],
                 "first_decision_at": first_time.isoformat(), "expected_revision": ""}
        def save(**changes):
            return schedule.save(stage_test, "value", **(fixed | changes), clock=clock)
        def preview():
            return cold.preview_portal_draft(stage_test, "value", clock=clock)
        refused["raw_time_missing_for_scheduled_preview"] = deny(preview, "FIRST_DECISION_SCHEDULE_REQUIRED")
        refused["wrong_draft_sha"] = deny(lambda: save(portal_draft=fixed["portal_draft"] | {"sha256": "0" * 64}),
                                         "FIRST_DECISION_PORTAL_DRAFT_SUPERSEDED")
        refused["wrong_calendar"] = deny(lambda: save(calendar_sha256="0" * 64), "FIRST_DECISION_CALENDAR_SUPERSEDED")
        refused["opening_edge"] = deny(lambda: save(first_decision_at=open_at.isoformat()), "FIRST_DECISION_OUTSIDE_NATIVE_WINDOW")
        refused["closing_edge"] = deny(lambda: save(first_decision_at=close.isoformat()), "FIRST_DECISION_OUTSIDE_NATIVE_WINDOW")
        refused["clock_without_zone"] = deny(lambda: save(first_decision_at=first_time.replace(tzinfo=None).isoformat()),
                                             "TIMESTAMP_OFFSET_REQUIRED")
        initial = save()
        assert save() == initial
        old_preview = preview()
        assert old_preview["status"] == "wait_for_baseline_close"
        refused["capture_before_baseline"] = deny(lambda: cold.capture(stage_test, **old_preview["capture_input"], clock=clock),
                                                   "COLD_START_WAIT_FOR_ACTUAL_BASELINE_CLOSE")
        second_time = open_at - timedelta(minutes=39)
        refused["same_revision_different_choice"] = deny(lambda: save(first_decision_at=second_time.isoformat()),
                                                        "FIRST_DECISION_SCHEDULE_REVISION_CHANGED")
        clock_value[0] += timedelta(seconds=1)
        revised = save(expected_revision=initial["schedule_id"], first_decision_at=second_time.isoformat())
        assert revised["previous_revision"] == initial["schedule_id"]
        assert schedule.read(stage_test, "value", clock=clock) == revised
        refused["old_schedule_digest"] = deny(lambda: schedule.read(stage_test, "value", expected=schedule.identity(initial), clock=clock),
                                               "FIRST_DECISION_SCHEDULE_SUPERSEDED")
        clock_value[0] = close + timedelta(seconds=5)
        refused["old_schedule_capture"] = deny(lambda: cold.capture(stage_test, **old_preview["capture_input"], clock=clock),
                                               "FIRST_DECISION_SCHEDULE_SUPERSEDED")
        at_close = preview()
        capture_input = at_close["capture_input"]
        refused["changed_planned_decision_at_capture"] = deny(lambda: cold.capture(
            stage_test, **(capture_input | {"first_decision_at": first_time.isoformat()}), clock=clock),
            "FIRST_DECISION_CAPTURE_INPUT_CHANGED")
        assert capture_input["first_decision_schedule"] == schedule.identity(revised)
        intent = cold.capture(stage_test, **capture_input, clock=clock)
        assert not list(catalog.iterdir())
        clock_value[0] += timedelta(seconds=1)
        sealed = cold.settle(stage_test, intent["owner"], clock=clock)
        assert sealed["source"]["first_decision_schedule"] == schedule.identity(revised)
        bundle = cold.bundle(stage_test, intent["owner"], root, clock=clock)
        assert bundle["status"] == "WAIT_INDEPENDENT_APPROVAL"
        assert sealed["source"]["first_decision_at"] == capture_input["first_decision_at"]
        approval = release.draft(stage_test, catalog, intent["owner"], bundle, purpose="cash_opening_only", clock=clock)
        private = release.publish_control(stage_test, catalog, approval, document(approval)[1], clock=clock,
            conversation=previous.conversation(approval, clock_value[0], "按上述范围执行"))["registry"]
        receipt = opening.admit(stage_test, replay.PROJECT / bundle["plan"]["path"],
            plan_sha256=bundle["plan"]["sha256"], approved_registry_path=replay.PROJECT / private["path"], registry_sha256=private["sha256"])
        assert receipt["status"] == "admitted"
        clock_value[0] += timedelta(seconds=1)
        refused["reschedule_after_original_admission"] = deny(lambda: save(expected_revision=revised["schedule_id"],
            first_decision_at=first_time.isoformat()), "FIRST_DECISION_OPENING_ALREADY_ADMITTED")
        clock_value[0] = second_time
        refused["deadline_exact"] = deny(lambda: schedule.read(stage_test, "value", clock=clock), "FIRST_DECISION_DEADLINE_PASSED")
        clock_value[0] += timedelta(seconds=1)
        assert make_draft(test_store, "value", active, "CONTROL_STRATEGY", draft["draft_id"]) == draft
        refused["identical_portal_resubmit_does_not_roll"] = deny(lambda: schedule.read(stage_test, "value", clock=clock),
                                                                "FIRST_DECISION_DEADLINE_PASSED")
        future_draft = make_draft(test_store, "value", active, "CONTROL_STRATEGY", draft["draft_id"], cash="251.00")
        just_before_future_draft = instant(future_draft["saved_at"]) - timedelta(microseconds=1)
        historical_binding = schedule.inspect(stage_test, "value", clock=lambda: just_before_future_draft)["binding"]
        assert historical_binding["portal_draft"] == expected["portal_draft"]
        refused["latest_portal_draft_changed"] = deny(lambda: schedule.read(stage_test, "value", clock=clock),
                                                      "FIRST_DECISION_DRAFT_POLICY_OR_CALENDAR_SUPERSEDED")
        clock_value[0] += timedelta(seconds=1)
        test_store.mutate("withdraw", "value", active["config_id"], "isolated_schedule_test",
                          active_id=active["config_id"], confirmed=True)
        refused["withdrawn_policy"] = deny(lambda: schedule.read(stage_test, "value", clock=clock), "POLICY_NOT_AVAILABLE")

    assert before == {str(path): read_sha(path) for path in anchors}
    return {"status": "PASS_PRIVATE_FIRST_DECISION_SCHEDULE_AND_ORIGINAL_OPENING",
            "fixture": str(root), "actual_clock_cli": {"inspect_save_read": True, "status": actual["status"],
            "schedule": schedule.identity(actual), "saved_at": actual["saved_at"],
            "first_decision_at": actual["first_decision_at"], "window": actual["binding"]["window"]},
            "controlled_bridge_schedule": schedule.identity(revised), "controlled_opening_plan": bundle["plan"],
            "controlled_settlement_source": bundle["unapproved_registration_fields"]["opening_admission"]["settlement_source"],
            "controlled_immutable_registry": private, "controlled_original_03_receipt": receipt,
            "future_portal_draft_excluded_at_earlier_cutoff": True,
            "private_refused": refused, "production_file_digests_unchanged": before,
            "actual_02_batch": False, "real_user_approval": False, "production_records": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
