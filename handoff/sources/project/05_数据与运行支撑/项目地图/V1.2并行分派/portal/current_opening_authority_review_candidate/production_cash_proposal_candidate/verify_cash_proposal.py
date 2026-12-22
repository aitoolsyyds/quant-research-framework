"""Exercise the production-shaped proposal and the original refusal without an approval."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from threading import Barrier
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cash_proposal as proposal
import verify_issuer as prior

native, opening, replay = proposal.native, proposal.opening, proposal.replay
first_decision, opening_draft = proposal.first_decision, proposal.opening_draft
document, instant, deny, read_sha = prior.document, prior.instant, prior.deny, prior.read_sha


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    root = Path(mkdtemp(prefix="isolated-cash-proposal-", dir=HERE))
    state, output = root / "state", root / "proposals"
    state.mkdir()
    registered, _ = native.registry_binding()
    anchors = [opening.LOCAL_STATE / "policies.sqlite3", opening.CANONICAL_REGISTRY, Path(native.__file__),
               Path(opening.__file__), Path(first_decision.__file__), Path(opening_draft.__file__)]
    original = {str(path): read_sha(path) for path in anchors}

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert Path(os.fsdecode(args[0])).resolve().is_relative_to(root), args[0]
        if event == "sqlite3.connect":
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/"), args[0]
        assert not event.startswith(("socket.", "subprocess."))

    sys.addaudithook(fence)
    origin = native.registry()["calendar"]
    closes = native.sessions(origin, include_previous=True)
    baseline, first = "2026-12-09", "2026-12-10"
    close = instant(closes[baseline])
    first_open = instant(proposal.cold.sources.session_times(origin, first)[0])
    first_time = first_open - timedelta(minutes=37)
    clock_value = [close - timedelta(minutes=8)]
    clock = lambda: clock_value[0]
    store = prior.SimulationPolicies(state / "policies.sqlite3", clock=clock)
    store.initialize()
    refused = {}

    def prepare_cash():
        return proposal.propose("value", state=state, output=output)

    def read_artifact(ref):
        path = replay.PROJECT / ref["path"]
        assert path.is_relative_to(output) and sha256(path.read_bytes()).hexdigest() == ref["sha256"]
        return opening.pinned_json(path, ref["sha256"])

    with patch.object(prior.SimulationPolicies, "now", lambda _: proposal.cold.now_text(clock)):
        assert prepare_cash()["status"] == "missing_effective_usd"
        assert not output.exists()
        active = prior.policy(store, "value", clock_value)
        assert prepare_cash()["status"] == "draft_missing"
        clock_value[0] += timedelta(seconds=1)
        draft = opening_draft.save(store, "value", active["config_id"], "", opening_strategy_id="CONTROL_CASH_BOOK",
                                    initial_cash="924.26", fee_bps="4")
        assert prepare_cash()["status"] == "missing_first_decision"
        first_args = {"draft_id": draft["draft_id"], "draft_sha256": document(draft)[1],
                      "calendar_sha256": document(origin)[1]}
        schedule = first_decision.save(store, "value", active["config_id"], **first_args,
                                      expected_schedule_revision="", first_decision_at=first_time.isoformat())
        wait = prepare_cash()
        assert wait["status"] == "wait_for_baseline_close" and wait["window"]["window"]["baseline_session"] == baseline
        assert not output.exists()
        clock_value[0] = close + timedelta(seconds=5)
        policy_sha_before = read_sha(store.path)
        barrier = Barrier(2)

        def race(_):
            barrier.wait(timeout=10)
            return prepare_cash()

        with ThreadPoolExecutor(max_workers=2) as workers:
            left, right = workers.map(race, range(2))
        assert left == right and left["status"] == proposal.STATUS
        assert len(list(output.iterdir())) == 4 and read_sha(store.path) == policy_sha_before
        clock_value[0] += timedelta(seconds=1)
        assert prepare_cash() == left and len(list(output.iterdir())) == 4
        assert read_sha(store.path) == policy_sha_before
        interrupted_output = root / "interrupted"
        original_json = proposal.cold.immutable_json

        def interrupt_plan(path, kind, value):
            if kind == "plan":
                raise OSError("ISOLATED_INTERRUPTION_AFTER_SETTLEMENT")
            return original_json(path, kind, value)

        with patch.object(proposal.cold, "immutable_json", side_effect=interrupt_plan):
            try:
                proposal.propose("value", state=state, output=interrupted_output)
            except OSError as error:
                assert str(error) == "ISOLATED_INTERRUPTION_AFTER_SETTLEMENT"
            else:
                raise AssertionError("EXPECTED_ISOLATED_INTERRUPTION")
        interrupted_recording, = interrupted_output.glob("recording.*.json")
        interrupted_source, = interrupted_output.glob("settlement-*.json")
        recording_sha = read_sha(interrupted_recording)
        source_sha = read_sha(interrupted_source)
        clock_value[0] += timedelta(seconds=1)
        recovered = proposal.propose("value", state=state, output=interrupted_output)
        assert recovered["settlement_source"]["sha256"] == source_sha and len(list(interrupted_output.iterdir())) == 4
        assert read_sha(interrupted_recording) == recording_sha
        plan, source, application = [read_artifact(left[field]) for field in ("plan", "settlement_source", "application")]
        assert plan["schema"] == opening.PLAN_SCHEMA and source["schema"] == opening.SOURCE_SCHEMA
        assert plan["run_id"] == source["run_id"] == native.engine.hash_body(plan["candidate"])
        assert plan["settlement_source"] == left["settlement_source"]
        assert source["first_decision_schedule"] == first_decision.identity(schedule)
        assert source["portal_draft"] == first_decision.inspect(store, "value")["binding"]["portal_draft"]
        assert source["proposal_status"] == proposal.STATUS and source["input_origin"] == "isolated_portal_fixture"
        assert source["received_at"] == (close + timedelta(seconds=5)).isoformat().replace("+00:00", "Z")
        assert document(application)[1] == left["application_sha256"] and application["publishers"] is None
        candidate = plan["candidate"]
        assert candidate["config"]["scope"] == native.CURRENT and candidate["config"]["strategy_id"] == "CONTROL_CASH_BOOK"
        assert candidate["config"]["fee_bps"] == 4 and plan["first_session"] == first
        e0, e1 = candidate["events"]
        assert (e0["kind"], e1["kind"]) == ("initial_cash", "settle") and e0["cash"] == e1["cash"] == "924.26"
        assert e0["previous_ledger_id"] is None and e1["previous_ledger_id"] == e0["ledger_id"]
        assert all(event["as_of"] == closes[baseline] and event["recorded_at"] == source["received_at"]
                   and event["positions"] == {} for event in (e0, e1))
        assert set(application["bundle"]["unapproved_registration_fields"]["opening_admission"]) == {
            "plan_sha256", "settlement_source"}
        refused["original_03_prepare_requires_real_approval"] = deny(lambda: opening.prepare(
            opening.LOCAL_STATE, replay.PROJECT / left["plan"]["path"], plan_sha256=left["plan"]["sha256"],
            approved_registry_path=registered["path"], registry_sha256=registered["sha256"]), "OPENING_NO_APPROVED_NATIVE_RUN")
        refused["output_cannot_write_into_policy_state"] = deny(lambda: proposal.propose("value", state=state, output=state),
                                                               "CASH_PROPOSAL_ISOLATED_STATE_OR_OUTPUT_REQUIRED")
        refused["canonical_input_requires_fixed_output"] = deny(lambda: proposal.propose("value", state=opening.LOCAL_STATE, output=output),
                                                                "CASH_PROPOSAL_CANONICAL_OUTPUT_REQUIRED")
        second_time = first_time + timedelta(minutes=2)
        new_schedule = first_decision.save(store, "value", active["config_id"], **first_args,
                                         expected_schedule_revision=schedule["schedule_id"], first_decision_at=second_time.isoformat())
        new = prepare_cash()
        assert new["application_sha256"] != left["application_sha256"] and len(list(output.iterdir())) == 8
        assert read_artifact(new["settlement_source"])["first_decision_schedule"] == first_decision.identity(new_schedule)
        assert read_artifact(left["settlement_source"]) == source

        def stale():
            with store.transaction() as db:
                return first_decision.recheck(store, db, "value", store.now(), first_decision.identity(schedule))
        refused["old_schedule_can_no_longer_be_issued"] = deny(stale, "FIRST_DECISION_SCHEDULE_SUPERSEDED")
        before_fail = sorted(output.iterdir())
        clock_value[0] = second_time
        refused["at_decision_deadline"] = deny(prepare_cash, "FIRST_DECISION_DEADLINE_PASSED")
        clock_value[0] += timedelta(seconds=1)
        store.mutate("withdraw", "value", active["config_id"], "isolated_test_only", active_id=active["config_id"], confirmed=True)
        assert prepare_cash()["status"] == "missing_effective_usd" and sorted(output.iterdir()) == before_fail
        assert original == {str(path): read_sha(path) for path in anchors}

    return {"status": "PASS_PRIVATE_PRODUCTION_SHAPED_CASH_PROPOSAL",
        "fixture": str(root), "frozen_portal_draft": source["portal_draft"], "frozen_schedule": source["first_decision_schedule"],
        "initial_cash": application["initial_cash"], "actual_private_recording_time": source["received_at"],
        "original_native_plan": left["plan"], "original_settlement_source": left["settlement_source"], "approval_application": left["application"],
        "approval_application_sha256": left["application_sha256"], "exact_retry_same_artifacts": True,
        "interrupted_generation_reused_original_recording_and_source": True,
        "concurrent_same_input_same_artifacts": True, "before_baseline_no_output": True, "original_03_refusal": refused,
        "policy_database_read_only_in_proposal": True, "real_approval_created": False,
        "formal_registered_or_admitted": False, "production_files_unchanged": original}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
