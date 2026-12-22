"""Verify native refusal and isolated serialization without inventing an approval."""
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
import managed_cash_approval as release
import verify_issuer as prior

native, proposal, opening, registry, replay = release.native, release.proposal, release.opening, release.registry, release.replay
document, instant, deny, read_sha = prior.document, prior.instant, prior.deny, prior.read_sha
CONTROL = "isolated_registry_writer_control_only"


def controller_fixture(root, published, compete):
    baseline_path = root / "baseline.json"
    baseline = {"schema": registry.SCHEMA, "scope": CONTROL, "calendar": native.sealed(native.REGISTRY, native.REGISTRY_SHA)["calendar"],
                "runs": {}}
    baseline_path.write_text(document(baseline)[0])
    baseline_sha = read_sha(baseline_path)
    catalog = root / "releases"
    catalog.mkdir()
    trusted_control = [None]

    def load():
        return registry.read(catalog, replay.PROJECT, baseline_path, baseline_sha, baseline, trusted_control[0], CONTROL)

    def install(expected, run, row):
        with release.review_writer(catalog):
            head, versions = load()
            if run in versions[head][1]["runs"]:
                assert versions[head][1]["runs"][run] == row
                return {"status": "already_published_fixture", "head": head}
            release.require(expected == head, "CASH_APPROVAL_HEAD_CHANGED")
            value = release.next_registry(versions[head][1], baseline_sha, head, run, row)
            staged = release.stage_version(catalog, catalog, replay.PROJECT, value)
            pointer = catalog / "CURRENT.json"
            with release.io["sibling_bytes"](pointer, document(staged["proposed_current"])[0].encode(), 0o600) as temp:
                os.replace(temp, pointer)
            release.io["fsync_dir"](catalog)
            trusted_control[0] = staged["proposed_trusted_head"]
            assert load()[0] == trusted_control[0]
            return {"status": "published_fixture", "head": trusted_control[0]}

    def fixture_rows(run, row, scope):
        assert scope == CONTROL and row["source_scope"] == CONTROL and row["approval_release"]["source"] == {"kind": CONTROL}

    def entry(material):
        row = material["bundle"]["unapproved_registration_fields"]
        proof = {"owner": material["owner"], "purpose": "cash_opening_only", "application_sha256": document(material)[1],
                 "source": {"kind": CONTROL}}
        return material["run_id"], row | {"source_scope": CONTROL, "approval_release": proof}

    one, two = entry(published), entry(compete)
    with patch.object(registry, "_added_approval", side_effect=fixture_rows):
        both = Barrier(2)
        def contender(args):
            both.wait(timeout=10)
            try:
                return install(baseline_sha, *args)
            except ValueError as error:
                return str(error)
        with ThreadPoolExecutor(max_workers=2) as workers:
            replies = list(workers.map(contender, (one, two)))
        assert replies.count("CASH_APPROVAL_HEAD_CHANGED") == 1
        winner = next(result for result in replies if isinstance(result, dict))
        pos = replies.index(winner)
        winner_item, other_item = (one, two) if pos == 0 else (two, one)
        assert install(baseline_sha, *winner_item) == {"status": "already_published_fixture", "head": winner["head"]}
        newest = install(winner["head"], *other_item)
        _, chain = load()
        assert len(chain) == 3 and chain[winner["head"]][1]["runs"] == {winner_item[0]: winner_item[1]}
        assert len(chain[newest["head"]][1]["runs"]) == 2
        winner_application = published if pos == 0 else compete
        prior_version = release.known_release(chain, winner_application)
        assert prior_version["registry"]["sha256"] == winner["head"]
    forbidden_read = deny(load, "MANAGED_REGISTRY_ADDED_RUN_APPROVAL_INVALID")
    return {"private_competition": replies, "retained_prior": winner["head"], "final_head": newest["head"],
            "unmodified_original_reader_refuses_control_history": forbidden_read}


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    source_path = Path(proposal.__file__)
    anchors = [opening.CANONICAL_REGISTRY, opening.LOCAL_STATE / "policies.sqlite3", source_path,
               Path(native.__file__), Path(registry.__file__), Path(opening.__file__)]
    before = {str(path): read_sha(path) for path in anchors}
    assert before[str(source_path)] == "26dd310c46579ff71703ad9ec647782a1ff0aac647c4469bbfc8aba3e4645fc9"
    overlay = HERE / "managed_cash_proposal_overlay.py"
    exec(compile(overlay.read_bytes(), str(overlay), "exec"), proposal.__dict__)
    root = Path(mkdtemp(prefix="isolated-cash-approval-", dir=HERE))
    state, output = root / "state", root / "source"
    state.mkdir()

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            modes = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
            if args[2] & modes:
                assert Path(os.fsdecode(args[0])).resolve().is_relative_to(root), args[0]
        if event == "sqlite3.connect":
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/"), args[0]
        assert not event.startswith(("socket.", "subprocess."))

    sys.addaudithook(fence)
    calendar = native.registry()["calendar"]
    closes = native.sessions(calendar, include_previous=True)
    close = instant(closes["2026-12-09"])
    first_open = instant(prior.cold.sources.session_times(calendar, "2026-12-10")[0])
    clock_value = [close - timedelta(minutes=9)]
    clock = lambda: clock_value[0]
    store = prior.SimulationPolicies(state / "policies.sqlite3", clock=clock)
    store.initialize()
    refused = {}
    sources = {}
    with patch.object(prior.SimulationPolicies, "now", lambda _: prior.cold.now_text(clock)):
        for scope, strategy, cash in (("value", "PRIVATE_ALPHA", "325.44"), ("short_term", "PRIVATE_BETA", "171.76")):
            active = prior.policy(store, scope, clock_value)
            clock_value[0] += timedelta(seconds=1)
            draft = proposal.opening_draft.save(store, scope, active["config_id"], "",
                opening_strategy_id=strategy, initial_cash=cash, fee_bps="2")
            decision = first_open - timedelta(minutes=40)
            proposed = {"draft_id": draft["draft_id"], "draft_sha256": document(draft)[1],
                        "calendar_sha256": document(calendar)[1], "expected_schedule_revision": "",
                        "first_decision_at": decision.isoformat()}
            proposal.first_decision.save(store, scope, active["config_id"], **proposed)
            sources[scope] = proposed, active, draft
        clock_value[0] = close + timedelta(seconds=7)
        receipts = {scope: proposal.propose(scope, state=state, output=output) for scope in sources}
        apps = {scope: release.artifact(output, "application", receipt["application"]) for scope, receipt in receipts.items()}
        approved = apps["value"]
        app_ref = receipts["value"]["application"]
        with store.transaction() as db:
            checked = release.recheck_materials(store, db, "value", store.now(), output, app_ref, approved)
            assert checked["initial_cash"] == "325.44" and checked["binding"]["strategy_id"] == "PRIVATE_ALPHA"
            wrong_application = approved | {"purpose": "opening_execution"}
            refused["cash_purpose_changed"] = deny(lambda: release.recheck_materials(
                store, db, "value", store.now(), output, app_ref, wrong_application), "CASH_APPROVAL_PROPOSAL_READBACK_CHANGED")
        refused["isolated_proposal_excluded"] = deny(lambda: release.cash_application(output, app_ref),
                                                     "CASH_APPROVAL_REQUIRES_CANONICAL_CASH_PROPOSAL")
        refused["control_proof_excluded"] = deny(lambda: release.signed_row(approved, {"kind": CONTROL}),
                                                  "CASH_APPROVAL_REAL_NATIVE_PROOF_REQUIRED")

        native_chat = "77185320-a82b-4bfc-a5ce-010c470e523c"
        outside = root / f"isolated-rollout-{native_chat}.jsonl"
        outside.write_text('{"type":"isolated_negative_source_only"}\n')
        text_ref = {"path": str(outside), "offset": 0, "length": 1, "sha256": "0" * 64}
        evidence = {"session_id": native_chat, "assistant": text_ref, "user": text_ref | {"offset": 1}}
        refused["outside_native_transcript_excluded"] = deny(lambda: release.verify_native_read_only(
            evidence, approved, document(approved)[1], expected_session=native_chat, at=store.now()),
            "OPENING_APPROVAL_WRONG_NATIVE_SOURCE")
        refused["wrong_native_conversation_excluded"] = deny(lambda: release.verify_native_read_only(
            evidence, approved, document(approved)[1], expected_session="11111111-2222-4333-8444-555555555555", at=store.now()),
            "OPENING_APPROVAL_WRONG_NATIVE_CHAT")
        refused["no_production_release_output"] = deny(lambda: release.review_writer(native.REGISTRY_RELEASES).__enter__(),
                                                       "CASH_APPROVAL_STAGE_OUTPUT_NOT_PRIVATE")
        refused["no_direct_production_version_write"] = deny(lambda: release.stage_version(
            native.REGISTRY_RELEASES, native.REGISTRY_RELEASES, replay.PROJECT, {}), "CASH_APPROVAL_STAGE_OUTPUT_NOT_PRIVATE")
        portal_selection = proposal.selected_inputs(store, "value")[2]
        recording = output / f"recording.{document(portal_selection)[1]}.json"
        correct = recording.read_bytes()
        recording.write_bytes(correct + b" ")
        with store.transaction() as db:
            refused["actual_recording_tampered"] = deny(lambda: release.recheck_materials(
                store, db, "value", store.now(), output, app_ref, approved), "CASH_APPROVAL_ORIGINAL_RECORDING_CHANGED")
        recording.write_bytes(correct)
        source = replay.PROJECT / receipts["value"]["settlement_source"]["path"]
        raw = source.read_bytes()
        source.write_bytes(raw + b" ")
        with store.transaction() as db:
            refused["cash_settlement_tampered"] = deny(lambda: release.recheck_materials(
                store, db, "value", store.now(), output, app_ref, approved), "OPENING_FILE_DIGEST_DRIFT")
        source.write_bytes(raw)
        plan = replay.PROJECT / receipts["value"]["plan"]["path"]
        raw_plan = plan.read_bytes()
        plan.write_bytes(raw_plan + b" ")
        with store.transaction() as db:
            refused["opening_plan_tampered"] = deny(lambda: release.recheck_materials(
                store, db, "value", store.now(), output, app_ref, approved), "OPENING_FILE_DIGEST_DRIFT")
        plan.write_bytes(raw_plan)
        clock_value[0] += timedelta(seconds=1)
        args, effective, _ = sources["value"]
        old = proposal.first_decision.inspect(store, "value")["schedule"]
        proposal.first_decision.save(store, "value", effective["config_id"], **(args | {
            "expected_schedule_revision": old["schedule_id"], "first_decision_at": (decision + timedelta(minutes=2)).isoformat()}))
        with store.transaction() as db:
            refused["decision_replaced"] = deny(lambda: release.recheck_materials(
                store, db, "value", store.now(), output, app_ref, approved), "CASH_APPROVAL_SCHEDULE_OR_DRAFT_CHANGED")
        clock_value[0] = decision
        with store.transaction() as db:
            refused["decision_deadline_passed"] = deny(lambda: release.recheck_materials(
                store, db, "short_term", store.now(), output, receipts["short_term"]["application"], apps["short_term"]),
                "FIRST_DECISION_DEADLINE_PASSED")
        clock_value[0] += timedelta(seconds=1)
        prior.policy(store, "short_term", clock_value)
        with store.transaction() as db:
            refused["superseded_policy"] = deny(lambda: release.recheck_materials(
                store, db, "short_term", store.now(), output, receipts["short_term"]["application"], apps["short_term"]),
                "CASH_APPROVAL_PORTAL_INPUTS_UNAVAILABLE")
        structural = controller_fixture(root, approved, apps["short_term"])
    assert before == {str(path): read_sha(path) for path in anchors}
    assert native.REGISTRY_TRUSTED_HEAD_SHA is None and not (native.REGISTRY_RELEASES / "CURRENT.json").exists()
    return {"status": "PASS_ISOLATED_CASH_APPROVAL_STAGE_AND_CANONICAL_REFUSAL", "fixture": str(root),
        "matching_proposal_validated": True, "private_rejected": refused, "isolated_writer_history": structural,
        "real_native_application_approved": False, "production_writes": 0, "production_before_after": before}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
