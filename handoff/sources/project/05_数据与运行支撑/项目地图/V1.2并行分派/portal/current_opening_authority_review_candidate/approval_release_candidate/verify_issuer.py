"""Prove private publication, ownership races, provenance refusals and original 03 consumption."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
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
import issuer as release
import provenance as source

cold, opening, native, replay = release.cold, release.opening, release.native, release.replay
document, instant = release.document, release.instant
from domains.user_config.store import SimulationPolicies


def read_sha(path):
    return sha256(path.read_bytes()).hexdigest()


def deny(function, expected):
    try:
        function()
    except (ValueError, KeyError) as exc:
        assert getattr(exc, "code", str(exc)) == expected, repr(exc)
        return expected
    raise AssertionError("UNEXPECTED_PRIVATE_ACCEPTANCE:" + expected)


def deposit_settings():
    return {"budget": "1000.00", "currency": "USD", "risk_preference": "private fixture",
            "max_order_qty": "4", "max_positions": 4, "max_position_pct": "25",
            "max_gross_exposure_pct": "100", "max_drawdown_pct": "20",
            "limit_action": "block_new", "drawdown_action": "pause_and_review"}


def policy(store, scope, ts):
    old = store.state(scope)["revision"]
    draft = store.mutate("draft", scope, old, "isolated_test_only", settings=deposit_settings())
    ts[0] += timedelta(seconds=1)
    return store.mutate("activate", scope, draft["config_id"], "isolated_test_only",
                        draft_id=draft["config_id"], draft_hash=document(draft)[1], confirmed=True)


def row(role, text, at):
    payload = {"type": "message", "role": role, "content": [
        {"type": "output_text" if role == "assistant" else "input_text", "text": text}]}
    event = {"type": "response_item", "payload": payload, "timestamp": at.isoformat()}
    if role == "assistant":
        payload["channel"] = "final"
    else:
        event["metadata"] = {"client_authored": False, "retained_source": {"complete": True, "id": {"role": "user"}}}
        payload["internal_chat_message_metadata_passthrough"] = {"content_item_metadata": [{"provenance": {"type": "user"}}]}
    return event


def conversation(application, at, reply="授权"):
    run_approval = document(application)[1]
    return {"scope": release.CONTROL, "source": "isolated_memory_control", "session_id": "CONTROL_CHAT",
            "presented_session": "CONTROL_CHAT", "approved_session": "CONTROL_CHAT",
            "before_reply": [], "after_reply": [],
            "presented": row("assistant", source.presentation(application, run_approval), at),
            "approved": row("user", reply, at)}


def native_control(root, session, transcript):
    file = root / f"isolated-control-rollout-{session}.jsonl"
    header = {"type": "session_meta", "payload": {"id": session}}
    with file.open("wb") as stream:
        def append(row):
            raw = (json.dumps(row, ensure_ascii=False) + "\n").encode()
            ref = {"path": str(file), "offset": stream.tell(), "length": len(raw), "sha256": sha256(raw).hexdigest()}
            stream.write(raw)
            return ref
        append(header)
        shown = append(transcript["presented"])
        for event in transcript["before_reply"]:
            append(event)
        reply = append(transcript["approved"])
        for event in transcript["after_reply"]:
            append(event)
    return {"session_id": session, "assistant": shown, "user": reply}


def file_ref(root, name, value):
    path = root / name
    path.write_text(document(value)[0])
    return release.record_ref(path)


def publishers(root, run, at):
    roles = release.sources
    license_ref = file_ref(root, "market-control-license.json", {
        "schema": roles.LICENSE_SCHEMA, "scope": release.CONTROL, "mode": replay.MODE, "producer_id": "CONTROL_05",
        "source_id": "CONTROL_PRICE_ONLY", "price_use": "raw_open_execution", "quantity_basis": "verified_open_executable",
        "asset_class": "common_stock", "currency": "USD"})
    return file_ref(root, "publisher-control-binding.json", {
        "schema": roles.PUBLISHERS_SCHEMA, "scope": release.CONTROL, "run_id": run, "authorized_at": at.isoformat(),
        "publishers": {roles.TARGET: {"producer_id": "CONTROL_02", "public_key": "0a" * 32},
                       roles.MARKET: {"producer_id": "CONTROL_05", "public_key": "0b" * 32,
                                      "source_id": "CONTROL_PRICE_ONLY", "license": license_ref}}})


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    root = Path(mkdtemp(prefix="isolated-issuance-", dir=HERE))
    registry_path, policy_path = opening.CANONICAL_REGISTRY, opening.LOCAL_STATE / "policies.sqlite3"
    original = [read_sha(registry_path), read_sha(policy_path)]

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), path
        if event == "sqlite3.connect":
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/"), args[0]
        assert not event.startswith(("socket.", "subprocess."))

    sys.addaudithook(fence)
    state, catalog, race, unauthorized = [root / name for name in ("state","catalog","race","unauthorized")]
    for directory in (state, catalog, race, unauthorized):
        directory.mkdir()
    dates = native.sessions(native.registry()["calendar"], include_previous=True)
    baseline, first = "2026-12-09", "2026-12-10"
    cut = instant(dates[baseline])
    decision = instant(cold.sources.session_times(native.registry()["calendar"], first)[0]) - timedelta(minutes=30)
    ts = [cut - timedelta(hours=2)]
    clock = lambda: ts[0]
    store = SimulationPolicies(state / "policies.sqlite3", clock=clock)
    store.initialize()
    with patch.object(SimulationPolicies, "now", lambda _: cold.now_text(clock)),          patch.object(replay, "now", clock), patch.object(opening, "CONTROL_DIR", root),          patch.object(release.sources, "CONTROL_DIR", root):
        intents = {}
        for tag in ("value", "short_term", "combined"):
            ts[0] += timedelta(seconds=1)
            active = policy(store, tag, ts)
            ts[0] += timedelta(seconds=1)
            intents[tag] = cold.capture(state, strategy=tag, strategy_id="CONTROL_" + tag,
                                        expected_policy_id=active["config_id"], initial_cash="100.00", fee_bps=5,
                                        first_session=first, first_decision_at=decision.isoformat(), clock=clock)
        ts[0] = cut + timedelta(seconds=5)
        bundles = {}
        for tag, intent in intents.items():
            cold.settle(state, intent["owner"], clock=clock)
            bundles[tag] = cold.bundle(state, intent["owner"], root, clock=clock)

        def request(tag, destination, purpose="cash_opening_only", publisher_ref=None):
            return release.draft(state, destination, intents[tag]["owner"], bundles[tag],
                                 purpose=purpose, publishers_ref=publisher_ref, clock=clock)

        def issue(application, destination, approval=None, sha=None):
            return release.publish_control(state, destination, application, sha or document(application)[1],
                                           clock=clock, conversation=approval or conversation(application, ts[0]))

        before_draft = read_sha(state / "policies.sqlite3")
        app = request("value", catalog)
        assert read_sha(state / "policies.sqlite3") == before_draft and not list(catalog.iterdir())
        digest = document(app)[1]
        responses = {}
        wrong_source = conversation(app, ts[0]) | {"source": "assistant_summary"}
        responses["wrong_source"] = deny(lambda: issue(app, unauthorized, wrong_source), "OPENING_APPROVAL_WRONG_SOURCE")
        wrong_actor = conversation(app, ts[0])
        wrong_actor["approved"]["metadata"]["client_authored"] = True
        responses["client_authored_actor"] = deny(lambda: issue(app, unauthorized, wrong_actor),
                                                   "OPENING_APPROVAL_EXPLICIT_NATIVE_USER_DECISION_REQUIRED")
        mixed_approval = conversation(app, ts[0])
        mixed_approval["approved"]["payload"]["content"].append({"type": "input_image"})
        responses["approval_with_unverified_attachment"] = deny(lambda: issue(app, unauthorized, mixed_approval),
                                                                  "OPENING_APPROVAL_EXPLICIT_NATIVE_USER_DECISION_REQUIRED")
        wrong_chat = conversation(app, ts[0]) | {"approved_session": "OTHER_CONTROL_CHAT"}
        responses["wrong_chat"] = deny(lambda: issue(app, unauthorized, wrong_chat), "OPENING_APPROVAL_WRONG_OR_SUPERSEDED_CHAT")
        amount_changed = conversation(app, ts[0])
        amount_changed["presented"]["payload"]["content"][0]["text"] = \
            source.presentation(app, digest).replace("USD 模拟初始现金 100.00", "USD 模拟初始现金 101.00")
        responses["displayed_cash_does_not_match"] = deny(
            lambda: issue(app, unauthorized, amount_changed), "OPENING_APPROVAL_WRONG_PRESENTED_APPLICATION")
        accepted_replies = ["确认", "授权", "全部授权", "按上述范围执行", "批准该模拟运行。",
                            f"批准模拟运行 {digest}"]
        for reply in accepted_replies:
            positive = source.verify_control(conversation(app, ts[0], reply), app, digest, ts[0].isoformat())
            assert positive["kind"] == "ISOLATED_MEMORY_CONTROL_ONLY"
        wrong_replies = {"wrong_confirmation_sha": f"批准模拟运行 {'0' * 64}", "did_not_approve": "不批准",
                         "revoked": "撤回我的批准", "conditional": "授权，但请先重新核对资金",
                         "changed_scope": "批准该模拟运行，改用 200 美元"}
        for name, reply in wrong_replies.items():
            responses[name] = deny(lambda: issue(app, unauthorized, conversation(app, ts[0], reply)),
                                   "OPENING_APPROVAL_EXPLICIT_NATIVE_USER_DECISION_REQUIRED")
        old_display = conversation(app, ts[0])
        old_display["presented"]["timestamp"] = (instant(app["created_at"]) - timedelta(seconds=1)).isoformat()
        responses["old_display"] = deny(lambda: issue(app, unauthorized, old_display),
                                        "OPENING_APPROVAL_CLOCK_TOO_LATE_OR_INVALID")
        wrong_run = deepcopy(app)
        wrong_run["run_id"] = "0" * 64
        responses["wrong_run"] = deny(lambda: issue(wrong_run, unauthorized), "OPENING_APPROVAL_DRAFT_BINDING_CHANGED")
        responses["wrong_draft_sha"] = deny(lambda: issue(app, unauthorized, sha="0" * 64),
                                            "OPENING_APPROVAL_APPLICATION_SHA_OR_SCOPE_WRONG")
        wrong_plan = deepcopy(app)
        wrong_plan["bundle"]["plan"]["sha256"] = "0" * 64
        responses["wrong_plan_sha"] = deny(lambda: issue(wrong_plan, unauthorized), "OPENING_FILE_DIGEST_DRIFT")
        wrong_settlement = deepcopy(app)
        wrong_settlement["bundle"]["unapproved_registration_fields"]["opening_admission"]["settlement_source"]["sha256"] = "0" * 64
        responses["wrong_settle_sha"] = deny(lambda: issue(wrong_settlement, unauthorized), "OPENING_FILE_DIGEST_DRIFT")
        responses["missing_execution_publishers"] = deny(
            lambda: request("value", unauthorized, "opening_execution"), "OPENING_APPROVAL_PUBLISHERS_REQUIRED_FOR_EXECUTION")
        replies = conversation(app, ts[0])
        replies["approved"]["timestamp"] = decision.isoformat()
        responses["approval_after_decision"] = deny(
            lambda: source.verify_control(replies, app, digest, (decision + timedelta(seconds=1)).isoformat()),
            "OPENING_APPROVAL_CLOCK_TOO_LATE_OR_INVALID")
        native_chat = "77185320-a82b-4bfc-a5ce-010c470e523c"
        fake_source = {"path": str(root / f"rollout-{native_chat}.jsonl"), "offset": 0, "length": 1, "sha256": "0" * 64}
        responses["fixture_cannot_be_real_transcript"] = deny(lambda: source.verify_native_read_only(
            {"session_id": native_chat, "assistant": fake_source, "user": fake_source}, app, digest,
            expected_session=native_chat, at=ts[0].isoformat()), "OPENING_APPROVAL_WRONG_NATIVE_SOURCE")
        with patch.object(source, "NATIVE_ROOT", root):
            def inspect_control(transcript):
                receipt = native_control(root, native_chat, transcript)
                return source.verify_native_read_only(receipt, app, digest, expected_session=native_chat,
                                                      at=ts[0].isoformat())
            assert inspect_control(conversation(app, ts[0], "按上述范围执行"))["session_id"] == native_chat
            intervening = conversation(app, ts[0], "授权")
            intervening["before_reply"] = [row("user", "先改范围", ts[0])]
            responses["intervening_user"] = deny(lambda: inspect_control(intervening),
                                                "OPENING_APPROVAL_NATIVE_CONTEXT_SUPERSEDED")
            old_presentation = conversation(app, ts[0], "确认")
            old_presentation["before_reply"] = [row("assistant", "已展示另一草案", ts[0])]
            responses["superseded_presentation"] = deny(lambda: inspect_control(old_presentation),
                                                        "OPENING_APPROVAL_NATIVE_CONTEXT_SUPERSEDED")
            superseded = conversation(app, ts[0], "确认")
            superseded["after_reply"] = [row("user", "撤回授权", ts[0])]
            responses["later_user_revocation"] = deny(lambda: inspect_control(superseded),
                                                     "OPENING_APPROVAL_NATIVE_LATER_USER_INSTRUCTION")
        other = request("short_term", unauthorized)
        ts[0] += timedelta(seconds=1)
        policy(store, "short_term", ts)
        responses["policy_version_changed"] = deny(lambda: issue(other, unauthorized), "POLICY_VERSION_CHANGED")
        assert not list(unauthorized.iterdir())

        binding = publishers(root, bundles["combined"]["run_id"], ts[0])
        responses["wrong_execution_publisher_sha"] = deny(
            lambda: request("combined", unauthorized, "opening_execution", binding | {"sha256": "0" * 64}),
            "OPENING_FILE_DIGEST_DRIFT")
        run_a = request("value", race)
        run_b = request("combined", race, "opening_execution", binding)
        gate = Barrier(2)
        def compete(application):
            approval = conversation(application, ts[0])
            gate.wait(timeout=10)
            try:
                return issue(application, race, approval)["status"]
            except ValueError as issue_error:
                return str(issue_error)
        with ThreadPoolExecutor(max_workers=2) as workers:
            race_outcomes = sorted(workers.map(compete, (run_a, run_b)))
        assert race_outcomes == ["OPENING_APPROVAL_COMPETING_RELEASE_REVIEW_REQUIRED", "published_private"]
        assert len(list(race.glob("registry.*.json"))) == 1

        interrupted = root / "interrupted"
        interrupted.mkdir()
        interrupted_app = request("value", interrupted)
        fixed_conversation = conversation(interrupted_app, ts[0])
        with patch.object(release.os, "replace", side_effect=OSError("PRIVATE_BEFORE_POINTER_SWITCH")):
            try:
                issue(interrupted_app, interrupted, fixed_conversation)
            except OSError as interruption:
                assert str(interruption) == "PRIVATE_BEFORE_POINTER_SWITCH"
            else:
                raise AssertionError("EXPECTED_PRIVATE_POINTER_INTERRUPTION")
        orphan, = interrupted.glob("registry.*.json")
        assert not (interrupted / "CURRENT.json").exists()
        recovered = issue(interrupted_app, interrupted, fixed_conversation)
        assert recovered["registry"] == release.record_ref(orphan)
        assert list(interrupted.glob("registry.*.json")) == [orphan]

        execution_catalog = root / "execution"
        execution_catalog.mkdir()
        execution = request("combined", execution_catalog, "opening_execution", binding)
        execution_ref = issue(execution, execution_catalog)["registry"]
        execution_registry = release.reference(execution_ref)
        assert execution_registry["runs"][execution["run_id"]]["open_input_publishers"] == binding

        author = conversation(app, ts[0], "按上述范围执行")
        first_release = issue(app, catalog, author)
        second_release = issue(app, catalog, author)
        assert first_release["registry"] == second_release["registry"] and second_release["status"] == "replayed_private"
        assert len(list(catalog.glob("registry.*.json"))) == 1
        competitor = request("value", catalog)
        ts[0] += timedelta(seconds=1)
        competitor["created_at"] = ts[0].isoformat()
        responses["different_application_same_run"] = deny(lambda: issue(competitor, catalog),
                                                          "OPENING_APPROVAL_COMPETING_APPLICATION_FOR_RUN")
        pointer_sha = read_sha(catalog / "CURRENT.json")
        registry_ref = first_release["registry"]
        file = replay.PROJECT / registry_ref["path"]
        plan_ref = app["bundle"]["plan"]
        options = {"plan_sha256": plan_ref["sha256"], "approved_registry_path": file, "registry_sha256": registry_ref["sha256"]}
        plan = replay.PROJECT / plan_ref["path"]
        prepared = opening.prepare(state, plan, **options)[3]
        admitted = opening.admit(state, plan, **options)
        assert prepared["registry_sha256"] == registry_ref["sha256"] and admitted["status"] == "admitted"
        assert issue(app, catalog, author) == second_release
        assert read_sha(catalog / "CURRENT.json") == pointer_sha
        ts[0] = decision
        responses["publish_at_first_decision"] = deny(lambda: issue(run_b, race),
                                                    "COLD_START_CANNOT_CATCH_UP_AFTER_FIRST_DECISION")
        assert [read_sha(registry_path), read_sha(policy_path)] == original
    return {"status": "PASS_PRIVATE_IMMUTABLE_03_OPENING_ISSUANCE_AND_NATIVE_READBACK",
            "scope": release.CONTROL, "fixture": str(root), "issued_version": first_release["registry"],
            "exact_reentry": second_release["status"], "native_reentry": "same private issued version accepted",
            "native_opening_receipt": admitted["receipt"], "competition": race_outcomes,
            "interrupted_pointer_recovered_reusing_exact_registry": recovered["registry"],
            "publisher_refs_mode": {"cash_opening_only": "no 02/05 execution authority", "execution": execution_ref},
            "isolated_native_transcript_roundtrip": "fresh adjacent natural response accepted by native reader",
            "accepted_private_confirmation_forms": [*accepted_replies[:-1], "含正确草案摘要的批准"],
            "refused": responses, "canonical_authority_unchanged": True, "actual_native_user_approval_found": False,
            "production_writes": 0, "network_calls": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
