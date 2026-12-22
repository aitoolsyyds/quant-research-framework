"""Exercise the planned paper-only authorization with explicitly isolated identities."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed_open_approval_scope as scope
from domains.user_config import managed_cash_approval as approval, managed_registry_release as registry
import verify_issuer as cash_fixture

native, sources, target, evidence, market, replay = scope.native, scope.sources, scope.target, scope.evidence, scope.market, scope.replay
from performance import document, instant


def deny(call, reason):
    try:
        call()
    except (ValueError, KeyError) as error:
        assert getattr(error, "code", str(error)) == reason, repr(error)
        return reason
    raise AssertionError("UNEXPECTED_PRIVATE_ACCEPTANCE:" + reason)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def overlay():
    sys.modules["domains.user_config.managed_open_approval_scope"] = scope
    donor = approval.DONOR / "provenance.py"
    private_donor = HERE / "provenance_overlay.py"
    donor_bytes = private_donor.read_bytes()
    provenance = sys.modules["provenance"]
    exec(compile(donor_bytes, str(private_donor), "exec"), provenance.__dict__)
    original = Path.read_bytes
    with patch.object(Path, "read_bytes", lambda path: donor_bytes if path == donor else original(path)):
        candidate = HERE / "approval_overlay.py"
        exec(compile(candidate.read_bytes(), str(candidate), "exec"), approval.__dict__)
    for module, filename in ((sources, "sources_overlay.py"), (target, "target_overlay.py"), (registry, "registry_overlay.py")):
        candidate = HERE / filename
        exec(compile(candidate.read_bytes(), str(candidate), "exec"), module.__dict__)


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    anchors = [Path(module.__file__) for module in (approval, sources, target, registry)]
    anchors.extend([approval.DONOR / "provenance.py", native.REGISTRY, approval.opening.LOCAL_STATE / "policies.sqlite3"])
    before = {str(path): digest(path) for path in anchors}
    overlay()
    root = Path(mkdtemp(prefix="isolated-opening-execution-", dir=HERE))

    def fence(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            modes = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
            if args[2] & modes:
                assert Path(os.fsdecode(args[0])).resolve().is_relative_to(root), args[0]
        if event == "sqlite3.connect":
            canonical_read = (approval.opening.LOCAL_STATE / "policies.sqlite3").as_uri() + "?mode=ro"
            assert args[0].startswith(root.as_uri() + "/") or args[0].startswith(str(root) + "/") or args[0] == canonical_read
        assert not event.startswith(("socket.", "subprocess."))
    sys.addaudithook(fence)

    def file(name, value):
        path = root / f"{name}.json"
        path.write_text(document(value)[0], encoding="utf-8")
        return {"path": path.relative_to(replay.PROJECT).as_posix(), "sha256": digest(path)}

    origin = native.registry()["calendar"]
    session = "2026-12-10"
    opening, closes = sources.session_times(origin, session)
    decision = instant(opening) - timedelta(minutes=35)
    now = decision - timedelta(minutes=4)
    selected = {"session_date": session, "decision_at": decision.isoformat().replace("+00:00", "Z"),
                "open_at": opening, "close_at": closes[session]}
    state, proposals = root / "state", root / "proposals"
    state.mkdir()
    clock_value = [instant(closes["2026-12-09"]) - timedelta(minutes=30)]
    clock = lambda: clock_value[0]
    store = cash_fixture.SimulationPolicies(state / "policies.sqlite3", clock=clock)
    store.initialize()
    choice = approval.proposal
    with patch.object(cash_fixture.SimulationPolicies, "now", lambda _: cash_fixture.cold.now_text(clock)):
        policy = cash_fixture.policy(store, "value", clock_value)
        clock_value[0] += timedelta(seconds=1)
        draft = choice.opening_draft.save(store, "value", policy["config_id"], "",
            opening_strategy_id="CONTROL_VALUE", initial_cash="100.00", fee_bps="2")
        choice.first_decision.save(store, "value", policy["config_id"], draft_id=draft["draft_id"],
            draft_sha256=document(draft)[1], calendar_sha256=document(origin)[1], expected_schedule_revision="",
            first_decision_at=selected["decision_at"])
        clock_value[0] = now
        pending = choice.propose("value", state=state, output=proposals)
        assert pending["status"] == choice.STATUS
        base = approval.artifact(proposals, "application", pending["application"])
        with store.transaction() as db:
            selected_inputs = approval.recheck_materials(store, db, "value", store.now(), proposals,
                                                          pending["application"], base)
    run = base["run_id"]
    monetary = base["bundle"]["unapproved_registration_fields"] | {"source_scope": native.CONTROL}
    keys = {role: Ed25519PrivateKey.generate() for role in ("01", "02", "05", "review", "feed")}
    public = {role: key.public_key().public_bytes_raw().hex() for role, key in keys.items()}
    feed = {"schema": market.FEED_SCHEMA, "scope": sources.CONTROL, "source_id": "ISOLATED_SOURCE",
        "price_unit": market.PRICE_UNIT, "quantity_unit": market.QUANTITY_UNIT, "event_kind": market.EVENT_KIND,
        "quantity_basis": "verified_open_executable", "feed_id": "ISOLATED_FEED", "capacity_method_id": "ISOLATED_CAPACITY",
        "ingestor_id": "ISOLATED_FEED_RECEIVER", "ingestor_public_key": public["feed"], "instruments": {"CONTROL001": {}}}
    license_doc = {"schema": sources.LICENSE_SCHEMA, "scope": sources.CONTROL, "mode": replay.MODE,
        "producer_id": "ISOLATED_05", "source_id": "ISOLATED_SOURCE", "price_use": "raw_open_execution",
        "quantity_basis": "verified_open_executable", "asset_class": "common_stock", "currency": "USD",
        "valid_from": now.isoformat(), "valid_until": closes[session], "securities": ["CONTROL001"],
        "raw_open_feed": file("control-feed", feed)}
    publishers = {"schema": sources.PUBLISHERS_SCHEMA, "scope": sources.CONTROL, "run_id": run,
        "authorized_at": now.isoformat(), "publishers": {
            sources.TARGET: {"producer_id": "ISOLATED_02", "public_key": public["02"],
                "selection_reviewer": {"reviewer_id": "ISOLATED_REVIEWER", "public_key": public["review"]}},
            sources.MARKET: {"producer_id": "ISOLATED_05", "public_key": public["05"], "source_id": "ISOLATED_SOURCE",
                "license": file("control-license", license_doc)}}}
    one = {"schema": evidence.AUTHORITY, "scope": sources.CONTROL, "run_id": run, "path": "value",
        "policy_id": monetary["policy_id"], "policy_sha256": monetary["policy_sha256"], "strategy_id": "CONTROL_VALUE",
        "purpose": target.OPEN_DECISION_PURPOSE, "producer_id": "ISOLATED_01", "public_key": public["01"],
        "native_mode": evidence.P1_CONTROL}
    refs = file("control-publishers", publishers), file("control-01", one)
    control_base = base | {"bundle": base["bundle"] | {"unapproved_registration_fields": monetary}}
    failed = {}
    with ExitStack() as contexts:
        for module in (sources, evidence, market, target):
            contexts.enter_context(patch.object(module, "CONTROL_DIR", root))
        material = approval.derived_execution(control_base, pending["application"],
                                             selected_inputs, origin, *refs, now.isoformat())
        assert (material["run_id"], material["bundle"]["plan"], material["initial_cash"]) == (run, base["bundle"]["plan"], base["initial_cash"])
        assert material["opening_execution_window"] == selected and base["purpose"] == "cash_opening_only"
        rendering = approval.presentation(material, document(material)[1])
        assert all(key in rendering for key in ("ISOLATED_01", "ISOLATED_02", "ISOLATED_05", "ISOLATED_REVIEWER",
                                                 "ISOLATED_SOURCE", opening, license_doc["valid_until"]))
        assert "ISOLATED_01" not in approval.presentation(base, document(base)[1])
        row = monetary | {"open_input_publishers": refs[0], "open_01_evidence": refs[1], "opening_execution_window": selected}
        _, _, checked_publishers, checked_license = sources.publisher_authority(origin, row, run)
        assert evidence.evidence_authority(row, checked_publishers, run) == one
        assert market.feed_authority(checked_license, checked_publishers) == feed
        review = {"reviewer_id": "ISOLATED_REVIEWER", "payload": {"scope": sources.CONTROL, "batch_kind": "test_only"}}
        raw = document([target.REVIEW_ROLE, review["reviewer_id"], review["payload"]])[0].encode()
        review["signature"] = keys["review"].sign(raw).hex()
        assert target.acceptance(review, checked_publishers) == review["payload"]
        reviewed = decision + timedelta(seconds=2)
        actual_batch = {"schema": target.BATCH_SCHEMA, "scope": sources.CONTROL, "publisher": "02", "run_id": run,
            "session_date": session, "batch_id": "ISOLATED_EMPTY_SELECTION", "policy_id": monetary["policy_id"],
            "policy_sha256": monetary["policy_sha256"], "complete_batch": True, "valid_score_count": 0,
            "eligible_denominator": 1, "selected_count": 0, "signal_available_at": now.isoformat(),
            "project_received_at": now.isoformat(), "decision_at": selected["decision_at"], "batch_status": "COMPLETE_EMPTY"}
        batch_proof = {"schema": target.ACCEPTANCE_SCHEMA, "status": "INDEPENDENTLY_ACCEPTED", "scope": sources.CONTROL,
            "run_id": run, "session_date": session, "policy_id": monetary["policy_id"], "policy_sha256": monetary["policy_sha256"],
            "batch_id": actual_batch["batch_id"], "reviewed_at": reviewed.isoformat(), "original_target_id": None}
        empty_target = {"status": "NO_TARGET", "reason": "COMPLETE_EMPTY", "batch_id": actual_batch["batch_id"]}
        assert target.bound_batch(batch_proof, empty_target, actual_batch, row, origin, checked_publishers, run, session,
                                  reviewed.isoformat())[0] is None
        failed["02_empty_batch_at_wrong_decision"] = deny(lambda: target.bound_batch(batch_proof, empty_target,
            actual_batch | {"decision_at": opening}, row, origin, checked_publishers, run, session, reviewed.isoformat()),
            "OPEN_INPUT_OUTSIDE_APPROVED_FIRST_WINDOW")
        failed["wrong_independent_signature"] = deny(lambda: target.acceptance(review | {
            "signature": keys["02"].sign(raw).hex()}, checked_publishers), "02_OPEN_INDEPENDENT_REVIEW_SIGNATURE_INVALID")
        failed["no_authority_refs"] = deny(lambda: approval.prepare_execution({}, None, None),
                                           "OPEN_EXECUTION_REAL_ROLE_INPUTS_REQUIRED")
        failed["wrong_run"] = deny(lambda: scope.bind(origin, monetary, "9" * 64, selected, *refs, now.isoformat()),
                                   "OPEN_INPUT_PUBLISHER_AUTHORITY_SCOPE")
        failed["control_roles_are_not_canonical"] = deny(lambda: scope.bind(origin, monetary | {
            "source_scope": native.CURRENT}, run, selected, *refs, now.isoformat()), "OPEN_EXECUTION_CANONICAL_AUTHORITY_REQUIRED")
        failed["combined_has_no_original_01_path"] = deny(lambda: scope.bind(origin, monetary | {
            "policy_scope": "combined"}, run, selected, *refs, now.isoformat()), "OPEN_EXECUTION_NATIVE_01_PATH_UNAVAILABLE")
        bad = deepcopy(publishers)
        bad["publishers"][sources.TARGET]["selection_reviewer"]["public_key"] = public["05"]
        failed["reviewer_not_independent"] = deny(lambda: scope.bind(origin, monetary, run, selected,
            file("duplicated-reviewer", bad), refs[1], now.isoformat()), "02_OPEN_INDEPENDENT_REVIEWER_REQUIRED")
        bad_one = one | {"public_key": public["review"]}
        failed["01_and_reviewer_share_identity"] = deny(lambda: scope.bind(origin, monetary, run, selected, refs[0],
            file("shared-01-reviewer", bad_one), now.isoformat()), "01_OPEN_PUBLISHER_AND_02_REVIEWER_MUST_BE_INDEPENDENT")
        bad = deepcopy(publishers)
        for name, changes, reason in (
            ("no-verified-capacity", {"quantity_basis": "daily_volume"}, "OPEN_INPUT_EXECUTABLE_OPEN_NOT_COVERED"),
            ("license-not-valid-at-open", {"valid_until": opening}, "OPEN_EXECUTION_LICENSE_DOES_NOT_COVER_OPEN"),
            ("wrong-price-source", {"price_use": "adjusted_close"}, "OPEN_INPUT_EXECUTABLE_OPEN_NOT_COVERED"),
        ):
            bad["publishers"][sources.MARKET]["license"] = file(name, license_doc | changes)
            failed[name] = deny(lambda: scope.bind(origin, monetary, run, selected, file(name + "-roles", bad),
                    refs[1], now.isoformat()), reason)
        sources.check_execution_window(row, session, selected["decision_at"], opening, closes[session])
        failed["shifted_decision"] = deny(lambda: sources.check_execution_window(row, session, opening, opening, closes[session]),
                                           "OPEN_INPUT_OUTSIDE_APPROVED_FIRST_WINDOW")
        failed["wrong_session"] = deny(lambda: sources.check_execution_window(row, "2026-12-11",
            selected["decision_at"], opening, closes[session]), "OPEN_INPUT_OUTSIDE_APPROVED_FIRST_WINDOW")
        failed["different_native_open"] = deny(lambda: scope.bind(origin, monetary, run, selected | {
            "open_at": selected["decision_at"]}, *refs, now.isoformat()), "OPEN_EXECUTION_WINDOW_NOT_NATIVE")
        fake_grant = {"approval_release": {"owner": base["owner"], "application_sha256": document(base)[1],
                                          "purpose": "cash_opening_only", "source": {"kind": "isolated_control"}}}
        chain = {"0" * 64: (native.REGISTRY, {"runs": {run: fake_grant}})}
        failed["immutable_cash_approval_cannot_upgrade"] = deny(lambda: approval.known_release(chain, material),
                                                                 "CASH_APPROVAL_EXISTING_RUN_CONFLICT")
        assert approval.known_release(chain, base)["status"] == "already_published_read_only"
        row |= {"opening_admission": {"plan_sha256": "3" * 64, "authorized_at": now.isoformat()},
                "approval_release": fake_grant["approval_release"] | {"purpose": "opening_execution"}}
        failed["control_proof_not_accepted_by_registry"] = deny(lambda: registry._added_approval(run, row, native.CONTROL),
                                                                "MANAGED_REGISTRY_NATIVE_APPROVAL_REQUIRED")
        insufficient = dict(row)
        insufficient.pop("open_01_evidence")
        failed["registry_requires_01_role"] = deny(lambda: registry._added_approval(run, insufficient, native.CONTROL),
                                                   "MANAGED_REGISTRY_OPEN_EXECUTION_AUTHORITY_REQUIRED")
    assert before == {str(path): digest(path) for path in anchors}
    live_identity, live = native.registry_binding()
    return {"status": "PASS_ISOLATED_FIRST_PAPER_EXECUTION_AUTHORITY_BINDING",
            "fixture": str(root), "native_registry_run_count": len(live["runs"]), "native_registry_sha256": live_identity["sha256"],
            "canonical_authority_directory_present": scope.CANONICAL_INPUTS.exists(), "real_role_or_approval_created": False,
            "controlled_01_02_05_roles_and_independent_review_verified": True, "same_frozen_cash_run_and_plan": True,
        "cash_only_text_unchanged": True, "original_02_empty_batch_consumed_same_window": True,
        "private_native_cash_plan": pending["plan"], "private_rejected": failed, "production_anchors_unchanged": before}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
