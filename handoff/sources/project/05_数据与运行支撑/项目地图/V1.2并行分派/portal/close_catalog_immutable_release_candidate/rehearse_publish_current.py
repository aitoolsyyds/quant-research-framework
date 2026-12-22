"""Prove the actual release core and the formal-only rejection boundaries in isolation."""
from argparse import ArgumentParser
import json
from pathlib import Path
import subprocess
import sys
from datetime import timedelta

sys.path.insert(0, str(Path(__file__).resolve().parent))
from install import proposal
from publish_current_05 import ATTEMPT, APPROVAL, DAY, FOLLOW, instant, confirmation, switch_pair, validate_clock
from verify import BASE, CONTROL, HERE, MODULE, ORIGINAL, PORTAL, PROPOSAL, SOURCE, cli, denied, now, put, ref, require, stage_append

TEST_CHAT = "00000000-0000-0000-0000-000000000001"


def rejected(reason, action, *args):
    try:
        action(*args)
    except ValueError as error:
        require(str(error) == reason, f"EXPECTED_{reason}: {error}")
        return {"status": "rejected", "reason": reason}
    raise ValueError(f"EXPECTED_REJECTION_{reason}")


def audit(out):
    canonical = [ref(MODULE), ref(BASE)]
    live_clock = instant(now())
    current_start = json.loads((ATTEMPT / "START.json").read_bytes())
    close = instant(current_start["official_close_at"])
    previous_real_receipt = PORTAL / "moderator_live_source_20261208/RECEIPT.json"
    prior = json.loads(previous_real_receipt.read_bytes())
    early = rejected("PUBLISH_ACTUAL_CAPTURE_TIME_OUTSIDE_WINDOW", validate_clock, prior, current_start,
                     now(), live_clock, close)
    premature = rejected("PUBLISH_CANONICAL_REQUIRES_RECHECKED_CONTROLLER_AUTHORIZATION", switch_pair,
                          SOURCE, {}, out / "must_not_exist", now())
    require(not (out / "must_not_exist").exists(), "UNAPPROVED_PRODUCTION_REACHED_AUDIT_WRITES")
    read_only = subprocess.run([sys.executable, "-I", "-B", str(HERE / "publish_current_05.py"), "status"],
                               capture_output=True, text=True, check=False, timeout=12)
    status = json.loads(read_only.stdout)
    require(read_only.returncode == 75 and status["status"] in {"WAIT_MARKET_CLOSE", "WAIT_ORIGINAL_CAPTURE_PROPOSAL"},
            "OFFICIAL_CAPTURE_STATE_CHANGED_RERUN_AFTER_REVIEW")
    test_binding = {"session": DAY, "batch_id": "PRIVATE_AUTHORIZATION_SCHEMA_CONTROL"}
    fixture = {"publish_bindings": test_binding, "follow_verified_at": (live_clock - timedelta(minutes=1)).isoformat()}
    absent = rejected("PUBLISH_CONTROLLER_APPROVAL_FILE_REQUIRED", confirmation,
                      fixture, out / "absent-approval.json", "0" * 64, TEST_CHAT, live_clock)
    auth = out / "private-control-approval.json"
    control = {
        "schema": "05.current_close.catalog_publish_authorization.v1", "decision": "APPROVE_05_CATALOG_ONLY",
        "publish_bindings": test_binding, "controller_chat_id": TEST_CHAT,
        "controller_native_evidence_ref": "isolated-test-only; no actual controller approval",
        "approved_at": (live_clock + timedelta(seconds=1)).isoformat(),
        "registration_authorized_by_this_record": False, "service_restart_authorized_by_this_record": False,
    }
    put(auth, control)
    unsealed = rejected("PUBLISH_CONTROLLER_APPROVAL_SHA_MISMATCH", confirmation,
                        fixture, auth, "0" * 64, TEST_CHAT, live_clock)
    future = rejected("PUBLISH_CONTROLLER_APPROVAL_TIME_INVALID", confirmation,
                      fixture, auth, ref(auth)["sha256"], TEST_CHAT, live_clock)
    wrong_chat = rejected("PUBLISH_WRONG_CONTROLLER_OR_APPROVAL_SCOPE", confirmation, fixture, auth,
                          ref(auth)["sha256"], "00000000-0000-0000-0000-000000000002", live_clock)
    denied_scope = {"controller": wrong_chat, "digest": unsealed, "missing": absent,
                    "future": future, "old_real_capture_as_current": early, "production_without_auth": premature}

    stage = out / "stage"
    stage.mkdir()
    stage_append(stage, PROPOSAL)
    prepared = proposal(stage / "STAGED_PAIR.json")
    target = out / "private_target"
    target.mkdir()
    target_module = target / MODULE.name
    target_module.write_bytes(MODULE.read_bytes())
    (target / BASE.name).write_bytes(BASE.read_bytes())
    state = out / "private_control_only"
    state.mkdir()
    before = cli(target_module, "register", ORIGINAL, now(), state=state, control=True)
    require(before["exit"] == 0 and before["body"]["append_seq"] == 1, "NATIVE_REAL_PRIOR_ARCHIVE_PRIVATE_REGISTER_FAILED")
    private_state = state / "quote_batches_control.sqlite3"
    state_pin = ref(private_state)
    applied = switch_pair(target, prepared, out / "same_release_core", now(), allow_private_control=True)
    require(applied["canonical"] is False and applied["registered"] is False and applied["restarted"] is False
            and ref(private_state) == state_pin, "SHARED_CORE_CHANGED_PRIVATE_LEDGER_DURING_RELEASE")
    denied(cli(target_module, "inspect", CONTROL, now()), "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
    current = cli(target_module, "register", CONTROL, now(), state=state, control=True)
    require(current["exit"] == 0 and current["body"]["append_seq"] == 2
            and cli(target_module, "read-batch", ORIGINAL, before["body"]["registered_at"],
                    state=state, control=True) == before, "ORIGINAL_05_AFTER_CORE_SWITCH_LEDGER_CHANGED")
    require(canonical == [ref(MODULE), ref(BASE)], "CANONICAL_PAIR_CHANGED_WHILE_REHEARSING")
    result = out / "RESULT.json"
    put(result, {
        "status": "PRODUCTION_PREVIEW_WAITS_SAME_CORE_PRIVATE_SWITCH_READBACK_PASS",
        "official_read_only_status": {"exit": read_only.returncode, "output": status},
        "formal_case_path": str(FOLLOW), "controller_confirmation_path": str(APPROVAL),
        "authorization_and_time_negative": denied_scope,
        "private_actual_approved_archive_sequence": before["body"]["append_seq"],
        "private_release_same_core": ref(out / "same_release_core/RESULT.json"),
        "private_control_registration_by_separate_cli": current["body"]["append_seq"],
        "historical_real_batch_at_original_private_cutoff_reopened_unchanged": True,
        "official_publish_action_run": False, "formal_registration_attempted": False, "restart_attempted": False,
    })
    print(json.dumps(ref(result), ensure_ascii=False))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    out = parser.parse_args().output.resolve()
    require(out.is_relative_to(HERE) and out != HERE, "ISOLATED_DIRECTORY_REQUIRED")
    out.mkdir(exist_ok=False)
    audit(out)
