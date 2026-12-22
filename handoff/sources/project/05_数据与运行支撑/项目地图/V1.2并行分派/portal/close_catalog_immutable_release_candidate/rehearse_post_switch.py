"""Kill the private publisher after its actual module replacement and recover only its audit."""
from argparse import ArgumentParser
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import monotonic, sleep

sys.path.insert(0, str(Path(__file__).resolve().parent))
from install import proposal
from publish_current_05 import complete_readback, switch_pair
from verify import BASE, CONTROL, HERE, MODULE, ORIGINAL, PROPOSAL, cli, denied, now, put, ref, require, stage_append


def read(path):
    return json.loads(path.read_bytes())


def expect(reason, action, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except ValueError as error:
        require(str(error) == reason, f"EXPECTED_{reason}: {error}")
        return {"status": "rejected", "reason": str(error)}
    raise ValueError(f"EXPECTED_FAILURE_{reason}")


def identity(path):
    info = path.stat()
    return {**ref(path), "inode": info.st_ino, "modified_ns": info.st_mtime_ns}


def rehearsal(out):
    canon = [ref(BASE), ref(MODULE)]
    stage = out / "stage"
    stage.mkdir()
    files = stage_append(stage, PROPOSAL)
    prepared_path = stage / "STAGED_PAIR.json"
    prepared = proposal(prepared_path)
    auth_file = out / "isolated-confirmation.json"
    put(auth_file, {"scope": "isolated_recovery_control", "source": "local test only"})
    auth = ref(auth_file)
    target, state = out / "target", out / "control_db"
    target.mkdir()
    state.mkdir()
    live_module, live_old_catalog = target / MODULE.name, target / BASE.name
    live_module.write_bytes(MODULE.read_bytes())
    live_old_catalog.write_bytes(BASE.read_bytes())
    previous = cli(live_module, "register", ORIGINAL, now(), state=state, control=True)
    require(previous["exit"] == 0 and previous["body"]["append_seq"] == 1, "ORIGINAL_ARCHIVE_PRIVATE_REGISTER_FAILED")
    ledger = state / "quote_batches_control.sqlite3"
    protected = [identity(live_module), identity(live_old_catalog), identity(ledger)]
    audit = out / "post_switch_audit"
    args = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--child-target", str(target),
            "--child-stage", str(prepared_path), "--child-audit", str(audit), "--child-auth", str(auth_file)]
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        stopped = False
        deadline = monotonic() + 25
        while monotonic() < deadline:
            pid, wait_status = os.waitpid(child.pid, os.WNOHANG | os.WUNTRACED)
            if pid:
                stopped = os.WIFSTOPPED(wait_status)
                break
            sleep(0.03)
        try:
            require(stopped and (audit / "PRE_SWITCH.json").is_file() and not (audit / "RESULT.json").exists(),
                    "WRITER_DID_NOT_STOP_AFTER_REAL_REPLACE_BEFORE_RESULT")
            current = identity(live_module)
            require(current["inode"] != protected[0]["inode"] and current["sha256"] == files["proposed_module"]["sha256"]
                    and identity(live_old_catalog) == protected[1] and identity(ledger) == protected[2],
                    "EXPECTED_NEW_MODULE_ALREADY_INSTALLED_WITH_OLD_STORE_UNCHANGED")
        finally:
            if stopped or child.poll() is None:
                child.kill()
            child.communicate(timeout=10)
    require(child.returncode == -signal.SIGKILL and not (audit / "RESULT.json").exists(),
            "WRITER_WAS_NOT_KILLED_BEFORE_RESULT")
    unauthorized = expect("PUBLISH_RECOVERY_CONTROLLER_BINDING_DIFFERS", complete_readback, target, prepared,
                          audit, {**auth, "sha256": "0" * 64}, recovered=True)
    wrong_receipt = json.loads(json.dumps(prepared))
    wrong_receipt["old_module"]["sha256"] = "0" * 64
    wrong_pair = expect("PUBLISH_RECOVERY_PAIR_OR_PRIOR_PIN_CHANGED", complete_readback, target, wrong_receipt,
                        audit, auth, recovered=True)
    require(not (audit / "RESULT.json").exists() and identity(live_module) == current,
            "FAILED_RECOVERY_CHANGED_INSTALLED_MODULE_OR_COMPLETED_AUDIT")
    resumed = complete_readback(target, prepared, audit, auth, recovered=True)
    repeated = complete_readback(target, prepared, audit, auth, recovered=True)
    require(resumed == repeated and resumed["post_switch_recovered"] is True and resumed["module_switch_repeated"] is False
            and resumed["registered"] is False and identity(live_module) == current
            and identity(ledger) == protected[2], "RECOVERY_REPLACED_MODULE_OR_TOUCHED_PRIVATE_LEDGER")
    denied(cli(live_module, "inspect", CONTROL, now()), "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
    added = cli(live_module, "register", CONTROL, now(), state=state, control=True)
    require(added["exit"] == 0 and added["body"]["append_seq"] == 2 and
            cli(live_module, "read-batch", ORIGINAL, previous["body"]["registered_at"], state=state, control=True) == previous,
            "POST_RECOVERY_NATIVE_LEDGER_READBACK_FAILED")
    require([ref(BASE), ref(MODULE)] == canon, "CANONICAL_FILES_CHANGED")
    result = out / "RESULT.json"
    put(result, {
        "status": "PRIVATE_POST_SWITCH_SIGKILL_RECOVERY_PASS",
        "fault": {"signal": "SIGKILL", "exit": child.returncode, "before_RESULT": True,
                  "after_actual_atomic_module_REPLACEMENT": True, "old_approval_and_ledger_bytes_unchanged": True},
        "tests": {"wrong_controller_pin": unauthorized, "wrong_prior_pin": wrong_pair},
        "authorization": auth, "recovered_readback": ref(audit / "RESULT.json"),
        "same_inode_content_and_mtime_after_each_recovery": identity(live_module) == current,
        "native_readback_after_recovery": {"old_batch": ORIGINAL, "new_separate_control_append_seq": 2},
        "official_publish_action_run": False, "formal_registration_attempted": False, "restart_attempted": False,
    })
    print(json.dumps(ref(result), ensure_ascii=False))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    for name in ("target", "stage", "audit", "auth"):
        parser.add_argument(f"--child-{name}", type=Path)
    args = parser.parse_args()
    if args.child_target:
        require(args.child_target.resolve().is_relative_to(HERE), "ONLY_PRIVATE_TEST_CHILD")
        switch_pair(args.child_target, proposal(args.child_stage), args.child_audit, now(),
                    allow_private_control=True, authorization=ref(args.child_auth), stop_after_switch=True)
    else:
        out = args.output.resolve()
        require(out.is_relative_to(HERE) and out != HERE, "ISOLATED_TEST_DIRECTORY_REQUIRED")
        out.mkdir(exist_ok=False)
        rehearsal(out)
