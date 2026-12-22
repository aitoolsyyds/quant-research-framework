"""Kill a private installer at the switch boundary and verify successful retry."""
from argparse import ArgumentParser
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import monotonic, sleep

from verify import BASE, CONTROL, HERE, MODULE, ORIGINAL, PORTAL, cli, code_pair, denied, digest, now, put, ref, require, stage_append, PROPOSAL


def read(path):
    return json.loads(path.read_bytes())


def invoke(target, audit, prepared, *extra):
    return [sys.executable, "-B", str(HERE / "install.py"), "--target", str(target),
            "--audit", str(audit), "--prepared", str(prepared), *extra]


def init(path):
    path.mkdir()
    (path / MODULE.name).write_bytes(MODULE.read_bytes())
    (path / BASE.name).write_bytes(BASE.read_bytes())
    return path


def refusal(result, reason):
    require(result.returncode == 2 and json.loads(result.stdout) ==
            {"status": "REJECTED", "reason": reason}, f"INSTALL_EXPECTED_{reason}")


def case_mutated_preparation(out, original, key):
    source = read(original)
    directory = out / key
    directory.mkdir()
    old_catalog = Path(source["immutable_proposed_catalog"]["path"])
    old_module = Path(source["proposed_module"]["path"])
    spec, data = source, read(old_catalog)
    if key == "bad_filename":
        new_catalog, new_module = directory / "rewritten.json", directory / MODULE.name
        new_catalog.write_bytes(old_catalog.read_bytes())
        new_module.write_bytes(old_module.read_bytes())
    else:
        if key == "changed_old_entry":
            data["batches"][ORIGINAL]["tickers"] = ["WMT"]
        if key == "changed_source_receipt_pin":
            data["batches"][CONTROL]["receipt"]["sha256"] = "0" * 64
        body = (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode()
        new_catalog, new_module = directory / f"close_batch_authority.{digest(body)}.json", directory / MODULE.name
        new_catalog.write_bytes(body)
        code = code_pair(MODULE.read_text(), new_catalog.name, digest(body))
        if key == "changed_code_outside_pair":
            code += "\n# unrelated mutation of the candidate\n"
        new_module.write_text(code)
    spec["immutable_proposed_catalog"], spec["proposed_module"] = ref(new_catalog), ref(new_module)
    result = directory / "STAGED_PAIR.json"
    put(result, spec)
    return result


def run(out):
    canonical_pins = [ref(MODULE), ref(BASE)]
    ready = out / "stage"
    ready.mkdir()
    data = stage_append(ready, PROPOSAL)
    staged_path = ready / "STAGED_PAIR.json"
    target = init(out / "private_target")
    original_private = ref(target / MODULE.name)
    protected_private = ref(target / BASE.name)
    tests = {}
    reject_default = subprocess.run(invoke(target, out / "refuse_control_default", staged_path),
                                    capture_output=True, text=True, timeout=15)
    refusal(reject_default, "INSTALL_CONTROL_OR_UNTRUSTED_BATCH_REFUSED")
    tests["control_without_test_flag"] = json.loads(reject_default.stdout)
    for case, reason in {
        "bad_filename": "INSTALL_CATALOG_FILENAME_NOT_UNIQUE_HASH",
        "changed_old_entry": "INSTALL_CATALOG_NOT_EXACT_APPEND",
        "changed_code_outside_pair": "INSTALL_MODULE_CHANGED_BEYOND_CATALOG_PATH_OR_HASH",
        "changed_source_receipt_pin": "INSTALL_NATIVE_PROPOSED_PRECHECK_FAILED",
    }.items():
        broken = case_mutated_preparation(out, staged_path, case)
        result = subprocess.run(invoke(target, out / (case + "_audit"), broken, "--allow-isolated-control"),
                                capture_output=True, text=True, timeout=15)
        refusal(result, reason)
        tests[case] = json.loads(result.stdout)
    wrong_source = read(out / "changed_source_receipt_pin_audit/NATIVE_PRECHECK.json")["candidate_added"][CONTROL]
    denied(wrong_source, "CLOSE_BATCH_CAPTURE_RECEIPT_HASH_MISMATCH")
    tests["original_source_receipt_refusal"] = wrong_source
    tampered = init(out / "private_wrong_baseline")
    with (tampered / MODULE.name).open("a") as stream:
        stream.write("\n# intentionally wrong private baseline\n")
    result = subprocess.run(invoke(tampered, out / "wrong_baseline_audit", staged_path, "--allow-isolated-control"),
                            capture_output=True, text=True, timeout=15)
    refusal(result, "INSTALL_BASE_CODE_NOT_PREPARED")
    tests["wrong_baseline"] = json.loads(result.stdout)
    require(ref(target / MODULE.name) == original_private and ref(target / BASE.name) == protected_private,
            "REFUSED_INSTALL_CHANGED_ACTIVE_FILES")

    state = out / "private_control_store"
    state.mkdir()
    installed = cli(target / MODULE.name, "register", ORIGINAL, now(), state=state, control=True)
    require(installed["exit"] == 0 and installed["body"]["append_seq"] == 1, "ACTUAL_OLD_PRIVATE_REGISTRATION_FAILED")
    store = state / "quote_batches_control.sqlite3"
    old_db = ref(store)
    old_cut = installed["body"]["registered_at"]
    interrupted_audit = out / "interrupted_audit"
    args = invoke(target, interrupted_audit, staged_path, "--allow-isolated-control", "--test-stop-before-switch")
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as stopped:
        expires = monotonic() + 25
        stopped_before_swap = False
        while monotonic() < expires:
            pid, wait_status = os.waitpid(stopped.pid, os.WNOHANG | os.WUNTRACED)
            if pid:
                stopped_before_swap = os.WIFSTOPPED(wait_status)
                break
            sleep(0.03)
        try:
            require(stopped_before_swap and (interrupted_audit / "PRE_SWITCH.json").is_file(),
                    "INSTALL_PRIVATE_PROCESS_DID_NOT_REACH_STOP_BOUNDARY")
            stop_record = read(interrupted_audit / "PRE_SWITCH.json")
            require(ref(target / MODULE.name) == original_private and ref(target / BASE.name) == protected_private
                    and Path(stop_record["staged_catalog"]["path"]).is_file()
                    and ref(store) == old_db, "STOPPED_PROCESS_PUBLISHED_CODE_OR_WRITES")
            at_stop = cli(target / MODULE.name, "read-batch", ORIGINAL, old_cut, state=state, control=True)
            require(at_stop == installed, "OLD_LIVE_PROOF_LOST_AT_INTERRUPTED_SWITCH")
            denied(cli(target / MODULE.name, "inspect", CONTROL, now(), control=True), "CLOSE_BATCH_UNKNOWN")
        finally:
            if stopped_before_swap or stopped.poll() is None:
                stopped.kill()
            stopped.communicate(timeout=10)
    require(stopped.returncode == -signal.SIGKILL and not (interrupted_audit / "RESULT.json").exists()
            and ref(store) == old_db and ref(target / MODULE.name) == original_private, "INTERRUPTION_NOT_PRE_SWITCH")

    finished_audit = out / "completed_audit"
    completed = subprocess.run(invoke(target, finished_audit, staged_path, "--allow-isolated-control"),
                               capture_output=True, text=True, timeout=30)
    require(completed.returncode == 0, f"PRIVATE_INSTALL_RECOVERY_FAILED {completed.stdout} {completed.stderr}")
    finished = read(finished_audit / "RESULT.json")
    require(finished["original_proofs_identical"] and finished["new_proofs_identical"]
            and finished["registration_attempted"] is False and finished["restart_attempted"] is False
            and ref(store) == old_db, "INSTALL_READBACK_OR_ZERO_REGISTRATION_FAILED")
    staged_catalog = Path(finished["immutable_catalog"]["path"])
    require(ref(staged_catalog) == stop_record["staged_catalog"] and ref(target / BASE.name) == protected_private
            and ref(Path(data["proposed_module"]["path"])) == data["proposed_module"], "INSTALL_RETRY_MODIFIED_CANDIDATE_OR_OLD")
    denied(cli(target / MODULE.name, "inspect", CONTROL, now()), "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
    committed = cli(target / MODULE.name, "register", CONTROL, now(), state=state, control=True)
    require(committed["exit"] == 0 and committed["body"]["append_seq"] == 2
            and cli(target / MODULE.name, "read-batch", ORIGINAL, old_cut, state=state, control=True) == installed,
            "INDEPENDENT_CONTROL_REGISTER_OR_OLD_NATIVE_REOPEN_FAILED")
    prepared_by_owner = PORTAL / "close_authority_release_candidate/proposal-4yxa2dtx/RESULT.json"
    owner_target = init(out / "private_original_preparer_target")
    owner_audit = out / "original_preparer_accepted"
    owner = subprocess.run(invoke(owner_target, owner_audit, prepared_by_owner, "--allow-isolated-control"),
                           capture_output=True, text=True, timeout=30)
    require(owner.returncode == 0 and read(owner_audit / "RESULT.json")["new_proofs_identical"],
            "ORIGINAL_PREPARER_RECEIPT_FORMAT_NOT_ACCEPTED")
    require(canonical_pins == [ref(MODULE), ref(BASE)], "CANONICAL_SOURCE_CHANGED_WHILE_TESTING")
    put(out / "RESULT.json", {
        "status": "PRIVATE_INSTALL_ATOMIC_SWITCH_AND_SIGKILL_RETRY_PASS", "tests": tests,
        "older_actual_native_batch": {"id": ORIGINAL, "append_seq": 1, "previous_read_remains_same": True},
        "interruption": {"signal": "SIGKILL", "exit": stopped.returncode, "pre_switch": ref(interrupted_audit / "PRE_SWITCH.json"),
                         "old_module_unchanged": True, "candidate_unknown_to_old_native_reader": True,
                         "immutable_version_survived": True, "prior_private_ledger_unchanged": True},
        "completed_install": ref(finished_audit / "RESULT.json"),
        "original_preparer_receipt_format": {"source": ref(prepared_by_owner),
                                              "install": ref(owner_audit / "RESULT.json")},
        "independent_control_register_after_install": {"id": CONTROL, "append_seq": 2, "scheduled_by_installer": False},
        "production_writes": 0, "production_lock_opened": False, "formal_registration": False,
    })
    print(json.dumps(ref(out / "RESULT.json"), ensure_ascii=False))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    require(out.is_relative_to(HERE) and out != HERE, "ISOLATED_OUTPUT_REQUIRED")
    out.mkdir(exist_ok=False)
    run(out)
