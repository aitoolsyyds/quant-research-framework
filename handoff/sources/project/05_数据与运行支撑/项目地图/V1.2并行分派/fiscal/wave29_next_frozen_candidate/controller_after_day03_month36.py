"""Run the exact next fiscal pair only after the reserved day/month pair is formal."""

from datetime import timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
SUPPORT = HERE.with_name("wave27_next_frozen_candidate") / "managed_candidate/moderator_follow/controller_fiscal_to_cross.py"
if sha256(SUPPORT.read_bytes()).hexdigest() != "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e":
    raise ValueError("Actual controller receipt utilities changed")
spec = spec_from_file_location("_wave29_exact_controller_support", SUPPORT)
support = module_from_spec(spec)
spec.loader.exec_module(support)
need, now, read, pin, seal = support.require, support.now, support.read, support.pin, support.seal
PRIOR = LANES / "monthly/daily_month_next_after_cross032_040_candidate/controller_after_cross_run_001"
AUDIT = HERE / "controller_after_actual_day03_month36_reconciled_002"
MANAGED, ADOPTION = HERE / "managed_candidate", HERE / "adoption_candidate"
ENTRY, ADOPT = MANAGED / "managed.py", ADOPTION / "adopt.py"
SCOPE = "fiscal162.202101.202102"
PAIR = ["other39-daily6.03.2024", "month61.36.2018"]
DAY_MONTH = {"OTHER39_daily6_formal_axis_current": [906, 54092922],
             "MONTH61_formal_axis_current": [664, 19121914]}
MANAGED_RELEASE = "c1d348f9f79dd288e4bf06a0a8eef1901e61834c05876cfb7957a12ac62cb8db"
ADOPTION_RELEASE = "da620069b62d702f3db6f2b604596831dae52a3e26f35f3812afa1353475e4df"


def invoke(out, label, entry, *args):
    argv = [sys.executable, "-I", "-B", str(entry), *args]
    with subprocess.Popen(argv, cwd=support.ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        launch = seal(out / (label + ".LAUNCH.json"), {"at": now().isoformat(), "pid": proc.pid, "argv": argv})
        stdout, stderr = proc.communicate()
    waited = seal(out / (label + ".WAIT.json"), {"at": now().isoformat(), "pid": proc.pid,
                  "launch": launch, "exit": proc.returncode, "stdout": stdout, "stderr": stderr})
    print(json.dumps(waited, ensure_ascii=False), flush=True)
    need(proc.returncode == 0, "Original entry failed: " + label)
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        # The native verifier emits diagnostics ahead of its final JSON receipt.
        return json.loads(stdout.rstrip().splitlines()[-1])


def released():
    return [support.released(folder, "RELEASE.json", digest, "files") for folder, digest in
            ((MANAGED, MANAGED_RELEASE), (ADOPTION, ADOPTION_RELEASE))]


def wait_for_pair(parent):
    result = PRIOR / "RESULT.json"
    identity = support.watcher_identity(parent)
    until = time.monotonic() + 21600
    while not result.is_file():
        need(not (PRIOR / "FAILURE.json").is_file(), "Reserved day/month owner failed. Preserve its actual wait.")
        need(bool(identity) and support.watcher_identity(parent) == identity, "Reserved day/month owner stopped")
        need(time.monotonic() < until, "Reserved day/month owner remains in progress")
        time.sleep(10)
    custody_path = MANAGED / "custody.py"
    need(pin(custody_path) == read(MANAGED / "RELEASE.json")["files"]["custody.py"],
         "Managed receipt validation changed")
    custody_spec = spec_from_file_location("_wave29_shared_day_month_custody", custody_path)
    custody = module_from_spec(custody_spec)
    custody_spec.loader.exec_module(custody)
    outer_ref = pin(result)
    outer = read(result)
    final_path = PRIOR.parent / "adoption_candidate/FINAL_READBACK.json"
    need(pin(result) == outer_ref and custody.matches_day_month_handoff(outer, outer_ref, pin(final_path)),
         "Exact reserved day/month formal projection changed")
    final = read(final_path)
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["scope"] == PAIR
         and final["counts"] == DAY_MONTH and final["repeat_added"] == 0 and all(
            pin(Path(item["path"])) == item for item in final["formal_books"].values()),
         "Current true formal day/month or its current books changed")
    return outer["formal"], final["same_inode_release"]


def run(source, parent):
    previous, same_inode_release = wait_for_pair(parent)
    need(released() == source, "Wave29 sealed implementation changed")
    offer = invoke(AUDIT, "01-current-preview", ENTRY, "candidate-preview")
    need(offer["status"] == "WAVE29_READ_ONLY_PREDECESSORS_VERIFIED"
         and offer["scope"] == SCOPE and (offer["scope_keys"], offer["fixed_samples"]) == (861516, 5832),
         "Original Wave29 explicit fixed-scope preview differs")
    stage = invoke(AUDIT, "02-native-stage", ENTRY, "stage")
    need(stage == pin(MANAGED / "attempt-001/STAGING.json"), "Native stage path differs")
    template = invoke(AUDIT, "03-native-order-template", ENTRY, "verify-stage", stage["sha256"])
    fields = template["order_binding"]
    day = fields["predecessors"]["daily_month"]
    need(template["status"] == "WAVE29_REVIEW_ONLY_UNSIGNED" and template["max_minutes"] == 10
         and fields["scope"] == SCOPE and fields["staging"] == stage
         and fields["task_identity"] == "ef15112e0caeea2d957785bb8ccb360812dd4a0bdc6278a3a8776a03199fa918"
         and day["formal"] == previous and day["release"] == same_inode_release
         and fields["shared_lock"]["inode"] == 103179891, "Unsigned Wave29 order changed scope or predecessor")
    opened = now()
    order = seal(MANAGED / "attempt-001/CONTROLLER_ORDER.json", fields | {
                 "issuer_chat": support.CONTROLLER, "status": "RELEASED_FOR_THIS_SCOPE",
                 "start_at": opened.isoformat(), "end_at": (opened + timedelta(minutes=9)).isoformat()})
    native_args = (stage["sha256"], order["sha256"])
    native_preview = invoke(AUDIT, "04-coordinator-preflight", ENTRY, "controller-preflight", *native_args)
    need(native_preview["status"] == "WAVE29_AUTHORIZED_PREFLIGHT_ONLY", "Native controller did not confirm its exact order")
    invoke(AUDIT, "05-native-dispatch", ENTRY, "dispatch", *native_args)
    invoke(AUDIT, "06-native-release", ENTRY, "controller-release")
    invoke(AUDIT, "07-original-native-readback", ENTRY, "final-readback")
    terminal = MANAGED / "attempt-001/controller_launch/NATIVE_TERMINAL_READBACK.json"
    terminal_ref = pin(terminal)
    native = read(terminal)
    need(native["wave29_scope"] == native["scope"] == SCOPE
         and (native["keys"], native["fixed_samples"], native["parent_exit_code"]) == (861516, 5832, 0)
         and native["formal_posted"] is False, "Actual native terminal is not the authorized exact pair")
    invoke(AUDIT, "08-original-review-gate", ADOPT, "attempt-001", "gate")
    invoke(AUDIT, "09-original-independent-review", ADOPT, "attempt-001", "review-once")
    binding = pin(ADOPTION / "ADOPTION_BINDING.json")
    review = pin(ADOPTION / "INDEPENDENT_REVIEW.json")
    independent = read(ADOPTION / "INDEPENDENT_REVIEW.json")
    need(independent["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE29_EVIDENCE"
         and independent["scope"] == SCOPE, "Actual independent Wave29 rehearsal did not pass")
    invoke(AUDIT, "10-original-formal-post", ADOPT, "attempt-001", "post-once", binding["sha256"], review["sha256"])
    final_path = ADOPTION / "FINAL_READBACK.json"
    final = read(final_path)
    need(final["status"] == "WAVE29_FISCAL134_READBACK" and final["scope"] == SCOPE
         and final["native_readback"] == terminal_ref
         and all(pin(Path(item["path"])) == item for item in final["formal_books"].values()),
         "Actual Wave29 final books changed")
    formal = read(Path(final["formal_receipt"]["path"]))
    need((formal["official_months"], formal["official_keys"], formal["keys_this_pair"],
          formal["samples_this_pair"], formal["repeat_added"]) == (134, 51782490, 861516, 5832, 0),
         "Wave29 exact full pair increments differ")
    return seal(AUDIT / "RESULT.json", {"status": "WAVE29_ACTUAL_FORMAL134_RECEIPT_READ_BACK",
                "scope": SCOPE, "at": now().isoformat(), "prior_pair": previous,
                "actual_native": terminal_ref, "formal": pin(final_path), "totals": [134, 51782490]})


def main():
    source = released()
    if sys.argv[1:] == ["verify"]:
        print(json.dumps(source, ensure_ascii=False))
        return 0
    need(sys.argv[1:] == ["run"] and os.environ.get("CODEX_THREAD_ID") == support.CONTROLLER,
         "Original production coordinator only")
    parent = read(PRIOR / "START.json")["pid"]
    AUDIT.mkdir()
    seal(AUDIT / "START.json", {"at": now().isoformat(), "pid": os.getpid(),
         "scope": SCOPE, "prior": pin(PRIOR / "START.json"), "sources": source})
    try:
        settled = run(source, parent)
    except (ValueError, OSError, KeyError, TypeError, AssertionError, subprocess.SubprocessError) as error:
        seal(AUDIT / "FAILURE.json", {"status": "PRESERVE_ACTUAL_WAVE29_STATE",
             "at": now().isoformat(), "reason": str(error)})
        print(str(error), file=sys.stderr)
        return 75
    print(json.dumps(settled, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
