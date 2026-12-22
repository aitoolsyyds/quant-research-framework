"""Verify the new frozen pair with the actual native adapters and bounded private processes."""

import ast
from datetime import timedelta
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from tempfile import mkdtemp
from unittest.mock import patch

import cross_proof as cross
import managed
import run


P, WORK = run.P, run.WORK
ENTRY, PYTHON = Path(__file__).resolve(), sys.executable
PRIOR = WORK.with_name("parallel_native_candidate")
PAST_TEST = PRIOR / "verify_private.py"
PAST_TEST_SHA = "a079b51dbe954e2b56c38dd410a30e3114edda20ecd179349f008f091a20ee97"
raw = PAST_TEST.read_bytes()
assert sha256(raw).hexdigest() == PAST_TEST_SHA
fixture_source = raw.decode().replace("196163", "196483").replace("196419", "196547")
fixture_tree = ast.parse(fixture_source)
fixtures = {"enforce_test_scope", "stub", "prior_reuse", "private_stage_basis", "isolated_supervisors"}
exec(compile(ast.Module(body=[node for node in fixture_tree.body
                              if isinstance(node, ast.FunctionDef) and node.name in fixtures], type_ignores=[]),
             str(PAST_TEST), "exec"), globals())


def refused(call, message):
    try:
        call()
    except (ValueError, run.Pending) as error:
        assert message in str(error), str(error)
        return str(error)
    raise AssertionError("MISSING_REJECTION:" + message)


def note(path, value):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(json.dumps(value))
    return cross.pin(path)


def instant(minute):
    return f"2026-12-09T03:{minute:02}:00+11:00"


def cross_fixture(root, attempt_name="attempt-001", *, parent=0, check=0, release=True, inode=187, task=cross.TASK):
    root = root / attempt_name
    board = root / "continuation_wait"
    slot = note(root / "COORDINATOR_SLOT.json", {"private": True})
    launch = note(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "slot": slot, "pid": 140,
                                          "scope": task, "at": instant(1)})
    phases = {role: [note(root / "native" / cross.TASK / f"{role}.exit.json", {
                           "source": "OWN_SUBPROCESS_WAIT", "native_exit": exit_code, "reason": None})]
              for role, exit_code in (("compute", 0), ("check", check))}
    lock = dict(path=str(board / "private_cross_inode"), device=77, inode=inode)
    body = {"status": "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED", "task": task, "keys": 16640,
            "fixed_state_samples": 14, "formal_credit": 0, "states": {"HELD": 16640},
            "whole_year_complete": False, "lock_after": lock, "native_terminals": phases}
    native = note(root / "NATIVE_RESULT.json", body)
    stdout = note(board / "native.stdout", body)
    stderr = note(board / "native.stderr", {})
    wait = note(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": parent, "pid": 140,
                                     "at": instant(2), "launch": launch, "stdout": stdout, "stderr": stderr})
    if release:
        note(board / "SAME_INODE_RELEASE.json", lock | {
            "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
            "native_parent_wait": wait, "verification": native, "acquired_at": instant(3), "closed_at": instant(4)})
    return lock


def cross_gates(root):
    positive = root / "passed"
    inode = cross_fixture(positive)
    observed = cross.raw_terminal(positive, inode)
    assert observed["same_inode"] == inode and observed["attempt"] == "attempt-001"
    wrong_scope = root / "old_segment"
    old = cross_fixture(wrong_scope, task="cross26.00.2016.segment.144_152")
    b_failed = root / "B_failed"
    failed = cross_fixture(b_failed, check=17)
    false_release = root / "missing_release"
    held = cross_fixture(false_release, release=False)
    failed_parent = root / "parent_failed"
    cross_fixture(failed_parent, parent=17)
    cross_fixture(failed_parent, "attempt-002", parent=2)
    cold_retry = root / "cold_retry"
    cross_fixture(cold_retry, parent=17)
    retry_inode = cross_fixture(cold_retry, "attempt-002")
    assert cross.raw_terminal(cold_retry, retry_inode)["attempt"] == "attempt-002"
    return {
        "positive": observed,
        "old_segment": refused(lambda: cross.raw_terminal(wrong_scope, old), "ACTUAL_PARENT_AND_SCOPE"),
        "wrong_inode": refused(lambda: cross.raw_terminal(positive, inode | {"inode": 188}), "INODE_OR_CUSTODY"),
        "actual_B_failed": refused(lambda: cross.raw_terminal(b_failed, failed), "ACTUAL_CHECK_FAILED"),
        "release_absent": refused(lambda: cross.raw_terminal(false_release, held), "WAITING_FOR_CROSS15_ACTUAL_SAME_INODE_RELEASE"),
        "parent_failed": refused(lambda: cross.raw_terminal(failed_parent, inode), "COLD_RETRY_FAILURE_PRESERVED"),
        "no_actual_parent": refused(lambda: cross.raw_terminal(root / "empty", inode), "WAITING_FOR_CROSS15_ORIGINAL_PARENT"),
        "one_canonical_success_after_fixture_cold_retry": True,
    }


def cross_review_contract(root):
    scope = root / "cross"
    shared = cross_fixture(scope)
    received = cross.raw_terminal(scope, shared)
    anchor = root / "old_same_inode_release.json"
    proof = {"same_inode": shared, "original_code": [], "review": {
        "actual_parent_wait": received["wait"], "original_result": received["result"],
        "native_terminals": received["native_terminals"], "status": "ISOLATED_NATIVE_SEGMENT_ADOPTION_CANDIDATE",
        "keys": 16640, "fixed_state_samples": 14, "formal_credit": 0}}
    ref = note(anchor, shared | {"acquired": True, "closed": True,
                                 "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "closed_at": instant(0)})
    with (patch.object(cross, "CROSS", scope), patch.object(cross, "ANCHOR", anchor),
          patch.object(cross, "ANCHOR_SHA", ref["sha256"]), patch.object(cross, "LOCK", Path(shared["path"])),
          patch.object(cross.subprocess, "run") as launched):
        launched.return_value = subprocess.CompletedProcess(["private-original-review-stub"], 0, json.dumps(proof), "")
        matched = cross.predecessor()
        assert matched["wait"] == received["wait"] and matched["review"] == proof["review"]
        actual_argv = launched.call_args.args[0]
        assert actual_argv[1:3] == ["-I", "-B"] and actual_argv[-2:] == ["original-review", "attempt-001"]
        corrupted = proof | {"review": proof["review"] | {"fixed_state_samples": 15}}
        launched.return_value = subprocess.CompletedProcess([], 0, json.dumps(corrupted), "")
        failure = refused(cross.predecessor, "ORIGINAL_REVIEW_OR_TERMINAL_DRIFT")
    return {"original_review_routed_to_isolated_process": True, "wrong_review_report": failure}


def managed_parent_failure(root):
    root.mkdir()
    runner = root / "short_child.py"
    runner.write_text("import time\ntime.sleep(.25)\nraise SystemExit(17)\n")
    lease_scope = {"path": str(root / "never_opened"), "device": 11, "inode": 334}
    candidate_slot = root / "slots/fixture.json"
    row = {"predecessor": {"same_inode": lease_scope}}
    reference = note(candidate_slot, row)
    board = root / "controller_launch"
    with (patch.object(managed, "HOME", board), patch.object(managed, "WAIT", board / "NATIVE_WAIT.json"),
          patch.object(managed, "OWNER", root), patch.object(run, "ENTRY", runner),
          patch.object(run, "authorize", return_value=row), patch.object(run, "read_slot", return_value=row),
          patch.dict(os.environ, {"CODEX_THREAD_ID": run.COORDINATOR})):
        failure = refused(lambda: managed.dispatch_once(candidate_slot, reference["sha256"]), "REAL_PRICE265_PARENT_FAILED")
        held = cross.pin(board / "NATIVE_WAIT.json")
        assert P.read(board / "NATIVE_WAIT.json")["native_exit"] == 17
        repeated = refused(lambda: managed.dispatch_once(candidate_slot, reference["sha256"]), "REAL_PRICE265_PARENT_FAILED")
        assert cross.pin(board / "NATIVE_WAIT.json") == held
    return {"first_failure": failure, "repeat_rejected": repeated, "actual_parent_wait": held}


def slot_gates(root):
    slots = root / "slots"
    slot = slots / "next.json"
    now = run.now()
    binding = {"order": list(run.launch.CANDIDATES), "predecessor": {"latest_at": (now-timedelta(minutes=2)).isoformat()}}

    def document(start, end):
        return binding | {"start_at": start.isoformat(), "end_at": end.isoformat()}

    def call(document):
        ref = note(slot, document)
        return run.authorize(slot, ref["sha256"])

    with patch.object(run, "WORK", root), patch.object(run, "binding", return_value=binding):
        with patch.dict(os.environ, {"CODEX_THREAD_ID": "sandbox-not-coordinator"}):
            denied = refused(lambda: run.authorize(slot, "0" * 64), "EXACT_COORDINATOR_CHAT_REQUIRED")
        with patch.dict(os.environ, {"CODEX_THREAD_ID": run.COORDINATOR}):
            current = document(now-timedelta(seconds=5), now+timedelta(minutes=8))
            assert call(current) == current
            long = refused(lambda: call(document(now-timedelta(seconds=2), now+timedelta(minutes=12))), "SLOT_SCOPE_TIME")
            early = refused(lambda: call(document(now-timedelta(minutes=3), now+timedelta(seconds=2))), "SLOT_SCOPE_TIME")
            changed = refused(lambda: call(current | {"order": [196483, 196611]}), "SLOT_SCOPE_TIME")
            with patch.object(run, "BOARD", root / "no-dispatch-board"):
                require_actual_dispatch = refused(lambda: run.run(slot, note(slot, current)["sha256"]), "ACTUAL_TECHNICAL_DISPATCH")
    return dict(good_private_window=True, wrong_chat=denied, too_long=long,
                precedes_cross=early, wrong_order=changed, require_actual_dispatch=require_actual_dispatch)


def proven_previous_parent():
    board = PRIOR / "stage_gate_candidate/after_fiscal_candidate"
    previous = P.read(board / "SUPPLEMENT_RESULT.json")
    wait = cross.exact(board / "NATIVE_WAIT.json", previous["native_wait"])
    launch = cross.exact(board / "NATIVE_LAUNCH.json", wait["launch"])
    raw_pin = previous["native_result"]
    shared = cross.exact(Path(raw_pin["path"]), raw_pin)["same_inode"]
    with patch.object(managed, "OWNER", PRIOR), patch.object(managed.stage, "PAIR", (196163, 196419)):
        assert managed.verify_success(board, wait, launch["slot"], shared) == raw_pin
    return raw_pin


def cli():
    environment = {k: v for k, v in os.environ.items() if k != "CODEX_THREAD_ID"}
    checks = {}
    for role, entry, args, code, expected in (
        ("actual_cross_before_slot", run.ENTRY, ["slot-template"], 75, "WAITING_FOR_CROSS15_ORIGINAL_PARENT"),
        ("raw_production", run.ENTRY, ["run"], 2, "EXACT_COORDINATOR_CHAT_REQUIRED"),
        ("managed_production", WORK / "managed.py", ["dispatch"], 2, "EXACT_COORDINATOR_CHAT_REQUIRED"),
    ):
        process = subprocess.run([PYTHON, "-B", str(entry), *args], env=environment,
                                 capture_output=True, text=True, timeout=30, check=False)
        reply = json.loads(process.stdout)
        assert process.returncode == code and expected in reply["reason"], (reply, process.stderr)
        checks[role] = {"exit": code, "response": reply}
    b = subprocess.run([PYTHON, "-B", str(WORK / "check_wave3.py"), "0"], env=environment,
                       capture_output=True, text=True, timeout=10, check=False)
    assert b.returncode == 1 and str(run.launch.WAVE7 / "check_wave3.py") in b.stderr
    return checks | {"original_B_invalid_owner_rejected": b.returncode}


def verify():
    root = Path(mkdtemp(prefix="private_probe_", dir=WORK))
    enforce_test_scope(root)
    item, context, metadata = run.prepare.frozen_metadata()
    release = P.pin(run.RELEASE)
    protocol = run.runtime()
    staged = private_stage_basis(root, item, context)
    proof = {
        "status": "PASS_PRICE265_196483_196547_PRIVATE_CROSS15_AND_DUAL_NATIVE_REPLAY",
        "at": run.now().isoformat(), "metadata": metadata, "release": release, "verifier": P.pin(ENTRY),
        "native_stage": staged, "gates": cross_gates(root / "cross"), "slot": slot_gates(root / "window"),
        "original_cross_review_contract": cross_review_contract(root / "review-contract"),
        "actual_failed_dispatch_no_retry": managed_parent_failure(root / "failed-managed-dispatch"),
        "actual_original_phases_reused": prior_reuse(protocol, root),
        "previous_actual_parent_review": proven_previous_parent(),
        "dual_process_fixture": isolated_supervisors(root), "cli": cli(), "formal_credit": 0,
        "shared_production_lock_opened": False, "production_authorization_written": False, "factor_started": False,
    }
    return note(root / "VERIFICATION.json", proof)


if __name__ == "__main__":
    if sys.argv[1:2] == ["stub"]:
        _, _, home, fd, code = sys.argv
        raise SystemExit(stub(Path(home), int(fd), int(code)))
    assert __debug__ and not sys.argv[1:]
    print(json.dumps(verify(), ensure_ascii=False))
