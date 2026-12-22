"""Exercise actual old evidence, private parent waits, order conflicts and cold retry."""

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import gate as g

native = g.load(g.HERE / "run.py", "_cross160_private_runner")


def audit(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        assert path != g.prior.LOCK and path.name != "export.lock", "PRODUCTION_LOCK_OPEN"
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert path.is_relative_to(g.HERE) or path == Path(os.devnull), "OUTSIDE_PRIVATE_FIXTURE_WRITE"
    if event == "subprocess.Popen":
        argv = args[1]
        assert (argv[:3] == [sys.executable, "-B", "-c"] or Path(argv[0]).name == "ps"), argv
    assert not event.startswith("socket."), "NETWORK_FORBIDDEN"


def refuses(action, reason):
    try:
        action()
    except (ValueError, RuntimeError, OSError, AssertionError) as error:
        assert reason in str(error), repr(error)
    else:
        raise AssertionError(f"accepted invalid fixture: {reason}")


def dispatch_and_retry(root):
    first = root / "attempt-001"
    first.mkdir()
    board = first / "continuation_wait"
    board.mkdir()
    slot = g.publish(first / "COORDINATOR_SLOT.json", {"private_fixture": True})
    child = [sys.executable, "-B", "-c", "import time; time.sleep(.25); raise SystemExit(23)"]
    assert native.dispatch_child(board, child, slot) == 23
    owner = root / "output-only-in-fixture"
    verify = lambda: native.cold_retry(first, owner, lambda _: child, g.prior.process_identity)
    proof = verify()
    assert proof["old_native_exit"] == 23 and proof["old_slot"] == slot
    before = {p: g.pin(p) for p in first.rglob("*") if p.is_file()}
    owner.mkdir()
    refuses(verify, "CROSS160_PRESERVE_OLD_NATIVE_ACTIVITY_OR_OUTPUT")
    assert before == {p: g.pin(p) for p in before}
    refuses(lambda: native.cold_retry(root / "missing", owner, lambda _: child, g.prior.process_identity),
            "WAIT_FOR_ORIGINAL_CROSS160_PARENT_EXIT_FOR_COLD_RETRY")
    assert native.owned("attempt-001")[1] != native.owned("attempt-002")[1]
    return proof | {"old_receipts_preserved": True, "partially_owned_output_refused": True,
                    "unobserved_wait_refused": True, "separate_future_owned_retry_paths": True}


def lock_exercise(root):
    lease = root / "isolated.lock"
    lease.touch()
    info = lease.stat()
    lock = {"path": str(lease), "device": info.st_dev, "inode": info.st_ino}
    wait_body = {"at": g.prior.now(), "source": "ACTUAL_PARENT_WAIT", "native_exit": 0}
    wait = g.publish(root / "SUCCESS_WAIT.json", wait_body)
    outcome = g.publish(root / "ISOLATED_RESULT.json", {"private_fixture": True})
    with lease.open("rb") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        refuses(lambda: native.release_once(root / "RELEASE.json", lease, lock, wait_body, wait, outcome),
                "CROSS160_SAME_INODE_IS_BUSY")
    ref = native.release_once(root / "RELEASE.json", lease, lock, wait_body, wait, outcome)
    g.close_proof(ref, lock, wait, outcome, wait_body["at"])
    refuses(lambda: g.close_proof(ref, lock | {"inode": info.st_ino + 1}, wait, outcome, wait_body["at"]),
            "ACTUAL_EXCLUSIVE_SAME_INODE_CLOSE_REQUIRED")
    refuses(lambda: g.availability(lock, lock | {"observed_open_pids": [93751]}),
            "WAIT_FOR_EXISTING_PRODUCTION_DESCRIPTOR_OWNER")
    assert g.availability(lock, lock | {"observed_open_pids": [93751]}, {93751})["inode"] == info.st_ino
    return {"held_private_descriptor_refused": True, "same_private_inode_actually_reacquired_and_closed": True,
            "wrong_inode_refused": True, "different_scheduled_descriptor_owner_refused": True}


def selected_phases(root):
    owner = root / "native-fixture"
    owner.mkdir()
    g.publish(owner / "PLAN.json", {"fixture_native": "A"})
    g.publish(owner / "VALIDATION_PLAN.json", {"fixture_native": "B"})
    lease = root / "phase-fixture.lock"
    lease.touch()
    inode = lease.stat().st_ino

    class Launch:
        EXACT_ARGV = None

        def phase(self, task, phase):
            child = self.subprocess.Popen(self.EXACT_ARGV, stdout=self.subprocess.PIPE, text=True)
            stdout, _ = child.communicate(timeout=5)
            assert child.returncode == 0 and json.loads(stdout) == [phase, inode] and task == g.TASK
            return child.returncode

    with lease.open("rb") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        def argv(phase):
            return [sys.executable, "-B", "-c", "import json, os, sys; "
                    "print(json.dumps([sys.argv[1], os.fstat(int(sys.argv[2])).st_ino]))", phase, str(held.fileno())]
        factory = g.adapt(g.base.selected_supervisor, HERE=root, OWNER=owner, TASK=g.TASK)
        with patch.object(g.base.ORIGINAL, "reuse", return_value=lambda _: Launch()), patch.object(
                g.prior, "segment_invocation", return_value=argv("compute")), patch.object(
                g.prior, "program_contract", return_value=argv("check")):
            supervisor = factory(held)
            refuses(lambda: supervisor.phase(g.TASK, "check"), "NO_OLD_PREFIX_OR_OUT_OF_SCOPE_NATIVE_LAUNCH")
            refuses(lambda: supervisor.phase("cross26.00.2016.segment.144_152", "compute"),
                    "NO_OLD_PREFIX_OR_OUT_OF_SCOPE_NATIVE_LAUNCH")
            supervisor.EXACT_ARGV = argv("check")
            refuses(lambda: supervisor.phase(g.TASK, "compute"), "EXACT_NATIVE_ARGV")
            for phase in ("compute", "check"):
                supervisor.EXACT_ARGV = argv(phase)
                assert supervisor.phase(g.TASK, phase) == 0
    return {"private_native_A_B_observed_same_inherited_inode": True,
            "early_B_wrong_scope_and_wrong_argv_refused": True}


def time_and_formal(root):
    owner = root / "order-fixture"
    plan = g.publish(root / "plan.json", {"private_fixture": True})
    contract = g.publish(root / "contract.json", {"private_fixture": True})
    now = datetime.now(timezone.utc)
    data = {"scope_fixture_only": True, "issuer_chat": g.prior.COORDINATOR,
            "decision": "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE", "task": g.TASK,
            "output_owner": str(owner), "prepared_plan": plan, "launcher": g.pin(native.ENTRY),
            "continuation_contract": contract, "queue_order": g.ORDER, "attempt": "attempt-001",
            "start_at": (now - timedelta(seconds=1)).isoformat(), "end_at": (now + timedelta(minutes=1)).isoformat()}
    def verify(name, value, digest=None):
        path = root / name
        stamp = g.publish(path, value)
        return native.validate_slot(path, digest or stamp["sha256"], "attempt-001", owner,
                                    Path(plan["path"]), Path(contract["path"]))
    assert verify("private-order.json", data) == data
    refuses(lambda: verify("wrong-digest.json", data, "0" * 64), "CROSS160_COORDINATOR_SLOT_DIGEST_MISMATCH")
    refuses(lambda: verify("wrong-queue.json", data | {"queue_order": g.ORDER[::-1]}),
            "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE")
    refuses(lambda: verify("wrong-attempt.json", data | {"attempt": "attempt-002"}),
            "CROSS160_EXACT_ATTEMPT_AND_BOUNDED_SLOT_REQUIRED")
    refuses(lambda: verify("expired.json", data | {"end_at": (now - timedelta(seconds=1)).isoformat()}),
            "OUTSIDE_EXACT_SLOT")
    final = {"status": "PASS_FISCAL_201910_201911_OFFICIAL", "scope": g.FISCAL_SCOPE, "task": g.FISCAL_SCOPE,
             "added": [g.FISCAL_SCOPE], "keys_this_pair": 779868, "samples_this_pair": 5832,
             "official_months": 120, "official_keys": 46181664, "repeat_added": 0}
    repeat = {"official_months": 120, "official_keys": 46181664, "repeat_added": 0, "added": [],
              "read_back_three_books": True}
    g.formal_shape(final, repeat)
    old = g.doc(g.pin(g.FISCAL.with_name("wave21") / "controller_candidate/FORMAL_ACCEPTANCE.json"))
    refuses(lambda: g.formal_shape(old, repeat), "EXACT_WAVE22_FISCAL120_FORMAL_SCOPE_REQUIRED")
    refuses(lambda: g.formal_shape(final, repeat | {"repeat_added": 1}),
            "EXACT_WAVE22_FISCAL120_FORMAL_SCOPE_REQUIRED")
    with patch.object(g, "fiscal_custody", return_value={"native": {"wait": g.publish(root / "WAIT.json", {"at": g.prior.now()})},
           "lock": {"path": "/private", "device": 11, "inode": 22}, "coordinator_start_after": g.prior.now()}), patch.object(
           g, "latest_wave14", return_value=({}, {"lock": {"path": "/private", "device": 11, "inode": 22},
                                                 "closed_at": "2026-12-08T14:00:00+00:00"})), patch.object(
           g.prior, "lock_state", return_value={"path": "/private", "device": 11, "inode": 22,
                                                 "observed_open_pids": [63891]}):
        refuses(g.predecessors, "WAIT_FOR_EXISTING_PRODUCTION_DESCRIPTOR_OWNER")
    return {"slot_issuer_and_digest_checked": True, "wrong_attempt_queue_and_expired_slot_refused": True,
            "authentic_old_fiscal118_refused": True, "non_idempotent_formal_receipt_refused": True,
            "competing_scheduled_lane_refused": True}


if __name__ == "__main__":
    sys.addaudithook(audit)
    retained, ref = g.latest_wave14()
    rows = g.validate_prefix(g.doc(retained["queue"]), g.prefix())
    _, frozen = g.preflight(native.owned("attempt-001")[1])
    assert len(rows) == 10 and sum(r["keys"] for _, r in rows) == 161226
    assert frozen["candidate_keys"] == 16640 and frozen["candidate_state_samples"] == 14
    with TemporaryDirectory(prefix="isolated-", dir=g.HERE) as folder:
        root = Path(folder)
        cold = dispatch_and_retry(root)
        private = lock_exercise(root) | selected_phases(root) | time_and_formal(root)
    print(json.dumps({"status": "PASS_CROSS160_PRIVATE_CUSTODY_AND_RECOVERY", "prior_cross": ref,
                      "prefix_segments": len(rows), "prefix_keys": 161226, "candidate_keys": 16640,
                      "candidate_state_samples": 14, "verified_frozen_sources": len(g.doc(frozen["original_plan"])["source_pins"]),
                      "private_parent_exit": cold["old_native_exit"],
                      "recovery_guards": {k: v for k, v in cold.items() if isinstance(v, bool)} | private,
                      "production_lock_opened": False, "production_started": False, "formal_written": False,
                      "coordinator_slot_issued": False}, ensure_ascii=False))
