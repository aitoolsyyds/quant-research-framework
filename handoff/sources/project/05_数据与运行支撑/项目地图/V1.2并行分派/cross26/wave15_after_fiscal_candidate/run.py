"""Coordinator-owned dispatch and safe readback for the frozen Cross26 160/168 segment."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import gate as g


HERE = g.HERE
ENTRY = Path(__file__).resolve()
PYTHON = sys.executable
ATTEMPTS = ("attempt-001", "attempt-002")
need, pin, doc, publish = g.need, g.pin, g.doc, g.publish


def owned(name):
    need(name in ATTEMPTS, "EXACT_CROSS160_ATTEMPT_REQUIRED")
    root = HERE / name
    need(root.resolve() == root, "CROSS160_ATTEMPT_OWNER_ALIAS")
    seq = name.split("-")[1]
    owner = g.prior.FACTOR / "V1.2全量验收" / f"cross26_wave15_2016_00_offsets160_168_run_{seq}"
    return root, owner


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == g.prior.COORDINATOR, "CROSS160_EXACT_COORDINATOR_ONLY")


def cold_retry(root, owner, before_command, identity):
    board = root / "continuation_wait"
    wait_ref = g.present(board / "WAIT.json", "WAIT_FOR_ORIGINAL_CROSS160_PARENT_EXIT_FOR_COLD_RETRY")
    wait = g.exact(board / "WAIT.json", wait_ref)
    launch = g.exact(board / "LAUNCH.json", wait["launch"])
    slot_ref = pin(root / "COORDINATOR_SLOT.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] != 0
         and wait["pid"] == launch["pid"] and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["scope"] == g.TASK and launch["slot"] == slot_ref and launch["argv"] == before_command(slot_ref)
         and identity(wait["pid"]) != tuple(launch["identity"]) and g.clock(launch["at"]) <= g.clock(wait["at"])
         and wait["stdout"] == pin(board / "native.stdout") and wait["stderr"] == pin(board / "native.stderr"),
         "CROSS160_OLD_ACTUAL_NONZERO_PARENT_REQUIRED")
    need(not (root / "NATIVE_RESULT.json").exists() and not (root / "native").exists()
         and not (root / "LOCK_ACQUIRED.json").exists() and not owner.exists() and not owner.is_symlink(),
         "CROSS160_PRESERVE_OLD_NATIVE_ACTIVITY_OR_OUTPUT")
    return {"old_actual_wait": wait_ref, "old_launch": wait["launch"], "old_slot": slot_ref,
            "old_owner": str(owner), "old_native_exit": wait["native_exit"]}


def command(name, slot):
    return [PYTHON, "-B", "-u", str(ENTRY), "run", "--attempt", name, "--slot-sha256", slot["sha256"]]


class Candidate:
    def __init__(self, name):
        self.name = name
        self.root, self.owner = owned(name)
        self.native = self.root / "native" / g.TASK
        self.plan = self.root / "PREPARED_PLAN.json"
        self.contract = self.root / "CONTINUATION.json"
        self.slot = self.root / "COORDINATOR_SLOT.json"
        self.result = self.root / "NATIVE_RESULT.json"
        self.board = self.root / "continuation_wait"

    def retry_binding(self):
        if self.name == "attempt-001":
            return None
        root, owner = owned("attempt-001")
        return cold_retry(root, owner, lambda slot: command("attempt-001", slot), g.prior.process_identity)

    def prepare(self, write=False):
        custody, _ = g.predecessors()
        g.base.fresh_owner(self.owner, self.native)
        staged, reference = g.preflight(self.owner)
        prefix = g.prefix()
        g.validate_prefix(doc(reference["original_queue"]), prefix)
        verified = self.retry_binding()
        if write:
            coordinator()
            self.root.mkdir(exist_ok=True)
            publish_or_verify(self.plan, staged)
        if self.plan.is_file():
            plan_ref = pin(self.plan)
            need(g.exact(self.plan, plan_ref) == staged, "CROSS160_STAGED_PLAN_DRIFT")
        else:
            plan_ref = None
        contract = {"task": g.TASK, "owner": str(self.owner), "launcher": pin(ENTRY),
                    "gate": pin(Path(g.__file__)), "prepared_plan": plan_ref,
                    "source_readback": pin(g.READ_ONLY / "NEXT_BATCH.json"),
                    "original_queue": reference["original_queue"], "prefix": [ref for _, ref in prefix],
                    "queue_order": g.ORDER, "prerequisites": custody, "cold_retry": verified}
        if write:
            publish_or_verify(self.contract, contract)
        if self.contract.is_file():
            need(g.exact(self.contract, pin(self.contract)) == contract, "CROSS160_SEALED_CONTRACT_DRIFT")
        return contract | {"continuation_contract": pin(self.contract) if self.contract.is_file() else None,
                           "expected_keys": g.KEYS, "fixed_state_samples": g.SAMPLES,
                           "production_started": False, "formal_credit": 0}

    def slot_template(self):
        prepared = self.prepare(write=True)
        return {"issuer_chat": g.prior.COORDINATOR, "decision": "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
                "task": g.TASK, "output_owner": str(self.owner), "prepared_plan": prepared["prepared_plan"],
                "launcher": prepared["launcher"], "continuation_contract": prepared["continuation_contract"],
                "queue_order": g.ORDER, "prerequisites": prepared["prerequisites"], "attempt": self.name}

    def authorize(self, sha):
        if not sha or not self.slot.is_file():
            raise g.prior.NotReady("CROSS160_COORDINATOR_SLOT_REQUIRED_NO_LOCK_ATTEMPT")
        coordinator()
        slot = validate_slot(self.slot, sha, self.name, self.owner, self.plan, self.contract)
        custody, live = g.predecessors(allow_self=True)
        need(slot["prerequisites"] == custody == doc(pin(self.contract))["prerequisites"]
             and g.clock(custody["coordinator_start_after"]) <= g.clock(slot["start_at"]),
             "CROSS160_CURRENT_FISCAL120_OR_FORMAL_QUEUE_DRIFT")
        return live

    def job(self, plan):
        return {"id": g.SEGMENT, "directory": str(self.owner), "plan": plan, "offsets": g.OFFSETS,
                "expected_keys": g.KEYS, "sample_count": g.SAMPLES}

    def checked_result(self, queue, rows):
        result = g.adapt(g.base.checked_result, OWNER=self.owner, OFFSETS=g.OFFSETS, KEYS=g.KEYS,
                         SAMPLES=g.SAMPLES, validate_prefix=g.validate_prefix)(queue, rows)
        return result | {"isolated_combined_keys": g.PREFIX_KEYS + g.KEYS,
                         "isolated_combined_state_samples": g.PREFIX_SAMPLES + g.SAMPLES}

    def actual_dispatch(self, sha):
        target = self.board / "LAUNCH.json"
        stop = time.monotonic() + 8
        while not target.is_file() and time.monotonic() < stop:
            time.sleep(0.04)
        if not target.is_file():
            raise g.prior.NotReady("CROSS160_ORIGINAL_DISPATCH_REQUIRED")
        launch = g.exact(target, pin(target))
        slot = pin(self.slot)
        need(launch["slot"] == slot and slot["sha256"] == sha and launch["scope"] == g.TASK
             and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == os.getpid()
             and launch["dispatcher_pid"] == os.getppid() and launch["identity"] == list(g.prior.process_identity(os.getpid()))
             and launch["argv"] == command(self.name, slot), "CROSS160_TRUE_DISPATCH_IDENTITY_REQUIRED")

    def run(self, sha):
        self.authorize(sha)
        self.actual_dispatch(sha)
        return g.adapt(g.base.run, HERE=self.root, OWNER=self.owner, TASK=g.TASK, NATIVE=self.native,
                       PLAN=self.plan, SLOT=self.slot, RESULT=self.result, __file__=str(ENTRY), authorize=self.authorize,
                       prepare=self.prepare, prefix=g.prefix, job=self.job, validate_prefix=g.validate_prefix,
                       checked_result=self.checked_result,
                       selected_supervisor=g.adapt(g.base.selected_supervisor, HERE=self.root, OWNER=self.owner,
                                                   TASK=g.TASK))(sha)

    def dispatch(self, sha):
        live = self.authorize(sha)
        g.availability(g.lock_shape(live), live)
        self.prepare()
        need(not self.board.exists() and not self.result.exists(), "CROSS160_PRESERVE_PREVIOUS_DISPATCH")
        self.board.mkdir()
        return dispatch_child(self.board, command(self.name, pin(self.slot)), pin(self.slot))

    def review(self):
        _, wait, wait_ref, ref = g.previous_close.read_success(self.root, g.TASK, g.KEYS, g.SAMPLES)
        result = g.adapt(g.base.review, HERE=self.root, OWNER=self.owner, PLAN=self.plan, RESULT=self.result,
                         prefix=g.prefix, checked_result=self.checked_result)()
        return result | {"actual_parent_wait": wait_ref, "parent_wait_at": wait["at"], "original_result": ref,
                         "remaining_segments": 5, "remaining_keys": 77974, "remaining_state_samples": 108}

    def release(self):
        coordinator()
        expected, wait, wait_ref, result_ref = g.previous_close.read_success(self.root, g.TASK, g.KEYS, g.SAMPLES)
        target = self.board / "SAME_INODE_RELEASE.json"
        if target.is_file():
            ref = pin(target)
            g.close_proof(ref, expected, wait_ref, result_ref, wait["at"])
            return ref
        self.review()
        g.availability(expected, g.prior.lock_state())
        return release_once(target, Path(expected["path"]), expected, wait, wait_ref, result_ref)


def publish_or_verify(path, value):
    if path.is_file():
        ref = pin(path)
        need(g.exact(path, ref) == value, "PRESERVE_DIFFERENT_EXISTING_CROSS160_RECEIPT")
        return ref
    return publish(path, value)


def validate_slot(path, sha, name, owner, plan, contract):
    slot_ref = pin(path)
    need(slot_ref["sha256"] == sha, "CROSS160_COORDINATOR_SLOT_DIGEST_MISMATCH")
    slot = g.exact(path, slot_ref)
    header = g.adapt(g.base.slot_header, __file__=str(ENTRY), OWNER=owner, TASK=g.TASK, QUEUE_ORDER=g.ORDER)
    start = header(slot, datetime.now(timezone.utc), pin(plan))
    need(slot["attempt"] == name and slot["continuation_contract"] == pin(contract)
         and g.clock(slot["end_at"]) - start <= timedelta(minutes=15),
         "CROSS160_EXACT_ATTEMPT_AND_BOUNDED_SLOT_REQUIRED")
    return slot


def dispatch_child(board, argv, slot):
    with (board / "native.stdout").open("xb") as stdout, (board / "native.stderr").open("xb") as stderr:
        worker = subprocess.Popen(argv, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL, start_new_session=True)
        launch = None
        try:
            identity = g.prior.process_identity(worker.pid)
            need(identity is not None, "CROSS160_ORIGINAL_CHILD_PROCESS_IDENTITY_MISSING")
            launch = publish(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": worker.pid,
                "scope": g.TASK, "dispatcher_pid": os.getpid(), "identity": list(identity), "argv": argv,
                "slot": slot, "at": g.prior.now()})
        finally:
            exit_code = worker.wait()
            publish(board / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": exit_code,
                         "pid": worker.pid, "at": g.prior.now(), "launch": launch,
                         "stdout": pin(board / "native.stdout"), "stderr": pin(board / "native.stderr")})
    return exit_code


def release_once(target, lock, identity, wait, wait_ref, result_ref):
    with lock.open("rb") as lease:
        try:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise g.prior.NotReady("CROSS160_SAME_INODE_IS_BUSY") from error
        current = os.fstat(lease.fileno())
        need((current.st_dev, current.st_ino) == (identity["device"], identity["inode"]),
             "CROSS160_SAME_INODE_REPLACED_AFTER_WAIT")
        acquired = g.prior.now()
    closed = g.prior.now()
    need(g.clock(wait["at"]) <= g.clock(acquired) <= g.clock(closed), "CROSS160_RELEASE_CLOCK_DRIFT")
    return publish(target, identity | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True,
                   "closed": True, "acquired_at": acquired, "closed_at": closed,
                   "native_parent_wait": wait_ref, "verification": result_ref})


def wait_ready(candidate, seconds, poll):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return candidate.prepare()
        except g.prior.NotReady:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(remaining, poll))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("frozen-preflight", "preflight", "wait-ready", "stage", "slot-template",
                                        "dispatch", "run", "review", "controller-release"))
    parser.add_argument("--attempt", choices=ATTEMPTS, default=ATTEMPTS[0])
    parser.add_argument("--slot-sha256")
    parser.add_argument("--wait-seconds", type=int, default=3600)
    parser.add_argument("--poll", type=int, default=5)
    args = parser.parse_args()
    need(__debug__ and 0 <= args.wait_seconds <= 14400 and 1 <= args.poll <= 30, "BOUNDED_CROSS160_WAIT_REQUIRED")
    candidate = Candidate(args.attempt)
    match args.mode:
        case "frozen-preflight":
            staged, reference = g.preflight(candidate.owner)
            answer = {"status": "CROSS160_ORIGINAL_FROZEN_PREFLIGHT_OK", "owner": str(candidate.owner),
                      "frozen_reference": reference, "private_plan_scope": staged["scope"]}
        case "preflight":
            answer = candidate.prepare()
        case "wait-ready":
            answer = wait_ready(candidate, args.wait_seconds, args.poll)
        case "stage":
            answer = candidate.prepare(write=True)
        case "slot-template":
            answer = candidate.slot_template()
        case "dispatch":
            return candidate.dispatch(args.slot_sha256)
        case "run":
            answer = candidate.run(args.slot_sha256)
        case "review":
            answer = candidate.review()
        case "controller-release":
            answer = candidate.release()
    print(json.dumps(answer, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except g.prior.NotReady as error:
        print(json.dumps({"status": "PENDING_NO_COMPUTE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, AssertionError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_OR_FAILED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
