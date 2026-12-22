"""Coordinator-owned wait, exact one-time slot, native dispatch and close for Cross26 2017/00."""
import argparse
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M

C, A, P = M.C, M.A, M.P
MANAGED_SHA = "be879a76f31e50fe90be95db0812ab039c2fe1cb0b59dc0f00baef7e0edcccdd"
READBACK_SHA = "54047b71633318722c551b8e2023c79fc2fccb78ddebd68b6e354a3edd19dcca"
READY = "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR"
CLOSED = "ACTUAL_CROSS26_2017_00_000_008_PARENT_AND_AB_SAME_INODE_CLOSED"
WAITABLE = {
    "WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE",
    "WAIT_OTHER_PRODUCTION_INODE_OPENERS", "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE", "WAIT_ORIGINAL_DISK_FLOOR",
}
need = C.need


def save(path, value):
    return M.M.publish_completion(path, value)


def load(path):
    return C.read(C.pin(path), path)


def exact(ref, path):
    return C.read(ref, path)


def sealed():
    proof = C.read(C.pin(HERE / "MANAGED_CANDIDATE_READBACK.json", READBACK_SHA))
    need(C.pin(M.ENTRY, MANAGED_SHA) in proof["candidate"] and proof["scope"] == M.SCOPE and proof["segment"] == M.SEGMENT,
         "EXACT_ORIGINAL_MANAGED_FIRST_SEGMENT_RELEASE_REQUIRED")


def confirm_previous(fields):
    pair = fields["daily_month"]
    refs = pair["refs"]
    expected = {
        "follower": P.PAIR_FOLLOW, "adoption": P.PAIR_ADOPT / "FINAL_READBACK.json",
        "managed_release": P.PAIR_RUN / "NATIVE_TERMINAL_READBACK.json", "managed_parent": P.PAIR_RUN / "WAIT.json",
        "managed_result": P.PAIR_RUN / "RESULT.json", "same_inode_release": P.PAIR_RUN / "SAME_INODE_RELEASE.json",
        "fiscal128": P.FISCAL_FINAL,
    }
    resolved = {key: exact(refs[key], path) for key, path in expected.items()}
    follower, formal = resolved["follower"], resolved["adoption"]
    release, native_parent = resolved["same_inode_release"], resolved["managed_parent"]
    post_path = Path(pair["actual_formal_wait"]["path"])
    need(post_path.parent.parent == P.PAIR_ADOPT and post_path.parent.name in ("post-001", "post-002")
         and post_path.name == "POST_WAIT.json", "ORIGINAL_DAILY_MONTH_POST_SCOPE_REQUIRED_AT_ISSUE")
    post = exact(pair["actual_formal_wait"], post_path)
    inode = fields["shared_lock"]
    need(fields["scope"] == M.SCOPE and fields["segment"] == M.SEGMENT and fields["issuer_chat"] == C.COORDINATOR
         and fields["attempt"] == M.ATTEMPT.name and fields["entry"] == C.pin(M.ENTRY, MANAGED_SHA)
         and fields["formal_credit"] == 0 and follower["scope"] == formal["scope"] == P.PAIR
         and follower["original_formal"] == refs["adoption"] and follower["same_inode_release"] == refs["same_inode_release"]
         and formal["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and formal["post_wait"] == pair["actual_formal_wait"] and formal["same_inode_release"] == refs["same_inode_release"]
         and release["parent_actual_wait"] == refs["managed_parent"] and post["source"] == native_parent["source"] == "ACTUAL_PARENT_WAIT"
         and P.zero(post["native_exit"]) and P.zero(native_parent["native_exit"]) and P.closure(release, inode)
         and P.same_inode() == inode and pair["released_at"] == release["closed_at"] and pair["formal_at"] == formal["at"],
         "ACTUAL_DAILY_MONTH_FORMAL_AND_SAME_INODE_REQUIRED_AT_ISSUE")
    P.timestamps(native_parent["at"], release["closed_at"], post["at"], formal["at"])
    for key, path in (("progress", P.BOOK), ("events", P.EVENTS)):
        need(C.pin(path) == fields["current_bookkeeping"][key], "CURRENT_ORIGINAL_BOOKKEEPING_CHANGED_BEFORE_ISSUE")
    need(not P.ACTIVE_JOURNAL.exists() and not P.FUTURE_OWNER.exists() and P.FUTURE_OWNER.resolve() == P.FUTURE_OWNER,
         "ORIGINAL_SHARED_JOURNAL_OR_OWNER_CHANGED_AT_ISSUE")


class Follower:
    def __init__(self, home=HERE, *, backend=M.ENTRY, authorizer=A.coordinator, confirm=confirm_previous):
        self.home, self.backend = home, backend
        self.board = home / "moderator_follow"
        self.slot, self.attempt = home / M.SLOT.name, home / M.ATTEMPT.name
        self.authorizer, self.confirm = authorizer, confirm

    def argv(self, action, *args):
        return [str(C.NATIVE), "-I", "-B", str(self.backend), action, *args]

    def invoke(self, action, *args):
        argv = self.argv(action, *args)
        with subprocess.Popen(argv, cwd=P.PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            out, err = child.communicate()
            try:
                result = json.loads(out)
            except json.JSONDecodeError:
                result = None
            return {"source": "OWN_SUBPROCESS_WAIT", "pid": child.pid, "dispatcher_pid": os.getpid(), "argv": argv,
                    "actual_exit": child.returncode, "result": result, "stdout": out, "stderr": err, "at": A.L.now()}

    def typed_preview(self):
        got = self.invoke("preflight")
        result = got["result"]
        need(isinstance(result, dict), "ORIGINAL_2017_PREVIEW_NOT_SINGLE_MACHINE_RECEIPT")
        entered = got["actual_exit"] == 0 and result["status"] == READY
        pending = got["actual_exit"] == 75 and result["status"] in WAITABLE
        need((entered or pending) and result["production_started"] is result["production_lock_opened"] is False
             and result["formal_credit"] == 0,
             "ORIGINAL_2017_PREFLIGHT_REFUSED_PRESERVE:" + str(result.get("reason", result["status"])))
        return got

    def finish_claim(self, claim):
        slot = claim["slot"]
        need(C.pin(self.slot) == slot, "EXISTING_COORDINATOR_SLOT_DRIFT_PRESERVED")
        ready = exact(claim["preflight"], self.board / "READY_PREFLIGHT.json")
        signed = exact(slot, self.slot)
        need(ready["source"] == "OWN_SUBPROCESS_WAIT" and ready["actual_exit"] == 0
             and ready["argv"] == self.argv("preflight") and ready["result"]["status"] == READY
             and signed == ready["result"]["slot_fields"] | {"start_at": signed["start_at"], "end_at": signed["end_at"]},
             "EXISTING_2017_CLAIM_DID_NOT_BIND_ACTUAL_PREFLIGHT")
        wpath = self.attempt / "WAIT.json"
        if not wpath.is_file():
            return {"status": "EXISTING_2017_CLAIM_WITHOUT_ACTUAL_PARENT_WAIT_PRESERVED", "slot": slot,
                    "formal_credit": 0}, 75
        wr = C.pin(wpath)
        wait = exact(wr, wpath)
        launched = exact(wait["launch"], self.attempt / "LAUNCH.json")
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == launched["scope"] == M.SCOPE
             and wait["segment"] == launched["segment"] == M.SEGMENT and wait["pid"] == launched["pid"]
             and type(wait["native_exit"]) is int and launched["slot"] == slot and launched["source"] == "ACTUAL_CHILD_LAUNCH"
             and launched["argv"] == self.argv("native-child", slot["sha256"])
             and wait["stdout"] == C.pin(self.attempt / "native.stdout")
             and wait["stderr"] == C.pin(self.attempt / "native.stderr"),
             "EXISTING_2017_ACTUAL_PARENT_WAIT_NOT_CLAIMED")
        if wait["native_exit"] != 0:
            return {"status": "ACTUAL_2017_NATIVE_PARENT_FAILURE_PRESERVED", "native_wait": wr,
                    "actual_exit": wait["native_exit"], "formal_credit": 0}, wait["native_exit"]
        written = self.board / "FINAL_READBACK.json"
        if written.is_file():
            result = load(written)
        else:
            closed = self.invoke("read-and-close", slot["sha256"])
            result = closed["result"]
            need(isinstance(result, dict), "ORIGINAL_2017_CLOSE_RECEIPT_UNREADABLE")
            if closed["actual_exit"] != 0:
                if not (self.board / "FIRST_CLOSE_REFUSAL.json").exists():
                    save(self.board / "FIRST_CLOSE_REFUSAL.json", closed)
                return result, closed["actual_exit"]
        independent = exact(result["native_terminal_readback"], self.attempt / "NATIVE_TERMINAL_READBACK.json")
        release = exact(result["same_inode_release"], self.attempt / "SAME_INODE_RELEASE.json")
        need(result["status"] == CLOSED and result["native_wait"] == release["parent_wait"] == wr
             and result["formal_credit"] == 0 and result["full_bucket_year"] is False
             and (result["keys"], result["fixed_HELD_samples"]) == (16484, 46)
             and release["scope"] == M.SCOPE and release["segment"] == M.SEGMENT
             and P.closure(release, signed["shared_lock"]) and release["completion"] == result["completion"]
             and independent | {"native_terminal_readback": result["native_terminal_readback"]} == result,
             "ORIGINAL_2017_FOLLOWER_TERMINAL_SCOPE_OR_INODE_DRIFT")
        if not written.is_file():
            save(written, result)
        return result, 0

    def follow(self, seconds, minutes):
        self.authorizer()
        need(seconds >= 0 and minutes > 0, "ORIGINAL_COORDINATOR_NONNEGATIVE_WAIT_AND_POSITIVE_SLOT")
        need(self.board.resolve() == self.board and not self.board.is_symlink(), "PRIVATE_FOLLOWER_OWNER_REQUIRED")
        self.board.mkdir(exist_ok=True)
        lock = self.board / "watch.lock"
        with os.fdopen(os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "rb") as watch:
            fcntl.flock(watch.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            claim_path = self.board / "CLAIM.json"
            if claim_path.is_file():
                return self.finish_claim(load(claim_path))
            if os.path.lexists(self.slot) or os.path.lexists(self.attempt):
                return {"status": "EXISTING_2017_SLOT_OR_ATTEMPT_WITHOUT_OWN_CLAIM_PRESERVED", "formal_credit": 0}, 75
            stop = time.monotonic() + seconds
            while True:
                gate = self.typed_preview()
                if gate["actual_exit"] == 0:
                    break
                first_wait = self.board / "WAITING.json"
                if not first_wait.is_file():
                    save(first_wait, gate)
                left = stop - time.monotonic()
                if left <= 0:
                    return gate["result"], 75
                time.sleep(min(10, left))
            need(not os.path.lexists(self.slot) and not os.path.lexists(self.attempt), "PRESERVE_COMPETING_2017_SLOT_OR_ATTEMPT")
            fields = gate["result"]["slot_fields"]
            self.confirm(fields)
            ready_path = self.board / "READY_PREFLIGHT.json"
            if ready_path.is_file():
                prior = load(ready_path)
                need(prior["argv"] == gate["argv"] and prior["actual_exit"] == 0
                     and prior["result"]["slot_fields"] == fields, "PRESERVE_DIFFERENT_PRIOR_2017_PREFLIGHT")
                preflight = C.pin(ready_path)
            else:
                preflight = save(ready_path, gate)
            now = C.clock(A.L.now())
            need(C.clock(fields["daily_month"]["formal_at"]) <= now, "ORIGINAL_FORMAL_PREDECESSOR_MUST_PRECEDE_SLOT")
            slot = save(self.slot, fields | {"start_at": now.isoformat(), "end_at": (now + timedelta(minutes=minutes)).isoformat()})
            claim = {"preflight": preflight, "slot": slot, "issued_at": now.isoformat()}
            save(claim_path, claim)
            launched = self.invoke("dispatch", slot["sha256"])
            save(self.board / "DISPATCH_WAIT.json", launched)
            if launched["actual_exit"] != 0 and not (self.attempt / "WAIT.json").is_file():
                return {"status": "ACTUAL_2017_DISPATCH_REFUSAL_PRESERVED", "dispatch": C.pin(self.board / "DISPATCH_WAIT.json"),
                        "actual_exit": launched["actual_exit"], "formal_credit": 0}, launched["actual_exit"]
            return self.finish_claim(claim)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_subparsers(dest="mode")
    mode.add_parser("preview")
    watch = mode.add_parser("follow")
    watch.add_argument("--wait-seconds", type=int, required=True)
    watch.add_argument("--slot-minutes", type=int, required=True)
    args = parser.parse_args()
    sealed()
    runner = Follower()
    if args.mode == "follow":
        return runner.follow(args.wait_seconds, args.slot_minutes)
    gate = runner.typed_preview()
    return gate["result"], gate["actual_exit"]


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ORIGINAL_ISOLATED_PYTHON")
    try:
        result, rc = main()
    except (ValueError, OSError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        result, rc = {"status": "CROSS26_2017_FOLLOW_REFUSAL_PRESERVED", "reason": str(error), "formal_credit": 0}, 75
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
