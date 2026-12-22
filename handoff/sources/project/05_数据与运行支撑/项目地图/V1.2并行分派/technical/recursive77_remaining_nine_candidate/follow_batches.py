"""Coordinator-only serial follower over the five original PRICE77 batch controllers."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.dont_write_bytecode = True
from inventory import BATCHES, HERE, PROJECT, need, raw_pin, read
from priority import OWNER, ordered

MANAGED = HERE / "managed.py"
FINAL = "FINAL_READBACK.json"
TERMINAL = "PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL"
B_PASSED = "PASS_FULL_BUCKET_KEYS_ORDERED_DEPENDENCIES_AND_INDEPENDENT_EMA_RSI_ONLY"
UPSTREAM = ("price77_55", "technical_198060", "cross26_tail", "cross26_whole", "fiscal126")


class Pending(RuntimeError):
    pass


class Preserve(RuntimeError):
    pass


def now():
    return datetime.now(timezone.utc)


def zero(value):
    return type(value) is int and value == 0


class OriginalBatches:
    def __init__(self, home, entry, project):
        self.home, self.entry, self.project = home, entry, project
        self.board = home / "moderator_follow_batches"

    def paths(self, batch):
        return (self.home / "staged" / batch,
                self.home / "attempts" / batch / "controller_launch",
                self.board / batch)

    def save(self, path, content):
        need(path.resolve() == path and path.is_relative_to(self.home), "ONLY_OWNED_FOLLOWER_WRITES")
        with path.open("x", encoding="utf-8") as file:
            json.dump(content, file, ensure_ascii=False, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        return raw_pin(path)[0]

    def invoke(self, batch, action, *args):
        argv = [sys.executable, "-B", str(self.entry), batch, action, *args]
        process = subprocess.run(argv, cwd=self.project, capture_output=True, text=True, check=False)
        output = None
        for line in (process.stdout.strip(), process.stderr.strip()):
            if line:
                try:
                    output = json.loads(line)
                    break
                except json.JSONDecodeError:
                    pass
        return {"argv": argv, "actual_exit": process.returncode, "output": output,
                "stdout": process.stdout, "stderr": process.stderr, "at": now().isoformat()}

    def observed_step(self, receipts, batch, action, *args):
        target = receipts / f"{action}.json"
        argv = [sys.executable, "-B", str(self.entry), batch, action, *args]
        if target.is_file():
            _, result = read(target)
            need(result["argv"] == argv, "EXISTING_STEP_ARGUMENTS_PRESERVED:" + batch + ":" + action)
        else:
            result = self.invoke(batch, action, *args)
            # A busy original lock can clear without another calc dispatch.
            if action == "controller-release" and result["actual_exit"] == 75:
                reason = str(result["output"]) + result["stderr"]
                if "Resource temporarily unavailable" in reason or "BlockingIOError" in reason:
                    raise Pending("WAIT_FOR_IDLE_INODE_TO_PROVE_RELEASE:" + batch)
            self.save(target, result)
        if result["actual_exit"]:
            raise Preserve(f"{batch}:{action} actual exit {result['actual_exit']} retained at {target}")
        return result["output"]

    def true_terminal(self, batch, controls, terminal):
        parent_path = controls / "WAIT.json"
        parent_ref, parent = read(parent_path)
        lease_ref, lease = read(controls / "LEASE.json")
        stage_dir, _, _ = self.paths(batch)
        stage = read(stage_dir / "STAGING.json", terminal["stage"])[1]
        order = read(stage_dir / "CONTROLLER_ORDER.json", terminal["order"])[1]
        predecessor = stage["input"]["predecessor_old_pair"]
        need(terminal["status"] == TERMINAL and terminal["scope"] == "PRICE77_FIXED_ENDPOINT_REMAINING_NINE_" + batch
             and terminal["parent_wait"] == parent_ref and parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"])
             and lease["pid"] == parent["pid"] and lease["stage"] == terminal["stage"] and lease["order"] == terminal["order"]
             and order["previous_real_release"] == predecessor["same_inode_release"]
             and terminal["same_inode"] == lease["same_inode"] == order["same_inode"] == predecessor["same_inode"]
             and terminal["formal_written"] is False and [r["bucket"] for r in terminal["accepted"]] == list(BATCHES[batch]),
             "WRONG_ORIGINAL_BATCH_TERMINAL_OR_UPSTREAM:" + batch)
        rule_rows = {row["bucket"]: row for row in stage["input"]["buckets"]}
        children = []
        for row in terminal["accepted"]:
            k = row["bucket"]
            home = controls / f"bucket_{k:02d}"
            a = read(home / "WAIT.json", row["wait"])[1]
            launcher = read(home / "LAUNCH.json", a["launch"])[1]
            audit_ref, audit = read(home / "BODY_OPEN_AUDIT.json")
            b = read(home / "INDEPENDENT_REVIEW.json", row["independent"])[1]
            basis = rule_rows[k]
            expected = [p["frozen_body_reference"]["path"] for p in basis["d74"]["prepared_parts"]]
            report = b["result"]
            need(a["source"] == "OWN_SUBPROCESS_WAIT" and zero(a["native_exit"])
                 and a["scope"] == launcher["scope"] == audit["bucket"] == report["bucket"] == k
                 and a["pid"] == launcher["pid"] and launcher["parent_pid"] == parent["pid"]
                 and audit["data_bodies"] == sorted(expected) and zero(audit["raw_vendor_body_opens"])
                 and zero(audit["expected_exit"]) and b["native_wait"] == row["wait"] and zero(b["actual_exit"])
                 and report["status"] == B_PASSED and report["keys"] == row["keys"] == basis["keys"]
                 and report["independent_numeric_cases"] + report["independent_nonfinite_cases"] == 2 * basis["target_natives"],
                 "WRONG_ORIGINAL_A_B_OR_PREPARED_READ_EVIDENCE:" + batch)
            children.append({"bucket": k, "original_A_wait": row["wait"], "original_B_review": row["independent"],
                             "body_open_audit": audit_ref, "keys": row["keys"], "natives": basis["target_natives"],
                             "prepared_body_reads": len(audit["data_bodies"]),
                             "fixed_numeric_or_state_checks": report["independent_numeric_cases"] + report["independent_nonfinite_cases"]})
        return {"batch": batch, "original_terminal": terminal, "actual_parent_wait": parent_ref, "lease": lease_ref,
                "upstream": {key: predecessor[key] for key in UPSTREAM},
                "previous_real_release": predecessor["same_inode_release"], "buckets": children}

    def with_release(self, batch, controls, collected, release_ref):
        terminal = collected["original_terminal"]
        release = read(controls / "SAME_INODE_RELEASE.json", release_ref)[1]
        need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
             and release["acquired"] is release["closed"] is True
             and release["native_parent_wait"] == collected["actual_parent_wait"]
             and release["accepted"] == terminal["accepted"]
             and {k: release[k] for k in ("path", "device", "inode")} == terminal["same_inode"],
             "WRONG_ORIGINAL_SAME_INODE_CLOSE:" + batch)
        parent = read(controls / "WAIT.json", collected["actual_parent_wait"])[1]
        ordered(parent["at"], release["acquired_at"], release["closed_at"])
        return collected | {"same_inode_release": release_ref, "closed_at": release["closed_at"]}

    def finish_existing(self, batch, controls, receipts):
        parent_path = controls / "WAIT.json"
        if not parent_path.is_file():
            raise Pending("PRESERVE_ATTEMPT_WITHOUT_REAL_PARENT_WAIT:" + batch)
        parent_ref, parent = read(parent_path)
        if parent["source"] != "ACTUAL_PARENT_WAIT" or not zero(parent["native_exit"]):
            raise Preserve(f"{batch}: original parent exit {parent.get('native_exit')} retained at {parent_ref['path']}")
        terminal = self.observed_step(receipts, batch, "terminal-readback")
        collected = self.true_terminal(batch, controls, terminal)
        release_ref = self.observed_step(receipts, batch, "controller-release")
        return self.with_release(batch, controls, collected, release_ref)

    def next_batch(self):
        for batch in BATCHES:
            _, _, receipts = self.paths(batch)
            if not (receipts / FINAL).is_file():
                return batch
        return None

    def preview(self):
        batch = self.next_batch()
        if batch is None:
            return {"status": "FOLLOWER_ALREADY_COLLECTED_ALL", "next_batch": None}, 0
        outcome = self.invoke(batch, "preflight")
        return {"status": "PRICE77_READ_ONLY_MANAGED_PREVIEW", "next_batch": batch, "original": outcome}, outcome["actual_exit"]

    def one_batch(self, batch, stop):
        stage_dir, controls, receipts = self.paths(batch)
        order = stage_dir / "CONTROLLER_ORDER.json"
        stage = stage_dir / "STAGING.json"
        attempt = controls.parent
        receipts.mkdir(exist_ok=True)
        final = receipts / FINAL
        if final.is_file():
            ref, data = read(final)
            collected = self.true_terminal(batch, controls, data["original_terminal"])
            need(data == self.with_release(batch, controls, collected, data["same_inode_release"]),
                 "EXISTING_SUCCESS_READBACK_DRIFT:" + batch)
            return ref, data
        if attempt.exists() or attempt.is_symlink():
            result = self.finish_existing(batch, controls, receipts)
            return self.save(final, result), result
        # An existing authorization is never replaced or implicitly used to open a new owner.
        if order.exists() or order.is_symlink() or stage.exists() or stage.is_symlink():
            raise Preserve("EXISTING_UNSIGNED_STAGE_OR_SIGNED_ORDER_PRESERVED:" + batch)
        while True:
            observation = self.invoke(batch, "preflight")
            if zero(observation["actual_exit"]):
                break
            reason = (observation["output"] or {}).get("reason", "ORIGINAL_PREFLIGHT_UNREADABLE")
            if observation["actual_exit"] != 75 or not reason.startswith("WAIT_"):
                refusal = receipts / "PREFLIGHT_REFUSED.json"
                if not refusal.exists():
                    self.save(refusal, observation)
                raise Preserve(reason + ":" + batch)
            waiting = receipts / "WAITING.json"
            if not waiting.exists():
                self.save(waiting, observation)
            left = stop - time.monotonic()
            if left <= 0:
                raise Pending(reason + ":" + batch)
            time.sleep(min(5, left))
        ready = receipts / "READY_PREFLIGHT.json"
        if ready.exists():
            need(read(ready)[1]["output"] == observation["output"], "UNSTAGED_PREFLIGHT_EVIDENCE_CHANGED:" + batch)
        else:
            self.save(ready, observation)
        need(not order.exists() and not stage.exists() and not attempt.exists(), "COMPETING_OWNER_PRESERVED:" + batch)
        stage_ref = self.observed_step(receipts, batch, "stage")
        contract = self.observed_step(receipts, batch, "verify-stage", stage_ref["sha256"])
        need(contract["stage"] == stage_ref and contract["buckets"] == list(BATCHES[batch]),
             "ORIGINAL_MANAGED_SIGNING_SCOPE_DRIFT:" + batch)
        start = now()
        signed = contract | {"issuer_chat": OWNER, "status": "RELEASED_FOR_THIS_SCOPE",
                            "start_at": start.isoformat(), "end_at": (start + timedelta(minutes=10)).isoformat()}
        signature = self.save(order, signed)
        self.observed_step(receipts, batch, "controller-preflight", stage_ref["sha256"], signature["sha256"])
        self.observed_step(receipts, batch, "dispatch", stage_ref["sha256"], signature["sha256"])
        result = self.finish_existing(batch, controls, receipts)
        return self.save(final, result), result

    def follow(self, wait_seconds):
        need(wait_seconds >= 0, "NONNEGATIVE_FOLLOW_TIMEOUT_REQUIRED")
        stop = time.monotonic() + wait_seconds
        self.board.mkdir(exist_ok=True)
        with (self.board / "watch.lock").open("a+b") as guard:
            fcntl.flock(guard.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = []
            upstream_anchor = None
            preceding = None
            for batch in BATCHES:
                ref, proof = self.one_batch(batch, stop)
                if upstream_anchor is None:
                    upstream_anchor = proof["upstream"]
                    preceding = upstream_anchor["fiscal126"]["same_inode_release"]
                need(proof["upstream"] == upstream_anchor and proof["previous_real_release"] == preceding,
                     "ORIGINAL_NINE_PRODUCERS_CHANGED_PRIORITY_CHAIN:" + batch)
                result.append({"batch": batch, "readback": ref, "actual_parent_wait": proof["actual_parent_wait"],
                               "same_inode_release": proof["same_inode_release"], "buckets": proof["buckets"]})
                preceding = proof["same_inode_release"]
            rows = [row for item in result for row in item["buckets"]]
            totals = {key: sum(row[key] for row in rows) for key in
                      ("keys", "natives", "prepared_body_reads", "fixed_numeric_or_state_checks")}
            need([row["bucket"] for row in rows] == [k for ids in BATCHES.values() for k in ids]
                 and totals == {"keys": 33170, "natives": 310, "prepared_body_reads": 99,
                                "fixed_numeric_or_state_checks": 620}, "EXACT_NINE_BUCKET_AND_KEY_UNION_REQUIRED")
            report = {"status": "ALL_FIVE_ORIGINAL_PRICE77_BATCHES_A_B_AND_RELEASES_VERIFIED",
                      "batches": result, "original_upstream": upstream_anchor,
                      "same_inode_release": preceding, "formal_written": False} | totals
            final = self.board / "FOLLOW_BATCHES_TERMINAL.json"
            if final.is_file():
                need(read(final)[1] == report, "EXISTING_FINAL_FOLLOWER_AGGREGATE_DRIFT")
            else:
                self.save(final, report)
            return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("preview")
    follow = sub.add_parser("follow")
    follow.add_argument("--wait-seconds", required=True, type=int)
    args = parser.parse_args()
    driver = OriginalBatches(HERE, MANAGED, PROJECT)
    if args.mode == "preview":
        answer, code = driver.preview()
    else:
        need(os.environ.get("CODEX_THREAD_ID") == OWNER and __debug__, "ONLY_ORIGINAL_COORDINATOR_MAY_START")
        try:
            answer, code = driver.follow(args.wait_seconds), 0
        except Pending as error:
            answer, code = {"status": "PENDING", "reason": str(error)}, 75
        except Preserve as error:
            answer, code = {"status": "PRIOR_EVIDENCE_PRESERVED", "reason": str(error)}, 2
        except (KeyError, OSError, TypeError, ValueError) as error:
            answer, code = {"status": "NATIVE_PROOF_OR_COORDINATION_ERROR_PRESERVED", "reason": str(error)}, 2
    print(json.dumps(answer, ensure_ascii=False, indent=2))
    raise SystemExit(code)
