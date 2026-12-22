"""Coordinator-only follower of the exact day01/month31 native and joint journal entries."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
ROOT = HERE.parents[5]
JOB = "day01-month31-after-fiscal128"
OWNER = "REF_REDACTED"
PAIR = ["other39-daily6.01.2024", "month61.31.2018"]
DECISION = "RUN_DAILY01_2024_AND_MONTH31_2018_AFTER_FISCAL128"
POST_DECISION = "POST_REAL_DAILY01_2024_MONTH31_2018_AFTER_FISCAL128"
TOTALS = {"MONTH61_formal_axis_current": [662, 19069210], "OTHER39_daily6_formal_axis_current": [904, 53960706]}
FISCAL_SCOPE = "fiscal162.202006.202007"
SLOT_MINUTES, NATIVE_WAIT = 25, 180
STAGEABLE = {"WAIT_FOR_COORDINATOR_STAGE_WITH_CURRENT_ORIGINAL_QUEUE",
             "WAIT_FOR_ORIGINAL_COORDINATOR_SCOPED_STAGE", "WAIT_FOR_MANAGED_PAIR_INPUTS"}
WAITABLE = {"WAIT_FOR_WAVE26_ACTUAL_AB_FORMAL128_AND_SAME_INODE_RELEASE", "FORMAL_SHARED_JOURNAL_BUSY",
            "SHARED_PRODUCTION_INODE_NOT_IDLE"}
SEALS = {
    "managed_pair_candidate/MANAGED_PAIR_RELEASE.json": "3e69d0184b20114aaf6c009781d7fe510fa4cf2df3992c665ea7a8d3c7891537",
    "adoption_candidate/ADOPTION_RELEASE.json": "fabf0742e3248210b2a2066a4d83ce8dd89e9e05c6c7970eced9c34b1ad87ef4",
}


class Pending(ValueError):
    pass


class Preserve(ValueError):
    pass


def require(ok, reason):
    if not ok:
        raise Preserve(reason)


def now():
    return datetime.now(timezone.utc)


def time_of(value):
    stamp = datetime.fromisoformat(value)
    require(stamp.utcoffset() is not None, "ORIGINAL_RECEIPT_TIMESTAMP_REQUIRES_TIMEZONE")
    return stamp


def zero(value):
    return type(value) is int and value == 0


def pin(path):
    require(path.is_absolute() and path.resolve() == path and path.is_file(), "ORIGINAL_PIN_REQUIRED:" + str(path))
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path, ref=None):
    if ref is not None:
        require(pin(path) == ref, "PRESERVE_CHANGED_ORIGINAL_RECEIPT:" + str(path))
    return json.loads(path.read_bytes())


def write(path, obj):
    data = obj if isinstance(obj, bytes) else (json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode()
    require(path.resolve() == path, "EXACT_RECEIPT_PATH_REQUIRED:" + str(path))
    with path.open("xb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())
    return pin(path)


def present(path):
    return os.path.lexists(path)


def last_object(*streams):
    # The original dispatcher and fiscal review can emit diagnostic text before JSON.
    for stream in streams:
        try:
            parsed = json.loads(stream)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
        for line in reversed(stream.splitlines()):
            if line.startswith("{"):
                try:
                    parsed = json.loads(line)
                    if isinstance(parsed, dict):
                        return parsed
                except json.JSONDecodeError:
                    pass
    return None


class Driver:
    def __init__(self, home, base, root, fiscal, seals):
        self.home, self.base, self.root, self.fiscal, self.seals = home, base, root, fiscal, seals
        self.managed = base / "managed_pair_candidate"
        self.adoption = base / "adoption_candidate"
        self.controller = self.managed / "controller.py"
        self.release = self.managed / "release.py"
        self.adopt = self.adoption / "adopt.py"
        self.job = self.managed / "controller_runs" / JOB
        self.board = home / "moderator_follow"
        self.grant = self.adoption / "MODERATOR_DAY01_MONTH31_ACTUAL_GRANT.json"

    def sealed(self):
        for file, digest in self.seals.items():
            path = self.base / file
            seal = pin(path)
            require(seal["sha256"] == digest, "SEALED_ORIGINAL_ENTRY_RELEASE_CHANGED:" + file)
            doc = read(path, seal)
            for ref in doc["sources"]:
                p = Path(ref["path"])
                require(p.is_relative_to(path.parent) and pin(p) == ref, "ORIGINAL_ENTRY_SOURCE_DRIFT:" + str(p))
            require(doc["entry"] in doc["sources"], "ORIGINAL_ENTRY_MISSING_RELEASE_PIN")

    def cmd(self, entry, *args):
        return [sys.executable, "-I", "-B", "-u", str(entry), *args]

    def run(self, argv, timeout=300):
        p = subprocess.run(argv, cwd=self.root, capture_output=True, text=True, check=False, timeout=timeout)
        return {"argv": argv, "actual_exit": p.returncode, "result": last_object(p.stdout, p.stderr),
                "stdout": p.stdout, "stderr": p.stderr, "at": now().isoformat()}

    def preview(self):
        self.sealed()
        result = self.run(self.cmd(self.controller, "preflight"))
        value = result["result"]
        require(isinstance(value, dict) and value["production_started"] is value["production_lock_opened"]
                is value["formal_write"] is False, "ORIGINAL_READONLY_GATE_RESPONSE_REQUIRED")
        return result

    def stage_intent(self):
        return self.board / "STAGE_INTENT.json"

    def record(self, name, argv, *, recover=None, timeout=300):
        intent, end = (self.board / f"{name}{suffix}.json" for suffix in ("_INTENT", ""))
        if end.is_file():
            require(intent.is_file(), "EXISTING_STEP_WITHOUT_OWNED_INTENT:" + name)
            status = read(end)
            require(status["argv"] == argv and status["intent"] == pin(intent), "PRESERVE_DIFFERENT_ORIGINAL_STEP:" + name)
            if not zero(status["actual_exit"]):
                reason = f"{name}: actual exit {status['actual_exit']}, preserved at {end}. "
                reason += (status["result"] or {}).get("reason", status["stderr"][-250:])
                if recover is not None:
                    try:
                        return recover()
                    except Pending as error:
                        raise Preserve(reason + ". " + str(error)) from error
                raise Preserve(reason)
            return status["result"]
        if present(intent):
            require(read(intent)["argv"] == argv, "EXISTING_UNKNOWN_STEP_ARGUMENTS_CHANGED:" + name)
            if recover is not None:
                return recover()
            raise Preserve("UNKNOWN_ACTUAL_OUTCOME_DO_NOT_REPEAT:" + name)
        planned = write(intent, {"argv": argv, "at": now().isoformat()})
        status = self.run(argv, timeout)
        write(end, status | {"intent": planned})
        if not zero(status["actual_exit"]):
            raise Preserve(f"{name}: actual exit {status['actual_exit']}, preserved at {end}. "
                           f"{(status['result'] or {}).get('reason', status['stderr'][-250:])}")
        require(isinstance(status["result"], dict), "ORIGINAL_SUCCESS_RESULT_MISSING:" + name)
        return status["result"]

    def untouched(self):
        paths = [self.managed / name for name in ("PAIR_INPUTS.json", "PREDECESSORS.json", "BOUND_QUEUE.json",
                 "QUEUE_SCAN.json", "LIVE_UNBOUND_QUEUE.json", "PAIR_ISSUED.json", "branches", "NATIVE_RESULT.json", "controller_runs")]
        paths += [self.grant, self.adoption / "FORMAL_POST.json", self.adoption / "FINAL_READBACK.json",
                  self.adoption / "post-001", self.adoption / "post-002"]
        require(not any(present(path) for path in paths), "EXTERNAL_OR_PREEXISTING_STAGE_JOB_GRANT_OR_FORMAL_PRESERVED")

    def wait_to_stage(self, deadline):
        while True:
            gate = self.preview()
            reason = gate["result"].get("reason")
            if (gate["actual_exit"] == 75 and reason in STAGEABLE):
                return gate
            require((gate["actual_exit"], reason) in ({(75, k) for k in WAITABLE} |
                    {(2, "SHARED_PRODUCTION_INODE_NOT_IDLE")}), "ORIGINAL_GATE_REFUSED_PRESERVE:" + str(reason))
            path = self.board / "FIRST_WAIT.json"
            if not path.is_file():
                write(path, gate)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise Pending(reason)
            time.sleep(min(5, remaining))

    def stage(self, stop):
        if not present(self.stage_intent()):
            self.untouched()
            self.wait_to_stage(stop)
            self.untouched()
        staged = self.record("STAGE", self.cmd(self.controller, "stage"), timeout=300)
        require(staged["status"] == "READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE" and staged["pair"] == PAIR
                and staged["stage"] is True and staged["issued"] is False and staged["formal_write"] is False,
                "WRONG_TYPED_ACTUAL_STAGE")
        fiscal = read(self.fiscal, staged["fiscal"])
        require(fiscal["status"] == "WAVE26_FISCAL128_READBACK" and fiscal["scope"] == FISCAL_SCOPE,
                "OLD_OR_FOREIGN_FORMAL_FISCAL_STAGE_REFUSED")
        return staged

    def cargs(self, stage):
        fiscal = stage["fiscal"]
        return ["--job", JOB, "--formal", fiscal["path"], "--formal-sha256", fiscal["sha256"],
                "--contract-sha256", stage["contract_sha256"], "--wait-seconds", str(NATIVE_WAIT)]

    def dispatch(self, stage):
        argv = self.cmd(self.controller, "dispatch", *self.cargs(stage))
        intent = self.board / "DISPATCH_INTENT.json"
        if present(intent):
            stamped = read(intent)
            require(stamped["argv"] == argv and stamped["stage"] == pin(self.board / "STAGE.json")
                    and stamped["job"] == str(self.job), "PRESERVE_UNKNOWN_OR_CHANGED_DISPATCH_INTENT")
            return None
        require(not present(self.managed / "controller_runs") and not present(self.job), "EXTERNAL_NATIVE_PARENT_PRESERVED")
        ref = write(intent, {"argv": argv, "at": now().isoformat(), "job": str(self.job),
                             "stage": pin(self.board / "STAGE.json")})
        with (self.board / "dispatch.stdout").open("xb") as outs, (self.board / "dispatch.stderr").open("xb") as errs:
            proc = subprocess.Popen(argv, cwd=self.root, stdout=outs, stderr=errs, start_new_session=True)
        write(self.board / "DISPATCH_LAUNCH.json", {"pid": proc.pid, "intent": ref, "at": now().isoformat()})
        return proc

    def real_request(self, stage):
        request = pin(self.job / "REQUEST.json")
        req = read(self.job / "REQUEST.json", request)
        launch = read(self.job / "LAUNCH.json")
        dispatcher = read(self.board / "DISPATCH_LAUNCH.json")
        require(dispatcher["intent"] == pin(self.board / "DISPATCH_INTENT.json")
                and launch["argv"] == self.cmd(self.controller, "parent", *self.cargs(stage))
                and launch["pid"] == req["pid"] and launch["dispatcher_pid"] == dispatcher["pid"]
                and req["contract_sha256"] == stage["contract_sha256"] and req["pair"] == PAIR,
                "ORIGINAL_ACTUAL_PARENT_REQUEST_OR_STAGE_CHANGED")
        return request, req

    def sign(self, stage, proc):
        need_by = time.monotonic() + NATIVE_WAIT
        while not ((self.job / "REQUEST.json").is_file() and (self.job / "LAUNCH.json").is_file()):
            if proc.poll() is not None:
                return
            if time.monotonic() >= need_by:
                raise Pending("ORIGINAL_LIVE_PARENT_REQUEST_UNOBSERVED_PRESERVE")
            time.sleep(.25)
        request, req = self.real_request(stage)
        request_expiry = time_of(req["at"]) + timedelta(seconds=NATIVE_WAIT)
        time_left = (request_expiry - now()).total_seconds()
        if proc.poll() is not None or time_left <= 2:
            return
        path, digest = self.job / "JOINT_SLOT.json", self.job / "JOINT_SLOT.sha256"
        require(not present(path) and not present(digest) and not present(self.board / "SLOT_INTENT.json"),
                "PREEXISTING_OR_UNKNOWN_SLOT_WRITE_PRESERVED")
        binding = self.record("SLOT_BINDING", self.cmd(self.controller, "slot-binding", *self.cargs(stage)),
                              timeout=min(60, time_left - 1))
        start = now()
        require(start < request_expiry and proc.poll() is None and start >= time_of(binding["wave26_handoff"]["fiscal128_closed_at"])
                and binding["issuer_chat"] == OWNER and binding["decision"] == DECISION and binding["pair"] == PAIR
                and binding["request"] == request and binding["controller_pid"] == req["pid"]
                and binding["controller_identity"] == req["identity"] and binding["fiscal_formal"] == stage["fiscal"]
                and binding["wave26_handoff"]["final"] == stage["fiscal"] and binding["wave26_handoff"]["counts"] == [128, 49305672]
                and binding["contract_sha256"] == stage["contract_sha256"], "ACTUAL_LIVE_JOINT_SLOT_BINDING_REFUSED")
        authorized = binding | {"start_at": start.isoformat(), "end_at": (start + timedelta(minutes=SLOT_MINUTES)).isoformat()}
        write(self.board / "SLOT_INTENT.json", {"binding": pin(self.board / "SLOT_BINDING.json"), "slot": authorized})
        signed = write(path, authorized)
        write(digest, (signed["sha256"] + "\n").encode())
        write(self.board / "SLOT_PUBLISHED.json", {"slot": signed, "marker": pin(digest)})

    def original_wait(self, stage, proc):
        wait_path = self.job / "WAIT.json"
        if proc is not None:
            try:
                finished = proc.wait(timeout=NATIVE_WAIT + SLOT_MINUTES * 60 + 120)
            except subprocess.TimeoutExpired as error:
                raise Pending("ACTUAL_DISPATCH_STILL_RUNNING_PRESERVE") from error
            write(self.board / "DISPATCH_WAIT.json", {"source": "ACTUAL_CHILD_WAIT", "pid": proc.pid,
                  "actual_exit": finished, "launch": pin(self.board / "DISPATCH_LAUNCH.json"),
                  "stdout": pin(self.board / "dispatch.stdout"), "stderr": pin(self.board / "dispatch.stderr")})
            require(wait_path.is_file(), f"DISPATCH_ACTUAL_EXIT_{finished}_WITHOUT_ORIGINAL_PARENT_WAIT_PRESERVE")
        if not wait_path.is_file():
            raise Pending("WAIT_FOR_EXISTING_OR_UNKNOWN_ORIGINAL_PAIR_PARENT_DO_NOT_REDISPATCH")
        wait = read(wait_path)
        require(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int, "ACTUAL_NATIVE_PARENT_WAIT_REQUIRED")
        require(zero(wait["native_exit"]), f"ACTUAL_PAIR_PARENT_EXIT_{wait['native_exit']}_PRESERVED:{wait_path}")
        if (self.board / "DISPATCH_WAIT.json").is_file():
            wrapped = read(self.board / "DISPATCH_WAIT.json")
            require(zero(wrapped["actual_exit"]) and wrapped["launch"] == pin(self.board / "DISPATCH_LAUNCH.json")
                    and wrapped["stdout"] == pin(self.board / "dispatch.stdout")
                    and wrapped["stderr"] == pin(self.board / "dispatch.stderr"), "DISPATCH_WRAPPER_DISAGREES_WITH_NATIVE_PARENT")
        signed = read(self.board / "SLOT_PUBLISHED.json")
        intention = read(self.board / "SLOT_INTENT.json")
        request, _ = self.real_request(stage)
        slot_file = self.job / "JOINT_SLOT.json"
        slot = read(slot_file, signed["slot"])
        marker = self.job / "JOINT_SLOT.sha256"
        require(signed["marker"] == pin(marker) and marker.read_text().strip() == signed["slot"]["sha256"]
                and intention["slot"] == slot and intention["binding"] == pin(self.board / "SLOT_BINDING.json")
                and slot["request"] == request and slot["fiscal_formal"] == stage["fiscal"]
                and wait["launch"] == pin(self.job / "LAUNCH.json"), "PRESERVE_UNKNOWN_OR_FOREIGN_SIGNED_NATIVE_PAIR")
        return pin(wait_path), wait["controller_result"]

    def readonly_recovery(self, argv, why):
        observation = self.run(argv)
        if not zero(observation["actual_exit"]) or observation["result"] is None:
            raise Pending(why + ":" + str((observation["result"] or {}).get("reason", observation["actual_exit"])))
        return observation["result"]

    def finish(self, stage, parent, result):
        release_cmd = self.cmd(self.release, "release", "--job", JOB)
        exact_terminal = self.cmd(self.release, "terminal-readback", "--job", JOB)
        released = self.record("RELEASE", release_cmd, timeout=330,
                               recover=lambda: self.readonly_recovery(exact_terminal, "EXISTING_RELEASE_OUTCOME_UNPROVED"))
        require(released["status"] == "ACTUAL_PAIR_DAY01_MONTH31_RELEASED" and released["pair"] == PAIR
                and released["actual_parent_wait"] == parent and released["original_result"] == result
                and released["formal_write"] is False, "ORIGINAL_NATIVE_TERMINAL_OR_RELEASE_MISMATCH")
        ref = released["same_inode_release"]
        close = read(self.job / "SAME_INODE_RELEASE.json", ref)
        require(close["acquired"] is close["closed"] is True and close["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
                and close["parent_actual_wait"] == parent and close["pair_result"] == result,
                "ORIGINAL_SAME_INODE_RELEASE_REQUIRED")
        request = read(self.job / "JOINT_SLOT.json")
        require(request["shared_lock"] == {k: close[k] for k in ("path", "device", "inode")},
                "PAIR_RELEASE_WRONG_PRODUCTION_INODE")
        plan_args = self.cmd(self.adopt, "plan", "--job", JOB)
        review = self.record("REVIEW", self.cmd(self.adopt, "review", "--job", JOB),
                             recover=lambda: {"status": "REPLAYED_EXISTING_INDEPENDENT_READBACK",
                               "evidence": self.readonly_recovery(plan_args, "EXISTING_REVIEW_OUTCOME_UNPROVED")["evidence"]})
        observed = review["evidence"]
        require(observed["parent_wait"] == parent and observed["pair"] == result and observed["same_inode_release"] == ref
                and observed["fiscal128"]["final"] == stage["fiscal"], "ORIGINAL_INDEPENDENT_REVIEW_WRONG_TERMINAL")
        plan = self.record("PLAN", plan_args)
        require(plan["issuer_chat"] == OWNER and plan["decision"] == POST_DECISION and plan["pair"] == PAIR
                and plan["evidence"] == observed and observed["projected_counts"] == TOTALS
                and plan["formal_output"] == str(self.adoption / "FORMAL_POST.json"),
                "WRONG_ORIGINAL_JOINT_FORMAL_PLAN")
        if self.grant.is_file():
            grant = read(self.grant)
            require(grant == plan and (self.board / "GRANT_INTENT.json").is_file()
                    and read(self.board / "GRANT_INTENT.json")["plan"] == pin(self.board / "PLAN.json"),
                    "EXTERNAL_OR_DIFFERENT_GRANT_PRESERVED")
            grant_ref = pin(self.grant)
        else:
            require(not present(self.board / "GRANT_INTENT.json"), "UNKNOWN_GRANT_WRITE_DO_NOT_REPEAT")
            write(self.board / "GRANT_INTENT.json", {"plan": pin(self.board / "PLAN.json"), "at": now().isoformat()})
            grant_ref = write(self.grant, plan)
        args = ["--job", JOB, "--grant", grant_ref["path"], "--grant-sha256", grant_ref["sha256"]]
        final_cmd = self.cmd(self.adopt, "final-readback", *args)
        self.record("POST", self.cmd(self.adopt, "post-once", *args),
                    recover=lambda: self.readonly_recovery(final_cmd, "EXISTING_FORMAL_POST_OUTCOME_UNPROVED"), timeout=420)
        checked = self.readonly_recovery(final_cmd, "ORIGINAL_FINAL_READBACK_PENDING")
        require(checked["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and checked["scope"] == PAIR
                and checked["native_wait"] == parent and checked["native_result"] == result and checked["same_inode_release"] == ref
                and checked["fiscal_final"] == stage["fiscal"] and checked["formal_grant"] == grant_ref
                and checked["counts"] == TOTALS and zero(checked["repeat_added"])
                and (checked["key_total_this_pair"], checked["sample_total_this_pair"]) == (96573, 1536),
                "ORIGINAL_FORMAL_READBACK_SCOPE_CHANGED")
        final_ref = pin(self.adoption / "FINAL_READBACK.json")
        require(read(self.adoption / "FINAL_READBACK.json", final_ref) == checked, "ORIGINAL_FORMAL_READBACK_FILE_CHANGED")
        return {"status": "PASSED_ORIGINAL_DAY01_MONTH31_NATIVE_AND_JOINT_FORMAL", "scope": PAIR, "job": JOB,
                "original_native_wait": parent, "original_result": result, "same_inode_release": ref,
                "original_formal": final_ref, "counts": TOTALS, "key_total": 96573, "fixed_samples": 1536}

    def follow(self, wait_seconds):
        require(os.environ.get("CODEX_THREAD_ID") == OWNER and __debug__, "ORIGINAL_COORDINATOR_CHAT_ONLY")
        self.sealed()
        require(wait_seconds >= 0, "NONNEGATIVE_WAIT_REQUIRED")
        self.board.mkdir(exist_ok=True)
        with (self.board / "private-watcher.lock").open("ab") as watcher:
            fcntl.flock(watcher.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            final = self.board / "FINAL_READBACK.json"
            if final.is_file():
                stored = read(final)
                require(stored["scope"] == PAIR and pin(self.adoption / "FINAL_READBACK.json") == stored["original_formal"]
                        and pin(self.job / "WAIT.json") == stored["original_native_wait"]
                        and pin(self.job / "RESULT.json") == stored["original_result"]
                        and pin(self.job / "SAME_INODE_RELEASE.json") == stored["same_inode_release"],
                        "ORIGINAL_FINAL_PROOF_CHANGED_ON_REENTRY")
                return stored
            stage = self.stage(time.monotonic() + wait_seconds)
            dispatcher = self.dispatch(stage)
            if dispatcher is not None:
                self.sign(stage, dispatcher)
            parent, result = self.original_wait(stage, dispatcher)
            answer = self.finish(stage, parent, result)
            write(final, answer)
            return answer


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    sub.add_parser("preview")
    follow = sub.add_parser("follow")
    follow.add_argument("--wait-seconds", required=True, type=int)
    args = cli.parse_args()
    driver = Driver(HERE, BASE, ROOT, BASE.parents[1] /
        "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json", SEALS)
    try:
        if args.action == "preview":
            observation = driver.preview()
            result, code = observation["result"], observation["actual_exit"]
        else:
            result, code = driver.follow(args.wait_seconds), 0
    except Pending as error:
        result, code = {"status": "PENDING_PRESERVE", "reason": str(error)}, 75
    except (Preserve, AssertionError, RuntimeError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
        result, code = {"status": "REFUSED_ORIGINAL_EVIDENCE_PRESERVED", "reason": str(error)}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
