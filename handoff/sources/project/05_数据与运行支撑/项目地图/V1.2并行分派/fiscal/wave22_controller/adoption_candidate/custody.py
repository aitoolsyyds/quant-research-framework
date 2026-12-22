"""Bind fiscal Wave22 adoption to one original attempt and the Wave32 formal handoff."""

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
FISCAL = HERE.parents[1]
LANES = FISCAL.parent
NATIVE = HERE.parent / "native_candidate"
WAVE32 = LANES / "monthly/wave32_candidate"
JOB = "moderator-after-technical196163-196419"
CONTROLLER = "REF_REDACTED"
SCOPE = "fiscal162.201910.201911"
PREVIOUS = "fiscal162.201908.201909"
PERIOD_KEYS = {"201910": 389_934, "201911": 389_934}
SAMPLES = 5_832
BEFORE, AFTER = (118, 45_401_796), (120, 46_181_664)
MINUTES = {"daily": ("other39-daily6.63.2023", 65_790, 72), "month": ("month61.36.2017", 27_084, 1_464)}
COUNTS = {"MONTH61_formal_axis_current": [660, 19_017_543],
          "OTHER39_daily6_formal_axis_current": [902, 53_831_898]}
WAVE32_PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"
TERMINAL_PASS = "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK"
RELEASE_SOURCE = "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"


class Pending(ValueError):
    pass


def need(condition, label):
    if not condition:
        raise ValueError(label)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    need(path.is_absolute() and path.resolve() == path, "NONCANONICAL_RECEIPT_PATH")
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def exact(path, ref):
    need(isinstance(ref, dict) and ref.get("path") == str(path), "RECEIPT_ROLE_PATH_MISMATCH:" + path.name)
    need(pin(path) == ref, "RECEIPT_HASH_MISMATCH:" + path.name)
    body = read(path)
    need(pin(path) == ref, "RECEIPT_CHANGED_WHILE_READING:" + path.name)
    return body


def found(path):
    if not path.is_file():
        raise Pending("WAIT_FOR_ORIGINAL_RECEIPT:" + str(path))
    return pin(path)


def zero(value):
    return type(value) is int and value == 0


def clock(value):
    moment = datetime.fromisoformat(value)
    need(moment.utcoffset() is not None, "TIMEZONE_REQUIRED_IN_RECEIPT")
    return moment


def release(row, lock, wait_ref, verification_ref, wait_at, *, pair=False):
    wait_key, verify_key = ("parent_actual_wait", "pair_result") if pair else (
        "native_parent_wait", "production_verification")
    need(set(lock) == {"path", "device", "inode"}
         and type(lock["device"]) is int and type(lock["inode"]) is int and lock["inode"] > 0
         and all(row[key] == value for key, value in lock.items())
         and row["source"] == RELEASE_SOURCE and row["acquired"] is row["closed"] is True
         and row[wait_key] == wait_ref and row[verify_key] == verification_ref
         and clock(wait_at) <= clock(row["acquired_at"]) <= clock(row["closed_at"]),
         "SAME_PRODUCTION_INODE_RELEASE_REQUIRED")
    return row["closed_at"]


@dataclass(frozen=True)
class Scope:
    attempt: Path
    wave32: Path = WAVE32
    previous: Path = FISCAL / "wave21/controller_candidate"

    @property
    def board(self):
        return self.attempt / "controller_launch"

    @property
    def run(self):
        return self.attempt / "run-001"

    @property
    def follow(self):
        return self.wave32 / "moderator_follow_candidate" / JOB

    @property
    def pair(self):
        return self.wave32 / "controller_runs" / JOB

    @property
    def formal(self):
        return self.wave32 / "accepted_native_pair/FORMAL_POST.json"


def wave32_chain(scope):
    final_path = scope.follow / "FINAL_READBACK.json"
    final_ref = found(final_path)
    final = exact(final_path, final_ref)
    formal_ref = final["formal_post"]
    formal = exact(scope.formal, formal_ref)
    events = formal["events"]
    need(final["status"] == formal["status"] == WAVE32_PASS and final["job"] == JOB
         and zero(final["repeat_added"]) and zero(formal["repeat_added"]) and formal["formal_write"] is True
         and formal["counts"] == COUNTS
         and [(row["event"], row["slots"]) for row in events] == [
             ("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", [MINUTES["month"][0]]),
             ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", [MINUTES["daily"][0]])]
         and all(row["effects"] is False for row in events), "WAVE32_TWO_FORMAL_EVENTS_REQUIRED")
    wait_ref, result_ref, release_ref = (formal[key] for key in ("parent_actual_wait", "pair", "same_inode_release"))
    wait = exact(scope.pair / "WAIT.json", wait_ref)
    result = exact(scope.pair / "RESULT.json", result_ref)
    closed = exact(scope.pair / "SAME_INODE_RELEASE.json", release_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and wait["controller_result"] == result_ref and result["status"] == "PASS_PAIR"
         and result["production"] is True and result["shared_fd_closed"] is True
         and result["formal_write"] is False, "WAVE32_ACTUAL_SUCCESSFUL_PARENT_REQUIRED")
    lock = {key: closed[key] for key in ("path", "device", "inode")}
    closed_at = release(closed, lock, wait_ref, result_ref, wait["at"], pair=True)
    need(clock(closed_at) <= clock(events[0]["at"]) <= clock(events[1]["at"]),
         "WAVE32_FORMAL_EVENTS_MUST_FOLLOW_RELEASE")
    plan_path = scope.follow / "FORMAL_PLAN.json"
    grant_path = scope.wave32 / "admission/MODERATOR_WAVE32_ACTUAL_PAIR_GRANT.json"
    plan_ref = found(plan_path)
    plan = exact(plan_path, plan_ref)
    need(read(grant_path) == plan and plan["issuer_chat"] == CONTROLLER
         and plan["decision"] == "POST_WAVE32_ACTUAL_DAILY63_2023_AND_MONTH36_2017_TOGETHER"
         and plan["formal_output"] == str(scope.formal) and len(plan["books"]) == 3
         and plan["books"] == plan["evidence"]["formal_three_books_before"]
         and plan["evidence"]["same_inode_release"] == release_ref
         and plan["evidence"]["parent_wait"] == wait_ref and plan["evidence"]["pair"] == result_ref,
         "WAVE32_ORIGINAL_COORDINATOR_FORMAL_PLAN_REQUIRED")
    post_wait_path = scope.follow / "POST_WAIT.json"
    post_ref = found(post_wait_path)
    post = exact(post_wait_path, post_ref)
    post_launch = exact(scope.follow / "POST_LAUNCH.json", post["launch"])
    intent = exact(scope.follow / "POST_INTENT.json", post_launch["intent"])
    need(post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["native_exit"])
         and post["pid"] == post_launch["pid"] and intent["grant"] == pin(grant_path)
         and clock(closed_at) <= clock(intent["at"]) <= clock(post_launch["at"]) <= clock(post["at"])
         and clock(intent["at"]) <= clock(events[0]["at"]) <= clock(events[1]["at"]) <= clock(post["at"]),
         "WAVE32_ACTUAL_FORMAL_PARENT_EXIT_REQUIRED")
    return {"wave32_final": final_ref, "wave32_formal": formal_ref, "wave32_parent_wait": wait_ref,
            "wave32_same_inode_release": release_ref, "pair": result_ref, "lock": lock,
            "closed_at": closed_at, "formal_at": post["at"],
            "wave32_formal_plan": plan_ref, "wave32_formal_wait": post_ref}


def prior_fiscal(scope, baseline, lock):
    old_formal = scope.previous / "FORMAL_ACCEPTANCE.json"
    old_terminal = scope.previous / "NATIVE_TERMINAL_READBACK.json"
    old_home = scope.previous / "production_candidate_resume_002"
    old_wait = old_home / "controller_launch/WAIT.json"
    old_release = old_home / "controller_launch/SAME_INODE_RELEASE.json"
    formal = exact(old_formal, baseline["prior_formal_receipt"])
    terminal = exact(old_terminal, baseline["prior_terminal_readback"])
    wait = exact(old_wait, terminal["parent_actual_wait"])
    proof = exact(old_home / "VERIFICATION.json", terminal["production_verification"])
    prior_release = exact(old_release, baseline["prior_same_lock_release"])
    need(formal["status"] == "PASS_FISCAL_201908_201909_OFFICIAL"
         and formal["scope"] == terminal["scope"] == proof["scope"] == PREVIOUS
         and (formal["official_months"], formal["official_keys"]) == BEFORE
         and zero(formal["repeat_added"]) and formal["added"] == [PREVIOUS]
         and formal["actual_native_terminal"] == baseline["prior_terminal_readback"]
         and terminal["release"] == baseline["prior_same_lock_release"]
         and terminal["published_under_same_inode"] == lock == proof["shared_lock"]
         and terminal["keys"] == 778_248 and terminal["fixed_samples"] == SAMPLES
         and zero(terminal["parent_exit_code"]) and zero(wait["native_exit"]) and wait["source"] == "ACTUAL_PARENT_WAIT"
         and zero(proof["prespecified_differences"])
         and terminal["native"] == proof["native"] and set(terminal["native"]) == {"compute", "check"}
         and all(zero(row["exit_code"]) for row in terminal["native"].values()),
         "FISCAL118_ORIGINAL_FORMAL_AND_NATIVE_REQUIRED")
    return release(prior_release, lock, terminal["parent_actual_wait"], terminal["production_verification"], wait["at"])


def native_chain(scope):
    """Files only. This check precedes imports and every path into the formal ledger."""
    wait_path = scope.board / "WAIT.json"
    wait_ref = found(wait_path)
    wait = exact(wait_path, wait_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == SCOPE and zero(wait["native_exit"]),
         "WAVE22_ACTUAL_PARENT_FAILED_PRESERVE_ATTEMPT")
    phase_wait = {}
    for phase in ("compute", "check"):
        path = scope.run / f"{phase}.exit.json"
        row = exact(path, found(path))
        need(row["source"] == "OWN_SUBPROCESS_WAIT" and zero(row["exit_code"]),
             "WAVE22_ACTUAL_" + phase.upper() + "_FAILED_PRESERVE_ATTEMPT")
        phase_wait[phase] = (row, pin(path))

    release_path = scope.board / "SAME_INODE_RELEASE.json"
    release_ref = found(release_path)
    closed = exact(release_path, release_ref)
    readback_path = scope.board / "NATIVE_TERMINAL_READBACK.json"
    native_ref = found(readback_path)
    verification_path = scope.attempt / "VERIFICATION.json"
    proof_ref = found(verification_path)
    proof = exact(verification_path, proof_ref)
    launch = exact(scope.board / "LAUNCH.json", wait["launch"])
    staging = scope.attempt / "STAGING.json"
    stage = exact(staging, launch["staged"])
    order = exact(scope.attempt / "CONTROLLER_ORDER.json", launch["order"])
    admission_path = scope.run / "admission.json"
    admission = exact(admission_path, found(admission_path))
    lock, baseline, prior = stage["shared_lock"], stage["baseline"], stage["predecessors"]
    closed_at = release(closed, lock, wait_ref, proof_ref, wait["at"])
    wave32 = wave32_chain(scope)
    for key in ("wave32_final", "wave32_formal", "wave32_parent_wait", "wave32_same_inode_release",
                "wave32_formal_wait", "wave32_formal_plan"):
        need(prior[key] == wave32[key], "WAVE32_PREDECESSOR_RECEIPT_DRIFT:" + key)
    prior_closed = prior_fiscal(scope, baseline, lock)
    need(prior["original_inode"] == wave32["lock"] == lock == order["shared_lock"] == proof["shared_lock"]
         and prior["cross_release_at"] == wave32["formal_at"]
         and clock(prior_closed) <= clock(wave32["closed_at"]) <= clock(wave32["formal_at"])
         <= clock(launch["at"]) <= clock(admission["at"]) <= clock(wait["at"]) <= clock(closed_at)
         and lock["device"] == admission["lock_device"] and lock["inode"] == admission["lock_inode"],
         "WAVE22_WAVE32_FISCAL118_CUSTODY_OR_SEQUENCE")
    need(stage["scope"] == launch["scope"] == proof["scope"] == SCOPE
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"] == admission["pid"]
         and launch["identity"] == admission["parent_identity"]
         and launch["staged"] == proof["staged"] == admission["staged"]
         and launch["order"] == admission["predecessors"]["controller_order_receipt"]
         and stage["predecessors"] == admission["predecessors"]["queue_predecessors"]
         and proof["at"] and clock(proof["at"]) <= clock(wait["at"]),
         "WAVE22_ORIGINAL_PARENT_ADMISSION_BINDING")
    need((baseline["official_months"], baseline["official_keys"]) == BEFORE
         and stage["periods"] == list(PERIOD_KEYS) and stage["expected_keys"] == proof["keys"] == sum(PERIOD_KEYS.values())
         and stage["expected_samples"] == proof["prespecified_samples"] == SAMPLES
         and zero(proof["prespecified_differences"])
         and proof["verification_published_under_shared_flock"] is True
         and {p: row["keys"] for p, row in stage["calendar"].items()} == PERIOD_KEYS
         and {p: row["keys"] for p, row in proof["structure"].items()} == PERIOD_KEYS
         and set(proof["independent_month_reports"]) == set(PERIOD_KEYS)
         and all(row["independent_cases"] == 2916 and zero(row["difference_count"])
                 for row in proof["independent_month_reports"].values()), "WAVE22_FROZEN_MONTHS_OR_SAMPLES_MISMATCH")
    need(set(proof["native"]) == set(phase_wait), "WAVE22_EXACTLY_TWO_ORIGINAL_PHASE_WAITS")
    for phase, (row, ref) in phase_wait.items():
        terminal = proof["native"][phase]
        need(zero(terminal["exit_code"]) and terminal["wait"] == ref and terminal["ppid"] == wait["pid"]
             and terminal["pid"] == row["pid"] and terminal["exited"] == row["at"],
             "WAVE22_PHASE_WAIT_OR_PARENT_MISMATCH:" + phase)
        exact(scope.run / f"{phase}.launch.json", terminal["launch"])
        exact(scope.run / f"{phase}.identity.json", terminal["identity"])
    need(len({wait["pid"], *(row["pid"] for row in proof["native"].values())}) == 3
         and clock(admission["at"]) <= clock(proof["native"]["compute"]["started"])
         <= clock(proof["native"]["compute"]["exited"]) <= clock(proof["native"]["check"]["started"])
         <= clock(proof["native"]["check"]["exited"]) <= clock(proof["at"]), "WAVE22_A_BEFORE_B_BEFORE_PUBLICATION")
    observed = exact(readback_path, native_ref)
    # The native readback itself is reexecuted by the adoption engine.
    need(observed["status"] == TERMINAL_PASS and observed["scope"] == SCOPE
         and observed["release"] == release_ref and observed["production_verification"] == proof_ref
         and observed["parent_actual_wait"] == wait_ref and zero(observed["parent_exit_code"])
         and observed["native"] == proof["native"]
         and observed["published_under_same_inode"] == lock
         and observed["keys"] == sum(PERIOD_KEYS.values()) and observed["fixed_samples"] == SAMPLES,
         "WAVE22_ORIGINAL_NATIVE_READBACK_DRIFT")
    return {"wait": wait_ref, "release": release_ref, "verification": proof_ref,
            "native_readback": native_ref, "wave32": wave32}
