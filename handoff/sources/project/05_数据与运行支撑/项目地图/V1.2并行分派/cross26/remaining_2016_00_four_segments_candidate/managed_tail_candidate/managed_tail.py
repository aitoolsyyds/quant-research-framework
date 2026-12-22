"""Private candidate for one coordinator-owned serial continuation of Cross26 2016/00."""
from functools import partial
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
WHOLE = HERE.parents[1] / "whole_2016_00_adoption_candidate"
sys.path.insert(0, str(WHOLE))
import adopt as A
import custody as C
from managed_collect import OLD_PRICE, SOURCE, SOURCE_SHA, W24, W33

TECH = C.LANES / "technical/history_throughput_reuse/198060_cold_resume_candidate"
BOARD = TECH / "moderator_follow"
TECH_READBACK = BOARD / "READBACK.json"
TECH_FOLLOW = TECH / "follow_after_price77.py"
TECH_SHA = "e85fd70f9845736edbfe2dbf439bb14f57512adb5748b8bc9ca42be8404e0650"
BRIDGE = C.GOAL / "cross26_2013_2023_segmented_production_queue_v1/bridge.py"
BRIDGE_SHA = "7aff2e499a65ab5aca10281a5926d0d3845ee51ffdac6b3a2efd4d4bf5437031"
LOCK = C.LOCK
ENTRY = Path(__file__).resolve()
DECISION = "RUN_EXACT_CROSS26_2016_00_SERIAL_4_TAIL_SEGMENTS"
need = C.need


class Pending(ValueError):
    pass


def lock_identity():
    st = LOCK.stat()
    need(LOCK.resolve() == LOCK and LOCK.is_file() and st.st_nlink == 1, "EXACT_PRODUCTION_LOCK_PATH_REQUIRED")
    return {"path": str(LOCK), "device": st.st_dev, "inode": st.st_ino}


def observe_idle(expected):
    need(lock_identity() == expected, "PRODUCTION_INODE_CHANGED")
    got = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, text=True, timeout=5)
    if got.returncode == 0 and any(line.startswith("p") for line in got.stdout.splitlines()):
        raise Pending("WAIT_NO_OTHER_PRODUCTION_LOCK_HOLDER")
    need(got.returncode == 1 and not got.stdout and not got.stderr and lock_identity() == expected,
         "UNVERIFIED_PRODUCTION_LOCK_HOLDER_OR_INODE")
    return {"source": "LSOF_NO_OPENERS_AND_STAT", **expected, "at": A.L.now()}


def technical_proof(expected):
    if not TECH_READBACK.is_file():
        raise Pending("WAIT_FOR_198060_ORIGINAL_PARENT_AB_AND_READBACK")
    ref = C.pin(TECH_READBACK)
    saved = C.read(ref, TECH_READBACK)
    wait_ref = saved["parent_wait"]
    wait = C.read(wait_ref, BOARD / "WAIT.json")
    launch_ref = wait["launch"]
    launch = C.read(launch_ref, BOARD / "LAUNCH.json")
    previous = {key: sys.modules.pop(key, None) for key in ("managed", "recover", "follow_after_price77")}
    sys.path.insert(0, str(TECH))
    try:
        original = C.load(TECH_FOLLOW, TECH_SHA, "_original_198060_independent_readback")
        freshly_read = original.terminal(wait_ref, launch_ref)
    finally:
        sys.path.remove(str(TECH))
        for key, mod in previous.items():
            sys.modules.pop(key, None)
            if mod is not None:
                sys.modules[key] = mod
    native = C.read(saved["receipt"], TECH / "attempt-001/RESULT.json")
    predecessor = saved["predecessor"]
    intent = C.read(predecessor["intent"], C.PRICE_FORMAL.with_name("INTENT.json"))
    w24 = C.read(C.pin(W24), W24)
    w33_ref = C.pin(W33)
    w33 = C.read(w33_ref, W33)
    old = C.read(intent["proof"]["old_release"], OLD_PRICE)
    fresh = C.price_release(predecessor["physical_release"], intent["proof"])
    price = C.price_formal({"price77_formal": predecessor["final"], "wave33_formal": w33_ref,
                            "last_price77_release": predecessor["physical_release"],
                            "price77_05_06": intent["proof"]["old_release"], "at": launch["at"]}, expected)
    need({k: v for k, v in saved.items() if k != "at"} == {k: v for k, v in freshly_read.items() if k != "at"}
         and saved["status"] == "198060_ACTUAL_COLD_CONTINUATION_INDEPENDENT_READBACK"
         and native["scope"] == "tech265.44.2010/198060"
         and native["descriptor_closed"] is True and native["shared_lock"] == predecessor["lock"] == expected
         and w24["status"] == "WAVE24_FISCAL124_READBACK" and w33["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and old["acquired"] is old["closed"] is fresh["acquired"] is fresh["closed"] is True
         and pin_stream(wait, "stdout") and pin_stream(wait, "stderr"),
         "ACTUAL_198060_AND_PRICE77_PREDECESSOR_CHAIN_REQUIRED")
    C.ordered(w24["at"], w33["at"], old["closed_at"], fresh["closed_at"], price["at"],
              launch["at"], wait["at"], saved["at"])
    return {"readback": ref, "parent_wait": wait_ref, "original_phases": native["native_phases"],
            "exclusive_descriptor_closed": True, "lock": expected, "price77_formal": predecessor["final"],
            "closed_by": saved["at"]}


def pin_stream(wait, label):
    ref = wait[label]
    return ref == C.pin(BOARD / f"native.{label}")


def owns(attempt_name, segment):
    need(attempt_name in ("attempt-001", "attempt-002") and segment in C.PLANNED, "EXACT_SCOPED_SEGMENT_OWNER")
    root = C.OWNED_OUTPUTS / f"cross26_2016_00_offsets{segment}_run_{attempt_name[-3:]}"
    need(root.resolve() == root, "OWNER_ALIAS_REFUSED")
    return root


def actual_job(orig, frozen_queue, frozen_job, completion, required_home=None):
    path = Path(completion["path"])
    home = path.parent
    need(path.name == "COMPLETED.json" and (required_home is None or home == required_home),
         "EXACT_SEGMENT_COMPLETED_RECEIPT_PATH")
    done = C.read(completion, home / "COMPLETED.json")
    group = done["validated_group"]
    proof = C.read(group["proof"])
    plan_ref = C.read(proof["segment_execution_binding"])["segment_plan"]
    job = frozen_job | {"directory": str(home), "plan": plan_ref}
    checked = orig.validated_job(frozen_queue, job, group)
    a, b = C.read(checked["exit"]), C.read(group["check_exit"])
    C.true_native(C.read(checked["launch"]), a)
    C.true_native(C.read(group["check_launch"]), b)
    partial = C.read(checked["partial_check"], home / "validation_output/PARTIAL_CHECK.json")
    frozen, actual = C.read(frozen_job["plan"]), C.read(plan_ref, home / "PLAN.json")
    need(done["status"] == "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE"
         and checked["kind"] == "NEW_NATIVE_SEGMENT" and checked["formal_credit"] == 0
         and all(frozen[key] == actual[key] for key in C.BLOG + ("offsets", "selected_endpoint_dates",
                                                                "prespecified_sample_keys", "expected_keys"))
         and partial["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
         and partial["complete"] is False and partial["differences"] == 0
         and partial["selected_days"] == frozen["selected_endpoint_dates"]
         and partial["states"] == {"HELD": frozen_job["expected_keys"]}
         and all(C.pin(Path(ref["path"])) == ref for ref in checked["pairs"]), "ORIGINAL_SEGMENT_AB_OR_BYTES_DRIFTED")
    return job


def control_argv(attempt, slot_ref):
    return [str(C.NATIVE), "-B", str(ENTRY), "native-child", attempt.name, slot_ref["sha256"]]


def checked_parent(attempt):
    wait_ref = C.pin(attempt / "WAIT.json")
    wait = C.read(wait_ref)
    launch = C.read(wait["launch"], attempt / "LAUNCH.json")
    slot = C.read(launch["slot"], HERE / f"SLOT-{attempt.name}.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["scope"] == wait["scope"] == slot["scope"] == C.SCOPE and attempt.name == slot["attempt"]
         and launch["argv"] == control_argv(attempt, launch["slot"])
         and wait["pid"] == launch["pid"] and type(wait["native_exit"]) is int
         and launch["identity"][0] == wait["pid"] and A.process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == C.pin(attempt / "native.stdout") and wait["stderr"] == C.pin(attempt / "native.stderr"),
         "EXACT_ACTUAL_TAIL_PARENT_REQUIRED")
    C.ordered(launch["at"], wait["at"])
    return wait_ref, wait, launch


def resumed_prefix(orig, queue):
    first = HERE / "attempt-001"
    ref, terminal, launch = checked_parent(first)
    need(terminal["native_exit"] != 0 and not (first / "RESULT.json").exists(),
         "ACTUAL_FAILED_FIRST_PARENT_REQUIRED_FOR_NEW_OWNER")
    found = []
    saw_gap = False
    for segment, frozen in zip(C.PLANNED, queue["jobs"][12:], strict=True):
        home = owns("attempt-001", segment)
        p = home / "COMPLETED.json"
        if not p.is_file():
            saw_gap = True
            continue
        need(not saw_gap, "PRIOR_ATTEMPT_COMPLETIONS_OUT_OF_SEQUENCE_PRESERVED")
        phase_home = first / "native" / (C.SCOPE + ".segment." + segment)
        complete = C.pin(p)
        item = C.read(complete)["validated_group"]
        proof = C.read(item["proof"])
        need(Path(item["check_exit"]["path"]) == phase_home / "check.exit.json"
             and Path(proof["exit"]["path"]) == phase_home / "compute.exit.json",
             "INHERITED_COMPLETION_MUST_BE_FROM_ACTUAL_PRIOR_ATTEMPT")
        actual_job(orig, queue, frozen, complete, home)
        found.append({"segment": segment, "completion": complete})
    return found, {"parent_wait": ref, "parent_exit": terminal["native_exit"], "previous_slot": launch["slot"]}


def stage(attempt_name, *, allow_running=False):
    need(attempt_name in ("attempt-001", "attempt-002"), "EXACT_OWNED_TAIL_ATTEMPT")
    pre, qref, queue, plans = C.archive()
    orig = C.original()
    prefix = pre["retained_physical"]["jobs"]
    C.check_segments(queue, plans, prefix)
    prior = pre["previous_actual_wave16"]["identity"]
    previous = technical_proof(prior)
    fresh = HERE / attempt_name
    retained, recovery = ([], None) if attempt_name == "attempt-001" else resumed_prefix(orig, queue)
    if attempt_name == "attempt-001":
        need(not (HERE / "attempt-002").exists(), "PRESERVE_EXISTING_RETRY")
    proposed = {segment: str(owns(attempt_name, segment)) for segment in C.PLANNED[len(retained):]}
    need(allow_running or (not fresh.exists() and all(not Path(path).exists() for path in proposed.values())),
         "PRESERVE_OWNED_ATTEMPT_OR_OUTPUTS")
    floor = (8 << 30) + (256 << 20)
    need(shutil.disk_usage(C.OWNED_OUTPUTS).free >= floor, "ORIGINAL_CROSS26_DISK_FLOOR")
    return {"scope": C.SCOPE, "attempt": attempt_name, "decision": DECISION, "issuer_chat": C.COORDINATOR,
            "entry": C.pin(ENTRY), "frozen_queue": qref, "original_preflight": C.pin(C.PRECHECK, C.PRECHECK_SHA),
            "original_supervisor": C.pin(SOURCE, SOURCE_SHA), "predecessor": previous,
            "known_initial_12": [{"segment": row["segment"], "completion": row["completion"]} for row in prefix],
            "inherited_completed_tail": retained, "recovery": recovery, "proposed_output_owners": proposed,
            "all_tail_segments": list(C.PLANNED), "rss_bytes_each": 1 << 30, "threads_each": 2,
            "formal_credit": 0}


def checked_slot(name, digest, *, running=False):
    A.coordinator()
    slot_ref = C.pin(HERE / f"SLOT-{name}.json", digest)
    value = C.read(slot_ref)
    template = stage(name, allow_running=running)
    open_time, close_time = map(C.clock, (value["start_at"], value["end_at"]))
    now = C.clock(A.L.now())
    need(value == template | {"start_at": value["start_at"], "end_at": value["end_at"]}
         and C.clock(template["predecessor"]["closed_by"]) <= open_time <= now < close_time,
         "EXACT_AUTHORIZED_TAIL_STAGE_AND_WINDOW_REQUIRED")
    return slot_ref, value, close_time


class Serial:
    """Guard the original supervisor so a new A has exactly one following B before any other segment."""

    def __init__(self, native, deadline, expected):
        self.native, self.deadline, self.expected = native, deadline, expected
        self.completed_phases = []
        self.EXACT_ARGV = None

    def phase(self, task, role):
        n = len(self.completed_phases)
        need(n < len(self.expected) and (task, role) == self.expected[n][:2]
             and self.EXACT_ARGV == self.expected[n][2]()
             and C.clock(A.L.now()) < self.deadline, "EXACT_SERIAL_ORIGINAL_PHASE_ARGV_AND_WINDOW_REQUIRED")
        self.native.EXACT_ARGV = self.EXACT_ARGV
        self.native.phase(task, role)
        self.completed_phases.append((task, role))


def plain_supervisor(orig, attempt, lease):
    C.pin(SOURCE, SOURCE_SHA)
    factory = orig.reuse(orig.supervisor_factory, {"H": attempt})
    native = factory(SOURCE)
    native.subprocess = SimpleNamespace(**vars(subprocess))
    native.subprocess.Popen = partial(subprocess.Popen, pass_fds=(lease.fileno(),))
    for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                 "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS"):
        os.environ[name] = "2"
    return native


def bind_owner(frozen, out):
    plan = C.read(frozen["plan"])
    out.mkdir()
    inv = plan["execution_invocation"]
    new = [str(out / "PLAN_REF.json"), str(out / "output")]
    inv["plan_ref_file"], inv["target"] = new
    for key in ("expected_segment_argv", "expected_runtime_argv"):
        inv[key][-2:] = new
    ref = A.save(out / "PLAN.json", plan)
    A.save(out / "PLAN_REF.json", ref)
    return frozen | {"directory": str(out), "plan": ref}


def publish_completion(path, body):
    fd, name = tempfile.mkstemp(prefix=".completion-", dir=path.parent)
    staging = Path(name)
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(A.L.wire(body))
            file.flush()
            os.fsync(file.fileno())
        os.link(staging, path)
        A.L.sync_dir(path.parent)
    finally:
        staging.unlink()
    return C.pin(path)


def production_steps(attempt, slot, deadline, lease):
    orig = C.original()
    bridge = C.load(BRIDGE, BRIDGE_SHA, "_original_2016_bucket_scope_mapper")
    _, _, queue, _ = C.archive()
    all_rows = slot["known_initial_12"] + slot["inherited_completed_tail"]
    jobs = [actual_job(orig, queue, frozen, accepted["completion"])
            for frozen, accepted in zip(queue["jobs"][:len(all_rows)], all_rows, strict=True)]
    tail = list(slot["inherited_completed_tail"])
    from receipts import program_contract
    for frozen in queue["jobs"][len(all_rows):]:
        need(C.clock(A.L.now()) < deadline, "SLOT_EXPIRED_BEFORE_CLAIMING_NEXT_OWNER")
        segment = frozen["id"]
        home = Path(slot["proposed_output_owners"][segment])
        job = bind_owner(frozen, home)
        jobs.append(job)
        task = C.SCOPE + ".segment." + segment
        native = plain_supervisor(orig, attempt, lease)
        expected = [(task, "compute", lambda: orig.segment_invocation(C.read(job["plan"]), job["plan"])),
                    (task, "check", lambda: program_contract(C.read(C.pin(home / "VALIDATION_PLAN.json")),
                                                              C.pin(home / "VALIDATION_PLAN.json")))]
        guarded = Serial(native, deadline, expected)
        child_queue = queue | {"jobs": jobs}
        newq = A.save(attempt / f"QUEUE_{segment}.json", child_queue)

        def save_one(path, body):
            need(path == home / "COMPLETED.json" and not path.exists(), "ONLY_ONE_NEW_DURABLE_COMPLETION_ALLOWED")
            # Verify the A/B state receipt before the immutable completion is visible to the next iteration.
            item = body["validated_group"]
            checked = orig.validated_job(queue, job, item)
            proof = C.read(checked["partial_check"])
            need(proof["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
                 and proof["complete"] is False and proof["differences"] == 0
                 and proof["states"] == {"HELD": frozen["expected_keys"]}, "ORIGINAL_B_UNEXPECTED_SCOPE_OR_STATE")
            return publish_completion(path, body)

        original = orig.reuse(orig.run_segments, {"H": attempt, "save": save_one,
                                                  "original": SimpleNamespace(job=bridge.job)})
        returned = original({"scope": C.SCOPE, "scope_queue": newq,
                             "allowed_segments": [r["id"] for r in jobs]}, guarded)
        need(guarded.completed_phases == [(task, "compute"), (task, "check")]
             and len(returned["validated_groups"]) == len(jobs), "ORIGINAL_NATIVE_SERIAL_PHASE_COMPLETENESS")
        completion = C.pin(home / "COMPLETED.json")
        actual_job(orig, queue, frozen, completion, home)
        tail.append({"segment": segment, "completion": completion})
    need(tuple(row["segment"] for row in tail) == C.PLANNED, "EXACT_FOUR_REAL_TAIL_COMPLETIONS_REQUIRED")
    _, _, files, offsets, keys, samples = C.check_segments(queue, [C.read(j["plan"]) for j in queue["jobs"]],
                                          slot["known_initial_12"] + tail)
    need((keys, samples, offsets, len(files)) == (C.KEYS, C.SAMPLES, C.OFFSETS, 64), "ORIGINAL_FROZEN_WHOLE_UNION_DRIFT")
    return {"scope": C.SCOPE, "queue": slot["frozen_queue"], "segments": tail}


def wait_for_launch(attempt, ref):
    deadline = time.monotonic() + 6
    path = attempt / "LAUNCH.json"
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.03)
    launch = C.read(C.pin(path), path)
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == C.SCOPE
         and launch["argv"] == control_argv(attempt, ref) and launch["slot"] == ref
         and launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid()
         and launch["identity"] == list(A.process_identity(os.getpid())), "REQUIRE_ACTUAL_TAIL_DISPATCH_PARENT")


def run_child(attempt, ref, slot, deadline):
    wait_for_launch(attempt, ref)
    expected = slot["predecessor"]["lock"]
    idle = observe_idle(expected)
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = os.fstat(lease.fileno())
        need((stat.st_dev, stat.st_ino) == (expected["device"], expected["inode"])
             and checked_slot(attempt.name, ref["sha256"], running=True)[:2] == (ref, slot),
             "ORIGINAL_INODE_AND_FROZEN_SLOT_AFTER_ACQUIRE_REQUIRED")
        acquisition = A.save(attempt / "LOCK_ACQUIRED.json", expected | {"at": A.L.now(), "pid": os.getpid(),
                             "idle": idle, "slot": ref, "technical_readback": slot["predecessor"]["readback"]})
        tail = production_steps(attempt, slot, deadline, lease)
    completion = A.save(attempt / "TAIL_COMPLETIONS.json", tail)
    result = {"status": "FOUR_TAIL_SEGMENTS_ORIGINAL_A_B_PASSED", "scope": C.SCOPE, "slot": ref,
              "tail_completions": completion, "acquisition": acquisition, "descriptor_closed": True,
              "formal_credit": 0, "at": A.L.now()}
    A.save(attempt / "RESULT.json", result)
    return result


def dispatch(attempt, ref, slot):
    observe_idle(slot["predecessor"]["lock"])
    attempt.mkdir()
    command = control_argv(attempt, ref)
    with (attempt / "native.stdout").open("xb") as out, (attempt / "native.stderr").open("xb") as err:
        with subprocess.Popen(command, cwd=C.PROJECT, stdout=out, stderr=err, start_new_session=True) as child:
            identity = A.process_identity(child.pid)
            launch = A.save(attempt / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": C.SCOPE,
                            "at": A.L.now(), "pid": child.pid, "identity": list(identity) if identity else None,
                            "dispatcher_pid": os.getpid(), "argv": command, "slot": ref})
            code = child.wait()
    wait = A.save(attempt / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "scope": C.SCOPE,
                  "at": A.L.now(), "pid": child.pid, "launch": launch, "native_exit": code,
                  "stdout": C.pin(attempt / "native.stdout"), "stderr": C.pin(attempt / "native.stderr")})
    return {"parent_wait": wait, "native_exit": code, "preserved_attempt": str(attempt)}, code


def close(attempt, digest):
    A.coordinator()
    wait_ref, wait, launch = checked_parent(attempt)
    need(launch["slot"]["sha256"] == digest and wait["native_exit"] == 0, "REAL_SUCCESSFUL_TAIL_PARENT_REQUIRED")
    result_ref = C.pin(attempt / "RESULT.json")
    result = C.read(result_ref)
    acquired = C.read(result["acquisition"], attempt / "LOCK_ACQUIRED.json")
    receipt = C.read(result["tail_completions"], attempt / "TAIL_COMPLETIONS.json")
    pre, queue_ref, queue, plans = C.archive()
    C.check_segments(queue, plans, pre["retained_physical"]["jobs"] + receipt["segments"])
    need(receipt["queue"] == queue_ref and tuple(row["segment"] for row in receipt["segments"]) == C.PLANNED
         and result["status"] == "FOUR_TAIL_SEGMENTS_ORIGINAL_A_B_PASSED" and result["descriptor_closed"] is True
         and result == C.read(wait["stdout"]) and result["slot"] == acquired["slot"] == launch["slot"]
         and acquired["pid"] == wait["pid"],
         "EXACT_TAIL_ORIGINAL_WAIT_AND_ALL_PHYSICAL_COMPLETIONS_REQUIRED")
    expected = {key: acquired[key] for key in ("path", "device", "inode")}
    C.ordered(launch["at"], acquired["at"], result["at"], wait["at"])
    shape = expected | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                        "parent_wait": wait_ref, "result": result_ref, "tail_completions": result["tail_completions"]}
    release = attempt / "SAME_INODE_RELEASE.json"
    if release.exists():
        ref = C.pin(release)
        record = C.read(ref)
        need(all(record[k] == v for k, v in shape.items()), "EXISTING_TAIL_RELEASE_CHANGED")
        C.ordered(wait["at"], record["acquired_at"], record["closed_at"])
    else:
        observe_idle(expected)
        with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            stat = os.fstat(lease.fileno())
            need((stat.st_dev, stat.st_ino) == (expected["device"], expected["inode"]), "SAME_INODE_CLOSE_REQUIRED")
            at = A.L.now()
        ref = A.save(release, shape | {"acquired_at": at, "closed_at": A.L.now()})
    return shape | {"same_inode_release": ref}


def main(argv):
    need(__debug__ and len(argv) in (2, 3), "ACTION ATTEMPT [SLOT_SHA256]")
    action, name, *digest = argv
    need(name in ("attempt-001", "attempt-002"), "EXACT_OWNED_TAIL_ATTEMPT")
    attempt = HERE / name
    if action == "preflight" and not digest:
        try:
            plan = stage(name)
            idle = observe_idle(plan["predecessor"]["lock"])
        except Pending as error:
            return {"status": "PENDING", "reason": str(error), "formal_credit": 0}, 75
        return {"status": "READ_ONLY_STAGE_TEMPLATE", "slot_fields": plan, "live_no_openers": idle,
                "root_supplies": ["start_at", "end_at"], "formal_credit": 0}, 0
    need(len(digest) == 1, "EXACT_SIGNED_SLOT_DIGEST_REQUIRED")
    if action == "read-and-close":
        return close(attempt, digest[0]), 0
    need(action in ("dispatch", "native-child"), "UNKNOWN_TAIL_ACTION")
    ref, slot, deadline = checked_slot(name, digest[0], running=action == "native-child")
    if action == "dispatch":
        return dispatch(attempt, ref, slot)
    return run_child(attempt, ref, slot, deadline), 0


if __name__ == "__main__":
    report, exit_code = main(sys.argv[1:])
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(exit_code)
