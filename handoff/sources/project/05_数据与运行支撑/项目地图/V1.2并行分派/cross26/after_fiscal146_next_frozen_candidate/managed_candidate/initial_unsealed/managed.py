"""Await the original daily/month pair, then permit one separately signed Cross26 segment."""
import argparse
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
CANDIDATE = HERE
CROSS = CANDIDATE.parent.parent
TAIL = CROSS / "remaining_2016_00_four_segments_candidate/managed_tail_candidate"
sys.path.insert(0, str(TAIL))

PREFLIGHT_SHA = "faace18f8dd0ad4a283fe42ff0528903289d546361b76ce316a5069d9725efe3"
PREFLIGHT_RELEASE_SHA = "28134e6ce72b80c7379aab1675e40f056933cc294bdf9b8d708430923565ee71"
TAIL_SHA = "7cd6a7df9d47e143dafcbae83f0a3fdd8f67038e9ccc12d2a9ddfc43b8b47288"


def load_exact(path, digest, name):
    from hashlib import sha256
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("FROZEN_CANDIDATE_CODE_DRIFT:" + str(path))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


M = load_exact(TAIL / "managed_tail.py", TAIL_SHA, "_original_cross26_2016_tail_supervision")
P = load_exact(CANDIDATE / "gate.py", PREFLIGHT_SHA, "_original_cross26_2017_read_only_preflight")
A, C = M.A, M.C
need = C.need
ENTRY = Path(__file__).resolve()
SLOT = HERE / "SLOT-attempt-001.json"
ATTEMPT = HERE / "attempt-001"
SCOPE, SEGMENT, LOCK = P.SCOPE, P.SEGMENT, P.LOCK
TASK = SCOPE + ".segment." + SEGMENT
READY = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
RESULT = "CROSS26_2017_00_144_152_ORIGINAL_NATIVE_A_B_PASSED"
DECISION = "RUN_ONLY_ORIGINAL_CROSS26_2017_00_144_152"


def preflight():
    own = C.pin(HERE / "PREFLIGHT_RELEASE.json", PREFLIGHT_RELEASE_SHA)
    code = C.pin(CANDIDATE / "gate.py", PREFLIGHT_SHA)
    need(C.read(own)["entry"] == code and C.read(own)["scope"] == SCOPE, "EXACT_FROZEN_2017_PREVIEW_RELEASE")
    argv = [str(C.NATIVE), "-I", "-B", code["path"], "--controller-live"]
    child = subprocess.run(argv, cwd=P.PROJECT, capture_output=True, text=True, timeout=90, check=False)
    report = json.loads(child.stdout)
    need(child.returncode in (0, 75) and not child.stderr, "ORIGINAL_2017_PREFLIGHT_REFUSED:" +
         str(report.get("reason", child.stderr[-300:])))
    need(report["scope"] == SCOPE and report["segment"] == SEGMENT
         and all(report[key] is False for key in ("issued", "production_started", "production_lock_opened", "formal_write"))
         and (child.returncode == 0) == (report["status"] == READY), "ORIGINAL_2017_PREVIEW_PROTOCOL_DRIFT")
    return child.returncode, report


def archived():
    ref = C.pin(P.YEAR_QUEUE, P.QUEUE_SHA)
    queue = C.read(ref)
    job = queue["jobs"][9]
    frozen = C.read(job["plan"])
    need(queue["scope"] == SCOPE and queue["validated_prefix_groups"] == []
         and queue["original_failed_prefix_reused"] is False and queue["formal_credit"] == 0
         and (job["id"], job["offsets"], job["expected_keys"], job["sample_count"], queue["full_output_endpoints"])
         == (SEGMENT, [144, 152], 15392, 16, 251)
         and (frozen["rss_bytes"], frozen["threads"], frozen["output_bytes"]) == (1 << 30, 2, 256 << 20)
         and (len(frozen["selected_endpoint_dates"]), frozen["selected_endpoint_dates"][0],
              frozen["selected_endpoint_dates"][-1]) == (16, "2017-07-31", "2017-08-21"),
         "EXACT_ARCHIVED_2017_FIRST_SEGMENT_ONLY")
    return ref, queue, job, frozen


def stage_fields(report, *, held=False):
    ref, queue, job, frozen = archived()
    pair = report["wave35_priority_predecessors"]
    if held:
        need(report["status"] == pair["status"] == "WAIT_OTHER_PRODUCTION_INODE_OPENERS"
             and pair["observed_open_pids"] == [os.getpid()] and not P.ACTIVE_JOURNAL.exists()
             and report["capacity"]["free_bytes"] >= report["capacity"]["minimum_bytes"]
             and not report["historical_owners"]["suspect"] and not report["historical_owners"]["future_owner_exists"],
             "EXCLUSIVE_SELF_DESCRIPTOR_OR_ORIGINAL_READINESS_CHANGED")
    else:
        need(report["status"] == READY and pair["status"] == "ORIGINAL_WAVE35_FORMAL146_AND_NINE_CROSS_RELEASES_VERIFIED"
             and not pair["observed_open_pids"], "WAIT_FOR_REAL_WAVE35_FORMAL146_AND_RELEASE")
    template = report["native_template"]
    need(report["original_queue"] == ref and report["production_inode_metadata"] == M.lock_identity()
         and (report["exact_segment"]["keys"], report["exact_segment"]["fixed_HELD_samples"]) == (15392, 16)
         and Path(template["future_owner"]) == P.FUTURE_OWNER and P.FUTURE_OWNER.resolve() == P.FUTURE_OWNER
         and not P.FUTURE_OWNER.exists(), "ORIGINAL_2017_FIRST_SEGMENT_AND_NEW_OUTPUT_OWNER_REQUIRED")
    # Available disk space and current open-descriptor sampling are rechecked live rather than signed.
    return {"scope": SCOPE, "segment": SEGMENT, "attempt": ATTEMPT.name, "decision": DECISION,
            "issuer_chat": C.COORDINATOR, "entry": C.pin(ENTRY),
            "preflight_release": C.pin(HERE / "PREFLIGHT_RELEASE.json", PREFLIGHT_RELEASE_SHA),
            "original_tail_supervision": C.pin(TAIL / "managed_tail.py", TAIL_SHA),
            "original_resource_supervisor": C.pin(M.SOURCE, M.SOURCE_SHA),
            "original_queue": ref, "archived_next_plan": job["plan"], "original_release": report["original_release"],
            "predecessors": {key: pair[key] for key in ("refs", "actual_formal_wait", "original_AB", "released_at", "formal_at")},
            "prior_cross26": report["actual_cross26_previous"], "current_bookkeeping": report["current_bookkeeping"],
            "shared_lock": report["production_inode_metadata"], "expected_owner": str(P.FUTURE_OWNER),
            "native_template": template, "exact_segment": report["exact_segment"],
            "rss_bytes": frozen["rss_bytes"], "threads": frozen["threads"], "output_bytes": frozen["output_bytes"],
            "formal_credit": 0}


def preview():
    code, report = preflight()
    if code != 0:
        return {"status": report["status"], "scope": SCOPE, "segment": SEGMENT,
                "next_needed": report["wave35_priority_predecessors"], "frozen": report["exact_segment"],
                "production_started": False, "production_lock_opened": False, "formal_credit": 0}, code
    need(not ATTEMPT.exists() and not ATTEMPT.is_symlink(), "PRESERVE_EXISTING_2017_ATTEMPT")
    return {"status": "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR",
            "slot_fields": stage_fields(report), "coordinator_supplies": ["start_at", "end_at"],
            "production_started": False, "production_lock_opened": False, "formal_credit": 0}, 0


def watch_ready(seconds):
    need(seconds >= 0, "NONNEGATIVE_READ_ONLY_WAIT")
    until = time.monotonic() + seconds
    while True:
        result, status = preview()
        left = until - time.monotonic()
        if status == 0 or left <= 0:
            return result, status
        time.sleep(min(15, left))


def auth(digest, *, held=False):
    A.coordinator()
    ref = C.pin(SLOT, digest)
    signed = C.read(ref, SLOT)
    _, report = preflight()
    stage = stage_fields(report, held=held)
    now = C.clock(A.L.now())
    opens, closes = map(C.clock, (signed["start_at"], signed["end_at"]))
    need(signed == stage | {"start_at": signed["start_at"], "end_at": signed["end_at"]}
         and C.clock(stage["predecessors"]["formal_at"]) <= opens <= now < closes
         and (closes - opens).total_seconds() <= 600,
         "ORIGINAL_2017_SLOT_OR_PREDECESSOR_WINDOW_DRIFT")
    return ref, signed, closes


def original_reader():
    return C.original()


def bridge():
    return C.load(M.BRIDGE, M.BRIDGE_SHA, "_original_cross26_2017_scope_mapper")


def run_original(original, bridge_job, attempt, queue_ref, serial, save_completion, **extra):
    run = original.reuse(original.run_segments, {"H": attempt, "save": save_completion,
                         "original": SimpleNamespace(job=bridge_job)} | extra)
    return run({"scope": SCOPE, "scope_queue": queue_ref, "allowed_segments": ["000_008", "016_024", "032_040", "048_056", "064_072", "080_088", "096_104", "112_120", "128_136", SEGMENT]}, serial)


def verify_completed(original, queue, job, path, attempt):
    ref = C.pin(path)
    item = C.read(ref, path)["validated_group"]
    proof = C.read(item["proof"])
    above = attempt / "native" / TASK
    need(Path(proof["launch"]["path"]) == above / "compute.launch.json"
         and Path(proof["exit"]["path"]) == above / "compute.exit.json"
         and Path(item["check_launch"]["path"]) == above / "check.launch.json"
         and Path(item["check_exit"]["path"]) == above / "check.exit.json",
         "ACTUAL_FIRST_SEGMENT_PHASES_MUST_BELONG_TO_THIS_ATTEMPT")
    M.actual_job(original, queue, job, ref, path.parent)
    partial = C.read(proof["partial_check"], path.parent / "validation_output/PARTIAL_CHECK.json")
    need((proof["keys"], proof["offsets"], partial["independent_samples"], partial["states"]) ==
         (15028, [144, 152], 10, {"HELD": 15392}) and partial["complete"] is False and partial["differences"] == 0,
         "EXACT_FIRST_2017_STATE_AND_SAMPLE_SCOPE_REQUIRED")
    return ref, {"compute_launch": proof["launch"], "compute_exit": proof["exit"],
                 "check_launch": item["check_launch"], "check_exit": item["check_exit"],
                 "original_partial_check": proof["partial_check"]}


def production_steps(attempt, slot, deadline, lease):
    orig, source = original_reader(), bridge()
    ref, queue, frozen, _ = archived()
    from receipts import program_contract
    need(ref == slot["original_queue"] and C.clock(A.L.now()) < deadline, "SLOT_EXPIRED_BEFORE_CLAIMING_FIRST_OWNER")
    prior = slot["prior_cross26"]["first_segment"]["completion"]
    prefix = M.actual_job(orig, queue, queue["jobs"][0], prior, P.O.FUTURE_OWNER)
    previous = slot["prior_cross26"]["second_segment"]["completion"]
    middle = M.actual_job(orig, queue, queue["jobs"][1], previous, P.SECOND_OWNER)
    retained = slot["prior_cross26"]["third_segment"]["completion"]
    previous_job = M.actual_job(orig, queue, queue["jobs"][2], retained, P.THIRD_OWNER)
    retained_fourth = slot["prior_cross26"]["fourth_segment"]["completion"]
    fourth_job = M.actual_job(orig, queue, queue["jobs"][3], retained_fourth, P.FOURTH_OWNER)
    retained_fifth = slot["prior_cross26"]["fifth_segment"]["completion"]
    fifth_job = M.actual_job(orig, queue, queue["jobs"][4], retained_fifth, P.FIFTH_OWNER)
    retained_sixth = slot["prior_cross26"]["sixth_segment"]["completion"]
    sixth_job = M.actual_job(orig, queue, queue["jobs"][5], retained_sixth, P.SIXTH_OWNER)
    retained_seventh = slot["prior_cross26"]["seventh_segment"]["completion"]
    seventh_job = M.actual_job(orig, queue, queue["jobs"][6], retained_seventh, P.SEVENTH_OWNER)
    retained_eighth = slot["prior_cross26"]["eighth_segment"]["completion"]
    eighth_job = M.actual_job(orig, queue, queue["jobs"][7], retained_eighth, P.EIGHTH_OWNER)
    retained_ninth = slot["prior_cross26"]["ninth_segment"]["completion"]
    ninth_job = M.actual_job(orig, queue, queue["jobs"][8], retained_ninth, P.NINTH_OWNER)
    home = P.FUTURE_OWNER
    job = M.bind_owner(frozen, home)
    plan = C.read(job["plan"], home / "PLAN.json")
    need(plan == slot["native_template"]["plan"], "EXACT_ORIGINAL_BOUND_PLAN_READBACK_CHANGED")
    phased = M.plain_supervisor(orig, attempt, lease)
    expect = [(TASK, "compute", lambda: orig.segment_invocation(plan, job["plan"])),
              (TASK, "check", lambda: program_contract(C.read(C.pin(home / "VALIDATION_PLAN.json")),
                                                        C.pin(home / "VALIDATION_PLAN.json")))]
    serial = M.Serial(phased, deadline, expect)
    qref = A.save(attempt / "QUEUE_144_152.json", queue | {"jobs": [prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, seventh_job, eighth_job, ninth_job, job]})

    def mark_one(path, body):
        need(path == home / "COMPLETED.json" and not path.exists(), "ONLY_ONE_EXACT_ORIGINAL_2017_COMPLETION")
        proof = orig.validated_job(queue, job, body["validated_group"])
        partial = C.read(proof["partial_check"])
        need(partial["complete"] is False and partial["differences"] == 0 and partial["states"] == {"HELD": 15392}
             and partial["independent_samples"] == 16, "EXACT_ORIGINAL_2017_B_READBACK_BEFORE_COMMITTING")
        return M.publish_completion(path, body)

    result = run_original(orig, source.job, attempt, qref, serial, mark_one)
    need(serial.completed_phases == [(TASK, "compute"), (TASK, "check")]
         and len(result["validated_groups"]) == 10 and result["formal_credit"] == 0, "ORIGINAL_FIRST_2017_AB_REQUIRED")
    done, phases = verify_completed(orig, queue, frozen, home / "COMPLETED.json", attempt)
    return {"completion": done, "native_phases": phases, "scope_queue": qref, "segment": SEGMENT,
            "keys": 15392, "fixed_HELD_samples": 16, "full_bucket_year": False}


def command(ref):
    return [str(C.NATIVE), "-I", "-B", "-u", str(ENTRY), "native-child", ref["sha256"]]


def wait_actual_launch(ref):
    path = ATTEMPT / "LAUNCH.json"
    until = time.monotonic() + 6
    while not path.is_file() and time.monotonic() < until:
        time.sleep(.03)
    launch = C.read(C.pin(path), path)
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE and launch["segment"] == SEGMENT
         and launch["argv"] == command(ref) and launch["slot"] == ref and launch["pid"] == os.getpid()
         and launch["dispatcher_pid"] == os.getppid()
         and launch["identity"] == list(A.process_identity(os.getpid())),
         "REQUIRE_ACTUAL_ORIGINAL_COORDINATOR_DISPATCH")


def native_child(ref, stage, deadline):
    wait_actual_launch(ref)
    idle = M.observe_idle(stage["shared_lock"])
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        inode = os.fstat(lease.fileno())
        need((inode.st_dev, inode.st_ino) == (stage["shared_lock"]["device"], stage["shared_lock"]["inode"])
             and auth(ref["sha256"], held=True)[:2] == (ref, stage), "WRONG_INHERITED_PRODUCTION_INODE_OR_CHANGED_PREDECESSOR")
        acquisition = A.save(ATTEMPT / "LOCK_ACQUIRED.json", stage["shared_lock"] | {"pid": os.getpid(),
                             "at": A.L.now(), "idle": idle, "slot": ref,
                             "latest_real_predecessor_release": stage["predecessors"]["refs"]["same_inode_release"]})
        row = production_steps(ATTEMPT, stage, deadline, lease)
    result = row | {"status": RESULT, "scope": SCOPE, "slot": ref, "acquisition": acquisition,
                    "descriptor_closed": True, "formal_credit": 0, "at": A.L.now()}
    A.save(ATTEMPT / "RESULT.json", result)
    return result


def dispatch(ref, stage):
    need(not ATTEMPT.exists() and not ATTEMPT.is_symlink(), "PRESERVE_EXISTING_2017_ATTEMPT")
    M.observe_idle(stage["shared_lock"])
    ATTEMPT.mkdir()
    argv = command(ref)
    with (ATTEMPT / "native.stdout").open("xb") as out, (ATTEMPT / "native.stderr").open("xb") as err:
        with subprocess.Popen(argv, cwd=P.PROJECT, stdout=out, stderr=err, start_new_session=True) as child:
            identity = A.process_identity(child.pid)
            launch = A.save(ATTEMPT / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": SCOPE,
                            "segment": SEGMENT, "argv": argv, "slot": ref, "dispatcher_pid": os.getpid(),
                            "pid": child.pid, "identity": list(identity) if identity else None, "at": A.L.now()})
            code = child.wait()
    wait = A.save(ATTEMPT / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "scope": SCOPE, "segment": SEGMENT,
                  "at": A.L.now(), "launch": launch, "pid": child.pid, "native_exit": code,
                  "stdout": C.pin(ATTEMPT / "native.stdout"), "stderr": C.pin(ATTEMPT / "native.stderr")})
    return {"parent_wait": wait, "actual_child_exit": code, "preserved_attempt": str(ATTEMPT), "formal_credit": 0}, code


def close(digest):
    A.coordinator()
    ref = C.pin(SLOT, digest)
    stage = C.read(ref, SLOT)
    wait_ref = C.pin(ATTEMPT / "WAIT.json")
    wait = C.read(wait_ref)
    launch = C.read(wait["launch"], ATTEMPT / "LAUNCH.json")
    need(P.zero(wait["native_exit"]) and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["pid"] == launch["pid"]
         and wait["scope"] == launch["scope"] == stage["scope"] == SCOPE
         and wait["segment"] == launch["segment"] == stage["segment"] == SEGMENT
         and launch["slot"] == ref and launch["argv"] == command(ref)
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["identity"][0] == wait["pid"]
         and A.process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == C.pin(ATTEMPT / "native.stdout") and wait["stderr"] == C.pin(ATTEMPT / "native.stderr"),
         "ACTUAL_SUCCESSFUL_ORIGINAL_2017_PARENT_WAIT_REQUIRED")
    result_ref = C.pin(ATTEMPT / "RESULT.json")
    result = C.read(result_ref)
    got = C.read(result["acquisition"], ATTEMPT / "LOCK_ACQUIRED.json")
    _, queue, job, _ = archived()
    completion, proofs = verify_completed(original_reader(), queue, job, P.FUTURE_OWNER / "COMPLETED.json", ATTEMPT)
    inode = stage["shared_lock"]
    need(result == C.read(wait["stdout"]) and result["status"] == RESULT and result["slot"] == got["slot"] == ref
         and result["descriptor_closed"] is True and result["completion"] == completion and result["native_phases"] == proofs
         and result["full_bucket_year"] is False and result["formal_credit"] == 0 and got["pid"] == wait["pid"]
         and all(got[key] == val for key, val in inode.items())
         and got["latest_real_predecessor_release"] == stage["predecessors"]["refs"]["same_inode_release"],
         "ACTUAL_2017_NATIVE_TERMINAL_AND_PREDECESSOR_NOT_BOUND")
    C.ordered(launch["at"], got["at"], result["at"], wait["at"])
    report = inode | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                      "parent_wait": wait_ref, "result": result_ref, "completion": completion, "scope": SCOPE, "segment": SEGMENT}
    path = ATTEMPT / "SAME_INODE_RELEASE.json"
    if path.is_file():
        release = C.pin(path)
        check = C.read(release)
        need(all(check[k] == v for k, v in report.items()), "PRESERVE_EXISTING_2017_RELEASE_DRIFT")
        C.ordered(wait["at"], check["acquired_at"], check["closed_at"])
    else:
        M.observe_idle(inode)
        with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as fd:
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            actual = os.fstat(fd.fileno())
            need((actual.st_dev, actual.st_ino) == (inode["device"], inode["inode"]), "EXACT_POST_WAIT_REACQUIRE_INODE")
            now = A.L.now()
        release = A.save(path, report | {"acquired_at": now, "closed_at": A.L.now()})
    terminal = {"status": "ACTUAL_CROSS26_2017_00_144_152_PARENT_AND_AB_SAME_INODE_CLOSED", "scope": SCOPE,
                "segment": SEGMENT, "result": result_ref, "native_wait": wait_ref, "native_phases": proofs,
                "same_inode_release": release, "completion": completion, "keys": 15392, "fixed_HELD_samples": 16,
                "full_bucket_year": False, "formal_credit": 0}
    readback = ATTEMPT / "NATIVE_TERMINAL_READBACK.json"
    if readback.exists():
        readback_ref = C.pin(readback)
        need(C.read(readback_ref) == terminal, "PRESERVE_EXISTING_2017_TERMINAL_READBACK_DRIFT")
    else:
        readback_ref = M.publish_completion(readback, terminal)
    return terminal | {"native_terminal_readback": readback_ref}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    s = cli.add_subparsers(dest="action")
    s.add_parser("preflight")
    watch = s.add_parser("watch-ready")
    watch.add_argument("--wait-seconds", type=int, required=True)
    for action in ("dispatch", "native-child", "read-and-close"):
        mode = s.add_parser(action)
        mode.add_argument("slot_sha256")
    args = cli.parse_args()
    if args.action in (None, "preflight"):
        return preview()
    if args.action == "watch-ready":
        return watch_ready(args.wait_seconds)
    if args.action == "read-and-close":
        return close(args.slot_sha256), 0
    ref, proposal, end = auth(args.slot_sha256)
    if args.action == "dispatch":
        return dispatch(ref, proposal)
    return native_child(ref, proposal, end), 0


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "REQUIRE_ORIGINAL_ISOLATED_PYTHON_NO_BYTECODE")
    try:
        report, rc = main()
    except (AssertionError, OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as error:
        report, rc = {"status": "CROSS26_2017_MANAGED_REFUSED_PRESERVE", "reason": str(error), "formal_credit": 0}, 75
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
