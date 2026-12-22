"""Future coordinator entry for the original full V6 collect, separate from adoption."""
import ast
import fcntl
import json
import os
from pathlib import Path
import shutil
import sys
import time

import adopt as A
import custody as C

HERE, LOCK, need = C.HERE, C.LOCK, C.need
TASK = C.SCOPE + ".composite.fullcheck"
SOURCE = C.GOAL / "fiscal_partial_recovery/supervise.py"
SOURCE_SHA = "02f114ff76245b698ee5576ef38d73cc03ecec4a601d6c0518c3499d49045025"
OLD_PRICE = C.LANES / "technical/recursive77_existing_endpoint_audit/original_resume_dispatch/SAME_INODE_RELEASE.json"
W24 = C.LANES / "fiscal/wave24_readonly_candidate/adoption_candidate/FINAL_READBACK.json"
W33 = C.LANES / "monthly/wave33_candidate/moderator_follow_candidate/moderator-after-fiscal124/FINAL_READBACK.json"


def phase(board, argv, lease_fd):
    supervisor = C.load(SOURCE, SOURCE_SHA, "_original_2016_collect_native_supervisor")
    tree = ast.parse(SOURCE.read_bytes())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "phase")
    code = ast.get_source_segment(SOURCE.read_text(), node)
    swaps = {
        "cap=(3 if kind=='compute' else 2)*(1<<30)": "cap=1<<30",
        "command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]":
            "command=EXACT_ARGV",
        "subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)":
            "subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,pass_fds=(LEASE_FD,))",
    }
    for old, new in swaps.items():
        need(code.count(old) == 1, "EXACT_ORIGINAL_COLLECT_SUPERVISION_REQUIRED")
        code = code.replace(old, new)
    ns = vars(supervisor) | {"HERE": board, "EXACT_ARGV": argv, "LEASE_FD": lease_fd}
    exec(compile(code, str(SOURCE) + ":V6_direct_original_collect_with_lease", "exec"), ns)
    thread_pins = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                   "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS")
    for name in thread_pins:
        os.environ[name] = "2"
    ns["phase"](TASK, "check")


def command(attempt, order):
    return [str(C.NATIVE), "-B", str(Path(__file__).resolve()), "collect-child", attempt.name, order["sha256"]]


def validate(name, digest):
    need(name in ("collect-001", "collect-002"), "EXACT_OWNED_COLLECT_ATTEMPT")
    order_path = HERE / f"ROOT_COLLECT_ORDER_{name}.json"
    oref = C.pin(order_path, digest)
    order = C.read(oref, order_path)
    need(order["status"] == "COORDINATOR_APPROVED_CROSS26_2016_00_ORIGINAL_FULL_COLLECT"
         and order["issuer_chat"] == C.COORDINATOR and order["scope"] == C.SCOPE
         and order["attempt"] == name and order["controller"] == C.pin(Path(__file__).resolve()),
         "EXACT_NEW_SCOPE_ISSUANCE_AND_CONTROLLER_DIGEST_REQUIRED")
    got = C.build(order["tail_completions"])
    wave24, wave33 = C.read(order["wave24_formal"], W24), C.read(order["wave33_formal"], W33)
    old = C.read(order["price77_05_06"], OLD_PRICE)
    intent = C.read(C.pin(C.PRICE_FORMAL.with_name("INTENT.json")))
    last = C.price_release(order["last_price77_release"], intent["proof"])
    formal = C.price_formal(order, got["lock"])
    need(wave24["status"] == "WAVE24_FISCAL124_READBACK"
         and wave33["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and wave33["job"] == "moderator-after-fiscal124"
         and [x["bucket"] for x in old["accepted_buckets"]] == [5, 6], "REAL_W24_W33_AND_PRICE77_PREDECESSORS_REQUIRED")
    for row, keys in zip(old["accepted_buckets"], (3745, 3638), strict=True):
        directory = OLD_PRICE.parent / f"bucket_{row['bucket']:02d}"
        stop = C.read(row["wait"], directory / "WAIT.json")
        reviewed = C.read(row["review"], directory / "INDEPENDENT_REVIEW.json")
        need(stop["source"] == "OWN_SUBPROCESS_WAIT" and type(stop["native_exit"]) is int
             and stop["native_exit"] == reviewed["actual_exit"] == 0
             and stop["launch"] == C.pin(directory / "LAUNCH.json") and reviewed["native_wait"] == row["wait"]
             and (reviewed["result"]["bucket"], reviewed["result"]["keys"]) == (row["bucket"], keys),
             "PRICE77_ORIGINAL_WAIT_AND_INDEPENDENT_RESULT_REQUIRED")
    for release in (old, last):
        need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
             and release["acquired"] is release["closed"] is True
             and all(release[k] == v for k, v in got["lock"].items()), "EXACT_PRICE77_RELEASE_AND_INODE_REQUIRED")
    C.ordered(wave24["at"], wave33["at"], old["closed_at"], last["closed_at"], formal["at"], order["at"])
    return HERE / name, oref, got


def outer_receipt(attempt, order_ref):
    wait = C.read(C.pin(attempt / "PARENT_WAIT.json"))
    launch = C.read(wait["launch"], attempt / "PARENT_LAUNCH.json")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["scope"] == wait["scope"] == C.SCOPE and launch["order"] == order_ref
         and launch["argv"] == command(attempt, order_ref) and launch["pid"] == wait["pid"] == launch["identity"][0]
         and type(wait["native_exit"]) is int and A.process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == C.pin(attempt / "parent.stdout") and wait["stderr"] == C.pin(attempt / "parent.stderr"),
         "ACTUAL_MANAGED_PARENT_WAIT_REQUIRED")
    C.ordered(launch["at"], wait["at"])
    return wait


def claim_identity(attempt, order_ref):
    stop = time.monotonic() + 6
    path = attempt / "PARENT_LAUNCH.json"
    while not path.is_file() and time.monotonic() < stop:
        time.sleep(0.03)
    launched = C.read(C.pin(path))
    need(launched["source"] == "ACTUAL_CHILD_LAUNCH" and launched["scope"] == C.SCOPE and launched["order"] == order_ref
         and launched["identity"] == list(A.process_identity(os.getpid()))
         and launched["pid"] == os.getpid() and launched["dispatcher_pid"] == os.getppid()
         and launched["argv"] == command(attempt, order_ref), "ORIGINAL_ACTUAL_COLLECT_PARENT_REQUIRED")
    return launched


def run(attempt, order_ref, ready):
    claim_identity(attempt, order_ref)
    plan_dir = attempt / "plan"
    pref = A.save(plan_dir / "COLLECT_PLAN.json", ready["plan"])
    wrap = A.save(plan_dir / "COLLECT_PLAN_REF.json", pref)
    argv = C.launch_argv(plan_dir)
    need(shutil.disk_usage(plan_dir).free >= (8 << 30) + (256 << 20), "ORIGINAL_DISK_FLOOR")
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fd = lease.fileno()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(fd)
        need((info.st_dev, info.st_ino) == (ready["lock"]["device"], ready["lock"]["inode"])
             and C.build(ready["tail_completions"]) == ready,
             "PRODUCTION_INODE_AND_FROZEN_16_GROUPS_REQUIRED")
        acquisition = A.save(attempt / "LOCK_ACQUIRED.json", dict(
            ready["lock"], scope=C.SCOPE, pid=os.getpid(), pid_identity=A.process_identity(os.getpid()),
            at=A.L.now(), original_supervisor=C.pin(SOURCE, SOURCE_SHA), inherited_native_fd=fd))
        phase(attempt, argv, fd)
    native = attempt / "native" / TASK
    owner = Path(argv[-1])
    result = {"status": "ORIGINAL_MANAGED_FULL_COLLECT_AND_CHECK_NATIVE0", "scope": C.SCOPE, "at": A.L.now(),
              "collect_plan": pref, "plan_ref_file": wrap, "native_launch": C.pin(native / "check.launch.json"),
              "native_wait": C.pin(native / "check.exit.json"), "collection": C.pin(owner / "COMPOSITE_COLLECTION.json"),
              "full_check": C.pin(owner / "FULL_CHECK.json"), "acquisition": acquisition,
              "controller_argv": command(attempt, order_ref), "original_native_argv": argv}
    A.save(attempt / "COLLECT_PASSED.json", result)
    return result


def dispatch(attempt, order, ready):
    if attempt.name == "collect-002":
        old = HERE / "collect-001"
        old_launch = C.read(C.pin(old / "PARENT_LAUNCH.json"))
        C.read(old_launch["order"], HERE / "ROOT_COLLECT_ORDER_collect-001.json")
        failed = outer_receipt(old, old_launch["order"])
        need(failed["native_exit"] != 0 and not (old / "COLLECT_PASSED.json").exists(),
             "PREVIOUS_SUCCESS_OR_UNCONFIRMED_ATTEMPT_CANNOT_REDISPATCH")
    else:
        need(not (HERE / "collect-002").exists(), "EXISTING_COLLECT_RECOVERY_PRESERVED")
    if (attempt / "PARENT_WAIT.json").exists():
        return outer_receipt(attempt, order)
    attempt.mkdir()
    (attempt / "plan").mkdir()
    argv = command(attempt, order)
    import subprocess
    with (attempt / "parent.stdout").open("xb") as stdout, (attempt / "parent.stderr").open("xb") as stderr:
        with subprocess.Popen(argv, cwd=C.PROJECT, stdout=stdout, stderr=stderr, start_new_session=True) as child:
            identity = A.process_identity(child.pid)
            launch = A.save(attempt / "PARENT_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": C.SCOPE,
                            "order": order, "argv": argv, "pid": child.pid,
                            "identity": list(identity) if identity else None,
                            "dispatcher_pid": os.getpid(), "at": A.L.now()})
            code = child.wait()
    value = {"source": "ACTUAL_PARENT_WAIT", "scope": C.SCOPE, "launch": launch,
             "pid": child.pid, "native_exit": code, "at": A.L.now(),
             "stdout": C.pin(attempt / "parent.stdout"), "stderr": C.pin(attempt / "parent.stderr")}
    A.save(attempt / "PARENT_WAIT.json", value)
    return value


def recover_success(attempt, order, ready):
    wait = outer_receipt(attempt, order)
    need(wait["native_exit"] == 0, "COLLECT_FAILED_ATTEMPT_PRESERVED")
    result_ref = C.pin(attempt / "COLLECT_PASSED.json")
    result = C.read(result_ref)
    need(result == C.read(wait["stdout"]) and result["scope"] == C.SCOPE, "ORIGINAL_MANAGED_PARENT_OUTPUT_DRIFT")
    path = attempt / "SAME_INODE_RELEASE.json"
    fields = dict(ready["lock"], source="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", acquired=True, closed=True,
                  parent_wait=C.pin(attempt / "PARENT_WAIT.json"), parent_result=result_ref,
                  acquisition=result["acquisition"], collect_native_wait=result["native_wait"])
    if path.is_file():
        release_ref = C.pin(path)
        observed = C.read(release_ref)
        need(all(observed[key] == value for key, value in fields.items()), "EXISTING_RELEASE_DRIFT_PRESERVED")
    else:
        with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            info = os.fstat(lease.fileno())
            need((info.st_dev, info.st_ino) == (fields["device"], fields["inode"]), "SAME_INODE_REQUIRED")
            acquired = A.L.now()
        release_ref = A.save(path, fields | {"acquired_at": acquired, "closed_at": A.L.now()})
    native = {key: result[key] for key in ("collect_plan", "plan_ref_file", "native_launch", "native_wait",
                                            "collection", "full_check", "acquisition")}
    summary = native | {"scope": C.SCOPE, "attempt": attempt.name, "tail_completions": ready["tail_completions"], "order": order,
                        "parent_launch": wait["launch"], "parent_wait": fields["parent_wait"],
                        "parent_result": result_ref, "same_inode_release": release_ref}
    run_ref = HERE / "COLLECT_RUN.json"
    if run_ref.is_file():
        need(C.read(C.pin(run_ref)) == summary, "EXISTING_COLLECT_RUN_DRIFT_PRESERVED")
    else:
        A.save(run_ref, summary)
    return C.pin(run_ref)


if __name__ == "__main__":
    need(__debug__ and len(sys.argv) == 4, "ACTION ATTEMPT EXACT_COORDINATOR_ORDER_SHA256")
    A.coordinator()
    action, name, digest = sys.argv[1:]
    home, release_order, inputs = validate(name, digest)
    code = 0
    if action == "collect-child":
        outcome = run(home, release_order, inputs)
    elif action == "dispatch":
        outcome = dispatch(home, release_order, inputs)
        code = outcome["native_exit"]
    elif action == "read-and-close":
        outcome = recover_success(home, release_order, inputs)
    else:
        raise ValueError("UNKNOWN_MANAGED_COLLECT_ACTION")
    print(json.dumps(outcome, ensure_ascii=False, indent=2))
    raise SystemExit(code)
