"""Wire the accepted C100 first-read worker to two exact buckets and a real owner."""
from datetime import datetime, timedelta, timezone
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import audit
import custody

HERE, LOCK = custody.HERE, custody.LOCK
ENTRY = Path(__file__).resolve()
OWNER = custody.OWNER
ATTEMPT = HERE / "fresh-001"
STAGE = HERE / "STAGING.json"
ORDER = HERE / "CONTROLLER_ORDER.json"
BOARD = ATTEMPT / "controller_launch"
BUCKETS = ATTEMPT / "buckets"
ROOT = audit.PROJECT
SOURCE = audit.C100 / "entry.py"
B_CODE = HERE / "fresh_review.py"
SCHEDULER = audit.FACTOR / "本地自动流水线_2026-12-03/scheduler_v2"
sys.path.insert(0, str(SCHEDULER))
from processes import memory_available, process_identity
sys.path.remove(str(SCHEDULER))
need = custody.need
BINDING = "PRICE77_FIRST_PREPARED_PASS_28_31_V1"
WINDOW = timedelta(minutes=10)


def stamp():
    return datetime.now(timezone.utc).isoformat()


def pin(path):
    return custody.pin(path)


def doc(path, ref=None):
    return audit.doc(path, ref)[1]


def write(path, value):
    need(path.resolve() == path and path.is_relative_to(HERE), "PRICE77_FRESH_OUTPUT_OUTSIDE_OWNED_CANDIDATE")
    with path.open("x", encoding="utf-8") as out:
        json.dump(value, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    return pin(path)


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == OWNER and sys.flags.optimize == 0, "PRICE77_FRESH_ORIGINAL_COORDINATOR_ONLY")


def ready():
    data = custody.accept_input(require_idle=True)
    return {"scope": BINDING, "input": data, "entry": pin(ENTRY), "custody": pin(custody.SELF), "review_entry": pin(B_CODE),
            "plan_path": str(BUCKETS), "formal_write": False}


def unsigned(value, stage_ref):
    inputs = value["input"]
    return {"schema": BINDING, "stage": stage_ref, "entry": value["entry"], "buckets": list(custody.FRESH),
            "fresh_owner": str(BUCKETS), "same_inode": inputs["predecessor_old_pair"]["same_inode"],
            "previous_real_release": inputs["predecessor_old_pair"]["same_inode_release"],
            "ordered_after": [*audit.PREDECESSORS, "PRICE77_RECOVERY_05_06"], "raw_vendor_reads_allowed": False}


def check_order(order, stage, stage_ref, when):
    binding = unsigned(stage, stage_ref)
    need(set(order) == set(binding) | {"issuer_chat", "status", "start_at", "end_at"}
         and order["issuer_chat"] == OWNER and order["status"] == "RELEASED_FOR_THIS_SCOPE"
         and all(order[key] == value for key, value in binding.items()), "PRICE77_FRESH_ORDER_SCOPE_OR_OWNER_DRIFT")
    after = custody.iso(stage["input"]["predecessor_old_pair"]["closed_at"])
    begin, end, at = (custody.iso(value) for value in (order["start_at"], order["end_at"], when))
    need(after <= begin <= at < end and end - begin <= WINDOW, "PRICE77_FRESH_ORDER_NOT_LIVE_AFTER_REAL_RELEASE")


def read_stage(digest):
    ref = pin(STAGE)
    stage = doc(STAGE, ref)
    need(ref["sha256"] == digest and stage["scope"] == BINDING and stage["entry"] == pin(ENTRY)
         and stage["custody"] == pin(custody.SELF) and stage["review_entry"] == pin(B_CODE)
         and stage["plan_path"] == str(BUCKETS), "PRICE77_FRESH_STAGE_REF_DRIFT")
    return stage, ref


def read_order(digest):
    ref = pin(ORDER)
    need(ref["sha256"] == digest, "PRICE77_FRESH_ORDER_DIGEST_DRIFT")
    return doc(ORDER, ref), ref


def attempt_absent():
    need(not ATTEMPT.exists() and not ATTEMPT.is_symlink(), "PRICE77_EXISTING_FRESH_ATTEMPT_PRESERVE")
    original = (audit.C100 / "buckets" / f"bucket_{k:02d}" for k in custody.FRESH)
    need(all(not path.exists() and not path.is_symlink() for path in original),
         "PRICE77_PRIOR_BUCKET_OUTPUT_NOW_EXISTS")


def narrow_worker(worker, bucket, root, auth, month_plans):
    """Keep the original worker loop and real C100 calculation, with one owned lane head."""
    setup = worker.set_up
    lane_id = next(row["lane"] for row in month_plans if row["bucket"] == bucket)

    def bounded_setup():
        plan, digest, context, source_buckets, metadata = setup()
        planned = metadata[bucket]
        row = next(item for item in month_plans if item["bucket"] == bucket)
        need(bucket in custody.FRESH and planned["lane"] == lane_id
             and planned["keys"] == row["keys"] and planned["key_sha256"] == row["frozen_key_sha256"]
             and planned["authorized_parts_candidate"] ==
                 [item["frozen_body_reference"] for item in row["d74"]["prepared_parts"]]
             and planned["encoded_bytes"] == row["bytes_planned_first_consumer_pass"],
             "PRICE77_FRESH_ORIGINAL_WORKER_LANE_READSET_DRIFT")
        lanes = [[], []]
        lanes[lane_id] = [bucket]
        return plan | {"lanes": lanes}, digest, context, source_buckets, metadata

    worker.set_up = bounded_setup
    worker.H, worker.ROOT = root.parent, root
    # The original historical authorization was already bound to the complete
    # immutable loader/plan. The worker publishes this specific order's hash.
    worker.authority = lambda *_: auth
    return worker, lane_id


def load_worker(entry_ref):
    ref, raw = audit.control(SOURCE, entry_ref)
    spec = importlib.util.spec_from_file_location("_price77_exact_c100_first_pass", SOURCE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    exec(compile(raw, str(SOURCE), "exec"), vars(module))
    return module.load_worker()


def _pre_admit(stage_sha, order_sha, *, require_absent=False):
    if require_absent:
        attempt_absent()
    stage, ref = read_stage(stage_sha)
    order, signed = read_order(order_sha)
    check_order(order, stage, ref, stamp())
    need(ready() == stage, "PRICE77_FRESH_STAGE_OR_PREDECESSOR_MOVED")
    check_order(order, stage, ref, stamp())
    caps = stage["input"]["scope"]["caps_from_original"]
    need(memory_available() >= caps["workers"] * caps["rss_each"]
         and shutil.disk_usage(HERE).free >= caps["reserve"] + caps["workers"] * caps["output_each"],
         "PRICE77_FRESH_RESOURCE_FLOOR")
    return stage, ref, order, signed


def await_launch(path, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            return doc(path)
        except (OSError, json.JSONDecodeError):
            time.sleep(0.05)
    raise ValueError("PRICE77_FRESH_ACTUAL_LAUNCH_RECEIPT_REQUIRED")


def inherited_worker_lease(descriptor, lease, launch):
    actual = os.fstat(descriptor)
    lock = lease["same_inode"]
    need(os.getppid() == lease["pid"] and process_identity(os.getppid()) == tuple(lease["identity"])
         and launch["pid"] == os.getpid() and process_identity(os.getpid()) == tuple(launch["identity"])
         and launch["parent_pid"] == lease["pid"] and (actual.st_dev, actual.st_ino) == (lock["device"], lock["inode"])
         and lock == custody.stat_shape(LOCK), "PRICE77_FRESH_CHILD_PARENT_OR_INHERITED_INODE_WRONG")
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)


def authorized_reader(row, attempt, calendar, hits):
    """Allow only exact staged prepared objects, public calendar and owned output."""
    permitted = {Path(item["frozen_body_reference"]["path"]): item["observed_stat"]
                 for item in row["d74"]["prepared_parts"]}

    def gate(event, args):
        if event.startswith(("socket.", "subprocess.")):
            raise PermissionError("PRICE77_FIRST_PASS_OFFLINE_FIXED_SCOPE")
        if event in {"os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.chmod", "os.utime"}:
            for item in args[:2] if event == "os.rename" else args[:1]:
                need(Path(os.fsdecode(item)).resolve().is_relative_to(attempt),
                     "PRICE77_FIRST_PASS_MUTATION_OUTSIDE_OWNED_ATTEMPT")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            real = Path(os.fsdecode(args[0])).resolve()
            if real.is_relative_to(audit.PROJECT):
                need(real != LOCK and (real.is_relative_to(attempt) or not args[2] & audit.WRITE),
                     "PRICE77_FIRST_PASS_OUTSIDE_OWNERSHIP")
                if real in permitted:
                    st = real.stat()
                    old = permitted[real]
                    need(real not in hits and
                         (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns) ==
                         (old["device"], old["inode"], old["bytes"], old["mtime_ns"]),
                         "PRICE77_FIRST_PASS_PREPARED_REPEAT_OR_WAS_REPLACED")
                    hits.add(real)
                elif not real.is_relative_to(attempt):
                    need(real == calendar or real.suffix in {".json", ".py", ".pyc"},
                         "PRICE77_FIRST_PASS_UNAPPROVED_ORIGINAL_DATA_BODY")
    return gate


def child(bucket, descriptor, stage_sha, order_sha):
    need(bucket in custody.FRESH, "PRICE77_FRESH_CHILD_WRONG_BUCKET")
    stage, sref = read_stage(stage_sha)
    signed, oref = read_order(order_sha)
    lease_path = BOARD / "LEASE.json"
    lease = doc(lease_path)
    out = BOARD / f"bucket_{bucket:02d}"
    launch = await_launch(out / "LAUNCH.json")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == bucket
         and launch["argv"] == [sys.executable, "-B", str(ENTRY), "child", str(bucket), str(descriptor), stage_sha, order_sha]
         and lease["stage"] == sref and lease["order"] == oref, "PRICE77_FRESH_CHILD_EXACT_STAGED_ARGUMENTS")
    check_order(signed, stage, sref, lease["at"])
    inherited_worker_lease(descriptor, lease, launch)
    input = stage["input"]
    row, = [item for item in input["buckets"] if item["bucket"] == bucket]
    source_ref = input["approved_sources"]["c96_scope_and_readplan"]
    public_calendar = Path(doc(Path(source_ref["path"]), source_ref)["date_axis"]["calendar_pin"]["path"])
    hits = set()
    sys.addaudithook(authorized_reader(row, ATTEMPT, public_calendar, hits))
    receipt = {"at": stamp(), "scope": bucket, "pid": os.getpid(), "parent_pid": os.getppid(),
               "same_inode": lease["same_inode"], "stage": sref, "order": oref}
    write(out / "IDENTITY.json", receipt)
    worker = load_worker(input["approved_sources"]["c100_entry"])
    worker, lane = narrow_worker(worker, bucket, BUCKETS, oref["sha256"], input["buckets"])
    sys.argv = [str(ENTRY), "--lane", str(lane)]
    status = worker.main()
    if status == 0:
        need(len(hits) == len(row["d74"]["prepared_parts"]), "PRICE77_FRESH_WRONG_ACTUAL_READ_ONCE_CARDINALITY")
    write(out / "BODY_OPEN_AUDIT.json", {"data_bodies": sorted(map(str, hits)), "bucket": bucket,
                                         "raw_vendor_body_opens": 0, "expected_exit": status})
    return status


def child_waits(board, mk_argv, prepare, *, lease_fd=None, wait_fn=None):
    """Use real processes in both modes. The private caller controls its own argv."""
    fds = () if lease_fd is None else (lease_fd,)
    children = {}
    try:
        for k in custody.FRESH:
            path = board / f"bucket_{k:02d}"
            path.mkdir()
            argv = mk_argv(k)
            with (path / "native.log").open("xb") as out:
                proc = subprocess.Popen(argv, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, pass_fds=fds, start_new_session=True)
            children[k] = (proc, path)
            identity = process_identity(proc.pid)
            need(identity is not None, "PRICE77_FRESH_ACTUAL_NATIVE_CHILD_IDENTITY_NOT_OBSERVED")
            prepare(path / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": k, "at": stamp(),
                    "pid": proc.pid, "identity": list(identity), "parent_pid": os.getpid(), "argv": argv})
    finally:
        results = {}
        for k, (proc, path) in children.items():
            code = proc.wait() if wait_fn is None else wait_fn(proc)
            lref = pin(path / "LAUNCH.json") if (path / "LAUNCH.json").is_file() else None
            results[k] = {"source": "OWN_SUBPROCESS_WAIT", "native_exit": code, "pid": proc.pid,
                          "scope": k, "at": stamp(), "launch": lref, "stdout": pin(path / "native.log")}
            prepare(path / "WAIT.json", results[k])
    return results


def run(stage_sha, order_sha):
    coordinator()
    stage, ref, order, oref = _pre_admit(stage_sha, order_sha)
    launched = await_launch(BOARD / "LAUNCH.json")
    need(launched["source"] == "ACTUAL_CHILD_LAUNCH" and launched["scope"] == BINDING
         and launched["argv"] == [sys.executable, "-B", str(ENTRY), "run", stage_sha, order_sha]
         and launched["pid"] == os.getpid() and launched["dispatcher_pid"] == os.getppid()
         and launched["identity"] == list(process_identity(os.getpid()))
         and launched["stage"] == ref and launched["order"] == oref,
         "PRICE77_FRESH_REAL_DISPATCH_REQUIRED_BEFORE_PRODUCTION_LEASE")
    lock = stage["input"]["predecessor_old_pair"]["same_inode"]
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = os.fstat(lease.fileno())
        need((stat.st_dev, stat.st_ino) == (lock["device"], lock["inode"]) and lock == custody.stat_shape(LOCK)
             and custody.accept_input(require_idle=False) == stage["input"]
             and read_order(order_sha) == (order, oref),
             "PRICE77_FRESH_PRIOR_RECEIPT_OR_ORIGINAL_INODE_CHANGED_UNDER_LEASE")
        admitted = stamp()
        check_order(order, stage, ref, admitted)
        write(BOARD / "LEASE.json", dict(at=admitted, pid=os.getpid(), identity=list(process_identity(os.getpid())),
                                        stage=ref, order=oref, same_inode=lock))
        fd = lease.fileno()
        results = child_waits(BOARD, lambda k: [sys.executable, "-B", str(ENTRY), "child", str(k), str(fd),
                                               stage_sha, order_sha], write, lease_fd=fd)
    all_good = all(item["native_exit"] == 0 for item in results.values()) and len(results) == len(custody.FRESH)
    for k, wait in results.items():
        if wait["native_exit"] != 0:
            continue
        home = BOARD / f"bucket_{k:02d}"
        proc = subprocess.run([sys.executable, "-B", str(B_CODE), str(k)], cwd=ROOT,
                              capture_output=True, text=True, timeout=180, check=False)
        reviewed = {"at": stamp(), "actual_exit": proc.returncode, "native_wait": pin(home / "WAIT.json")}
        if proc.returncode == 0:
            reviewed["result"] = json.loads(proc.stdout)
        else:
            reviewed["error"] = proc.stderr[-2400:]
            all_good = False
        write(home / "INDEPENDENT_REVIEW.json", reviewed)
    return 0 if all_good else 2


def checked_actual_parent(sref, oref):
    wref, wait = custody.optional(BOARD / "WAIT.json", "PRICE77_FRESH_ATTEMPT_PARTIAL_PRESERVE")
    launch = doc(BOARD / "LAUNCH.json", wait["launch"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == launch["scope"] == BINDING
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["pid"] == launch["pid"]
         and type(wait["native_exit"]) is int and launch["stage"] == sref and launch["order"] == oref
         and launch["argv"] == [sys.executable, "-B", str(ENTRY), "run", sref["sha256"], oref["sha256"]]
         and process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == pin(BOARD / "native.stdout") and wait["stderr"] == pin(BOARD / "native.stderr"),
         "PRICE77_FRESH_PARENT_ACTUAL_CUSTODY_MISMATCH")
    custody.ordered(launch["at"], wait["at"])
    return wref, wait


def dispatch(stage_sha, order_sha):
    coordinator()
    stage, ref = read_stage(stage_sha)
    order, signed = read_order(order_sha)
    if ATTEMPT.exists():
        receipt, wait = checked_actual_parent(ref, signed)
        print(json.dumps({"status": "PRICE77_FRESH_EXISTING_REAL_WAIT_PRESERVED", "receipt": receipt}))
        return wait["native_exit"]
    _pre_admit(stage_sha, order_sha, require_absent=True)
    ATTEMPT.mkdir()
    BOARD.mkdir()
    out, err = BOARD / "native.stdout", BOARD / "native.stderr"
    cmd = [sys.executable, "-B", str(ENTRY), "run", stage_sha, order_sha]
    with out.open("xb") as stdout, err.open("xb") as stderr, subprocess.Popen(
        cmd, cwd=ROOT, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL, start_new_session=True,
    ) as proc:
        launched = None
        try:
            identity = process_identity(proc.pid)
            need(identity is not None, "PRICE77_FRESH_REAL_PARENT_IDENTITY_LOST_BEFORE_LAUNCH")
            launched = write(BOARD / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": BINDING,
                "pid": proc.pid, "dispatcher_pid": os.getpid(), "identity": list(identity),
                "argv": cmd, "at": stamp(), "stage": ref, "order": signed})
        finally:
            result = proc.wait()
            receipt = write(BOARD / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "scope": BINDING,
                "pid": proc.pid, "native_exit": result, "at": stamp(), "launch": launched,
                "stdout": pin(out), "stderr": pin(err)})
    print(json.dumps(receipt))
    return result


def final_readback():
    stage, sref = read_stage(pin(STAGE)["sha256"])
    order, oref = read_order(pin(ORDER)["sha256"])
    wait_ref, wait = checked_actual_parent(sref, oref)
    need(type(wait["native_exit"]) is int and wait["native_exit"] == 0, "PRICE77_FRESH_FAILED_ATTEMPT_PRESERVE")
    lease = doc(BOARD / "LEASE.json")
    lock = stage["input"]["predecessor_old_pair"]["same_inode"]
    need(lease["pid"] == wait["pid"] and lease["stage"] == sref and lease["order"] == oref
         and lease["same_inode"] == lock == custody.stat_shape(LOCK), "PRICE77_FRESH_ADMISSION_OR_SAME_INODE_DRIFT")
    check_order(order, stage, sref, lease["at"])
    accepted = []
    for row in stage["input"]["buckets"]:
        k = row["bucket"]
        home = BOARD / f"bucket_{k:02d}"
        ref = pin(home / "WAIT.json")
        native = doc(home / "WAIT.json", ref)
        launch = doc(home / "LAUNCH.json", native["launch"])
        independent_ref = pin(home / "INDEPENDENT_REVIEW.json")
        independent = doc(home / "INDEPENDENT_REVIEW.json", independent_ref)
        report = independent["result"]
        need(native["source"] == "OWN_SUBPROCESS_WAIT" and native["scope"] == launch["scope"] == k
             and native["pid"] == launch["pid"] and launch["parent_pid"] == wait["pid"]
             and process_identity(native["pid"]) != tuple(launch["identity"])
             and type(native["native_exit"]) is int and native["native_exit"] == 0
             and type(independent["actual_exit"]) is int and independent["actual_exit"] == 0
             and independent["native_wait"] == ref and report["status"] == custody.STATE
             and report["keys"] == row["keys"] and report["bucket"] == k,
             "PRICE77_FRESH_ORIGINAL_CHILD_INDEPENDENT_READBACK_MISMATCH")
        custody.ordered(lease["at"], launch["at"], native["at"], independent["at"], wait["at"])
        accepted.append({"bucket": k, "wait": ref, "independent": independent_ref, "keys": report["keys"]})
    need([item["bucket"] for item in accepted] == list(custody.FRESH), "PRICE77_FRESH_TWO_REAL_RESULTS_REQUIRED")
    return {"status": "PASS_PRICE77_FRESH_TWO_BUCKETS_TERMINAL", "scope": BINDING,
            "stage": sref, "order": oref, "parent_wait": wait_ref, "same_inode": lock,
            "accepted": accepted, "formal_written": False}


def close_proof():
    coordinator()
    proof = final_readback()
    path = BOARD / "SAME_INODE_RELEASE.json"
    fields = proof["same_inode"] | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                                   "acquired": True, "closed": True,
                                   "native_parent_wait": proof["parent_wait"], "accepted": proof["accepted"]}
    if path.is_file():
        actual = doc(path)
        need(all(actual[k] == v for k, v in fields.items()),
             "PRICE77_FRESH_SAVED_RELEASE_DRIFT")
        return pin(path)
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = os.fstat(lock.fileno())
        need((stat.st_dev, stat.st_ino) == (fields["device"], fields["inode"])
             and custody.stat_shape(LOCK) == proof["same_inode"], "PRICE77_FRESH_REACQUIRED_WRONG_INODE")
        opened = stamp()
    return write(path, fields | {"acquired_at": opened, "closed_at": stamp()})


def main(argv):
    match argv:
        case ["preflight"]:
            return ready(), 0
        case ["stage"]:
            coordinator()
            attempt_absent()
            value = ready()
            if STAGE.is_file():
                need(doc(STAGE) == value, "PRICE77_FRESH_EXISTING_STAGE_CHANGED_PRESERVE")
                return pin(STAGE), 0
            need(not ORDER.exists(), "PRICE77_FRESH_ORDER_PREEXISTS_UNSIGNED_STAGE")
            return write(STAGE, value), 0
        case ["verify-stage", digest]:
            stage, ref = read_stage(digest)
            need(ready() == stage, "PRICE77_FRESH_ACTUAL_READINESS_NO_LONGER_MATCHES")
            return unsigned(stage, ref), 0
        case ["controller-preflight", stage_sha, order_sha]:
            _, _, _, ref = _pre_admit(stage_sha, order_sha, require_absent=True)
            return {"status": "PRICE77_FRESH_ORDER_READONLY_PASSED", "order": ref, "lock_opened": False}, 0
        case ["dispatch", stage_sha, order_sha]:
            return None, dispatch(stage_sha, order_sha)
        case ["run", stage_sha, order_sha]:
            return None, run(stage_sha, order_sha)
        case ["child", bucket, fd, stage_sha, order_sha]:
            return None, child(int(bucket), int(fd), stage_sha, order_sha)
        case ["terminal-readback"]:
            return final_readback(), 0
        case ["controller-release"]:
            return close_proof(), 0
    raise ValueError("PRICE77_UNRECOGNIZED_MANAGED_COMMAND")


if __name__ == "__main__":
    try:
        need(sys.flags.optimize == 0, "PRICE77_UNOPTIMIZED_RUNTIME_REQUIRED")
        value, code = main(sys.argv[1:])
    except (AssertionError, KeyError, OSError, ValueError, RuntimeError, subprocess.SubprocessError) as ex:
        print(json.dumps({"status": "PRICE77_FRESH_PENDING_OR_REFUSED", "reason": str(ex)}, ensure_ascii=False),
              file=sys.stderr)
        raise SystemExit(75)
    if value is not None:
        print(json.dumps(value, ensure_ascii=False))
    raise SystemExit(code)
