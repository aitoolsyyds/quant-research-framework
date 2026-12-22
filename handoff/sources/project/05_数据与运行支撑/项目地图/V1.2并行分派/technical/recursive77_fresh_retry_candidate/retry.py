"""Recover only the two committed C100 windows through original resume-bucket A."""
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
ENTRY = Path(__file__).resolve()
OLD = HERE.with_name("recursive77_fresh_eleven_candidate")
sys.path.insert(0, str(OLD))
import managed as old

AUDIT, C = old.audit, old.custody
ROOT, LOCK, OWNER = old.ROOT, old.LOCK, old.OWNER
ATTEMPT = HERE / "fresh-002"
BOARD, BUCKETS = ATTEMPT / "controller_launch", ATTEMPT / "buckets"
STAGE, ORDER = HERE / "STAGING.json", HERE / "CONTROLLER_ORDER.json"
OLD_BOARD = OLD / "fresh-001/controller_launch"
OLD_ORDER_SHA = "70860d4c619eb39862903b596104bbd07effc1d713bbb912a7530e392913aa38"
OLD_STAGE_SHA = "3e542ee0c4edf5550eb7c835e905057466409163ccd42c0e8c49cdc94ac07b68"
OLD_ENTRY_SHA = "999e3a43812fae4747c36d72c9e06e228309cf06af215133715bac7ff00feedb"
SCOPE = "PRICE77_RESUME_CACHED_28_31_A_ONLY_V1"
WINDOW = timedelta(minutes=10)
BUCKET_KEYS, BUCKET_READS = {28: 3638, 31: 4601}, {28: 11, 31: 10}
FILES = ("cache_receipt.json", "phase0_oracles.json", "read_ledger.jsonl", "started.json",
         "window.parquet", "window_manifest.json")
A62 = AUDIT.BASE / "A_PRICE265跨日期人工供给_v62"
A62_SHA = "cb07e3034c4b8f2631b4dbafeaee16efba9ba17adbc96ea9604bee52e60070b1"
C39 = AUDIT.BASE / "C_有限窗口135共享上下文_v39"
C39_SHA = "f0689ccdc1058477a5a3ccce43d2553e1768c2e86834a121ec85517e31418268"
C44 = AUDIT.BASE / "C_REAL价格265共享接入_v44"
C44_PLAN_SHA = "ea3e17a56eca4e0c56e9b79d8b2cba75ee2fa45068ec936f38a6bfdb796e247d"
need, pin, stamp, doc = C.need, C.pin, old.stamp, old.doc


def file_matches(actual, expected):
    return all(actual[k] == expected[k] for k in ("bytes", "sha256"))


def write(path, payload):
    need(path.resolve() == path and path.is_relative_to(HERE), "RETRY_ONLY_OWNED_OUTPUT")
    with path.open("x", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    return pin(path)


def runtime_pins():
    a62_ref, a62 = AUDIT.doc(A62 / "delivery_manifest.json", A62_SHA)
    code = next(row for row in a62["files"] if row["relative_path"] == "scoped.py")
    a62_code = pin(A62 / "scoped.py", code["sha256"])
    need(a62_code["bytes"] == code["bytes"], "A62_ORIGINAL_SCOPE_CODE_SIZE")
    c39_ref, c39 = AUDIT.doc(C39 / "delivery_manifest.json", C39_SHA)
    binding = next(row for row in c39["files"] if row["path"] == str(C39 / "runtime_bindings.json"))
    c39_runtime_ref, c39_runtime = AUDIT.doc(C39 / "runtime_bindings.json", binding)
    c44_ref, c44 = AUDIT.doc(C44 / "plan.json", C44_PLAN_SHA)
    c44_manifest_ref, c44_manifest = AUDIT.doc(C44 / "delivery_manifest.json")
    c44_registered = next(row for row in c44_manifest["files"] if row.get("path") == str(C44 / "plan.json"))
    need(file_matches(c44_ref, c44_registered), "A62_ORIGINAL_C44_PLAN_PIN_MISMATCH")
    found = {}
    for role, rows in (("A62_C44_public_pins", c44["public_pins"]), ("C39_runtime_closure", c39_runtime["closure"])):
        for ref in rows:
            path = Path(ref["path"])
            if path.suffix != ".dylib":
                continue
            need(pin(path, ref) == ref, "EXACT_PUBLIC_DYLIB_PIN_MISMATCH")
            row = found.setdefault(str(path), {"pin": ref, "closure": []})
            need(row["pin"] == ref, "CONFLICTING_PUBLIC_RUNTIME_PIN")
            row["closure"].append(role)
    need(len(found) == 8 and sum("C39_runtime_closure" in x["closure"] for x in found.values()) == 6,
         "EXACT_ORIGINAL_A62_AND_C39_RUNTIME_CLOSURE_NOT_FOUND")
    return {"A62_manifest": a62_ref, "A62_scoped_code": a62_code, "C39_manifest": c39_ref,
            "C39_runtime": c39_runtime_ref, "A62_C44_plan": c44_ref, "A62_C44_manifest": c44_manifest_ref,
            "libraries": sorted(found.values(), key=lambda item: item["pin"]["path"])}


def observed_idle(identity):
    need(C.stat_shape(LOCK) == identity and LOCK.resolve() == LOCK, "EXACT_RETRY_PRODUCTION_INODE")
    proc = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, text=True, timeout=5)
    pids = sorted(int(row[1:]) for row in set(proc.stdout.splitlines()) if row.startswith("p"))
    need(proc.returncode in (0, 1) and not proc.stderr.strip()
         and bool(pids) == (proc.returncode == 0) and C.stat_shape(LOCK) == identity,
         "EXACT_READ_ONLY_PRODUCTION_HOLDERS_UNAVAILABLE")
    return {"same_inode": identity, "open_pids": pids, "lock_opened": False}


def original_failure():
    old_stage_ref, old_stage = AUDIT.doc(OLD / "STAGING.json", OLD_STAGE_SHA)
    old_order_ref, old_order = AUDIT.doc(OLD / "CONTROLLER_ORDER.json", OLD_ORDER_SHA)
    pin(OLD / "managed.py", OLD_ENTRY_SHA)
    wait_ref, wait = old.checked_actual_parent(old_stage_ref, old_order_ref)
    launch = doc(OLD_BOARD / "LAUNCH.json", wait["launch"])
    lease_ref, lease = AUDIT.doc(OLD_BOARD / "LEASE.json")
    old_by_bucket = {row["bucket"]: row for row in old_stage["input"]["buckets"]}
    need(wait["native_exit"] == 2 and type(wait["native_exit"]) is int and launch["pid"] == lease["pid"]
         and old_order["buckets"] == list(C.FRESH) and old_order["same_inode"] == lease["same_inode"] == C.stat_shape(LOCK)
         and old_order["previous_real_release"] == old_stage["input"]["predecessor_old_pair"]["same_inode_release"]
         and lease["stage"] == old_stage_ref and lease["order"] == old_order_ref
         and lease["identity"] == launch["identity"] and not (OLD_BOARD / "SAME_INODE_RELEASE.json").exists(),
         "REQUIRE_EXACT_FAILED_FRESH001_REAL_PARENT")
    old.check_order(old_order, old_stage, old_stage_ref, lease["at"])
    old_release = doc(Path(old_order["previous_real_release"]["path"]), old_order["previous_real_release"])
    need(C.shape(old_release) == lease["same_inode"] and old_release["acquired"] is old_release["closed"] is True,
         "ORIGINAL_05_06_RELEASE_NOT_OF_SAME_INODE")
    rows, all_parts, pids = [], set(), {wait["pid"]}
    for bucket in C.FRESH:
        bucket_name = f"bucket_{bucket:02d}"
        folder = OLD_BOARD / bucket_name
        home = OLD / "fresh-001/buckets" / bucket_name
        wr, child_wait = AUDIT.doc(folder / "WAIT.json")
        started = doc(folder / "LAUNCH.json", child_wait["launch"])
        child_id = doc(folder / "IDENTITY.json")
        failure_ref, failure = AUDIT.doc(home / "run1_failure.json")
        log_ref, log = AUDIT.control(folder / "native.log", child_wait["stdout"])
        need(child_wait["source"] == "OWN_SUBPROCESS_WAIT" and child_wait["native_exit"] == 2
             and started["source"] == "ACTUAL_CHILD_LAUNCH"
             and started["pid"] == child_wait["pid"] == child_id["pid"] == failure["pid"]
             and started["parent_pid"] == child_id["parent_pid"] == wait["pid"]
             and child_wait["pid"] not in pids and started["scope"] == child_wait["scope"] == child_id["scope"] == bucket
             and child_id["stage"] == old_stage_ref and child_id["order"] == old_order_ref
             and child_id["same_inode"] == lease["same_inode"]
             and failure["bucket"] == bucket and failure["resume"] is False and failure["authority"] == OLD_ORDER_SHA
             and "PRICE77_FIRST_PASS_UNAPPROVED_ORIGINAL_DATA_BODY" in failure["error"]
             and b"C98_WINDOW_COMMITTED" in log and b"C98_ORACLE_FROZEN" in log
             and "C_有限窗口135共享上下文_v39/component.py" in failure["traceback"]
             and sorted(item.name for item in home.iterdir()) == ["run1", "run1_failure.json"]
             and sorted(item.name for item in (home / "run1").iterdir()) == sorted(FILES),
             "EXACT_FAILED_CHILD_COMMITTED_WINDOW_AND_ORACLE_REQUIRED")
        pids.add(child_wait["pid"])
        st = old_by_bucket[bucket]
        parts = [meta["frozen_body_reference"] for meta in st["d74"]["prepared_parts"]]
        cache = doc(home / "run1/cache_receipt.json")
        manifest = doc(home / "run1/window_manifest.json")
        oracle = doc(home / "run1/phase0_oracles.json")
        start = doc(home / "run1/started.json")
        pins = {name: pin(home / "run1" / name) for name in FILES}
        events = [json.loads(line) for line in (home / "run1/read_ledger.jsonl").read_bytes().splitlines()]
        require = [{**part, "event": label} for part in parts for label in ("STARTED", "RETURNED")]
        by_path = {part["path"]: part for part in parts}
        actual = {(item["path"], item["event"]): {k: item[k] for k in ("path", "bytes", "sha256")}
                  for item in events}
        ids = manifest["binding"]["native_ids"]
        need(len(events) == 2 * len(parts) == 2 * BUCKET_READS[bucket] and len(actual) == len(events)
             and all(actual[(row["path"], row["event"])] == by_path[row["path"]] for row in require)
             and [(event["path"], event["event"]) for event in events] ==
                 [(row["path"], row["event"]) for row in require]
             and cache == {"mode": "PREPARED_WINDOW_ONE_PASS", "body_opens": len(parts),
                           "bytes": st["bytes_planned_first_consumer_pass"]}
             and manifest["binding"]["authority"] == start["release"] == OLD_ORDER_SHA
             and start["pid"] == child_wait["pid"] and start["resume"] is False
             and manifest["binding"]["cache_inputs"] == parts and file_matches(pins["window.parquet"], manifest["parquet"])
             and oracle["window"] == manifest["parquet"] and [row["native"] for row in oracle["refs"]] == ids
             and st["keys"] == BUCKET_KEYS[bucket] == len(ids) * 107
             and len(ids) == len(set(ids)) and all(n % 64 == bucket for n in ids), "EXACT_D74_READ_LEDGER_OR_WINDOW_DRIFT")
        all_parts.update(by_path)
        rows.append({"bucket": bucket, "old_owner": str(home), "old_wait": wr, "old_failure": failure_ref,
                     "old_native_log": log_ref, "keys": st["keys"], "old_D74_reads": len(parts), "files": pins})
    need(len(all_parts) == 21 and len(pids) == 3 and all(old.process_identity(pid) is None for pid in pids),
         "OLD_PARENT_OR_NATIVE_WORKER_STILL_LIVE_OR_PARTS_NOT_DISJOINT")
    return {"old_stage": old_stage_ref, "old_order": old_order_ref, "old_parent_wait": wait_ref,
            "old_lease": lease_ref, "old_D74_parts_total": len(all_parts), "same_inode": lease["same_inode"],
            "rows": rows}, old_stage


def template():
    evidence, stage = original_failure()
    libraries = runtime_pins()
    row_records = stage["input"]["buckets"]
    manifest = stage["input"]["approved_sources"]
    cal = doc(Path(manifest["c96_scope_and_readplan"]["path"]), manifest["c96_scope_and_readplan"])
    return {"scope": SCOPE, "entry": pin(ENTRY), "original": evidence, "production_output": str(BUCKETS),
            "original_c100": manifest["c100_entry"], "calendar_pin": cal["date_axis"]["calendar_pin"],
            "frozen_bucket_rows": row_records, "runtime": libraries, "caps": stage["input"]["scope"]["caps_from_original"],
            "policy": {"derive_A_only_from_cached_window": True, "d74_body_reads_allowed": False,
                       "raw_vendor_body_reads_allowed": False, "formal_write": False}}


def stage_data(digest):
    ref, data = AUDIT.doc(STAGE, digest)
    need(data["scope"] == SCOPE and data["entry"] == pin(ENTRY), "EXACT_RESUME_STAGE_AND_ENTRY_REQUIRED")
    return data, ref


def unsigned(data, ref):
    return {"schema": SCOPE, "stage": ref, "entry": data["entry"], "buckets": list(C.FRESH),
            "same_inode": data["original"]["same_inode"], "old_order": data["original"]["old_order"],
            "failed_parent_wait": data["original"]["old_parent_wait"], "new_owner": str(BUCKETS),
            "raw_vendor_body_reads_allowed": False, "D74_body_reads_allowed": False}


def check_order(order, data, ref, when):
    basic = unsigned(data, ref)
    need(order == basic | {key: order[key] for key in ("issuer_chat", "status", "start_at", "end_at")}
         and order["issuer_chat"] == OWNER and order["status"] == "RELEASED_FOR_THIS_SCOPE", "EXACT_NEW_RETRY_ORDER_REQUIRED")
    received = doc(Path(order["failed_parent_wait"]["path"]), order["failed_parent_wait"])
    a, b, c, prior = map(C.iso, (order["start_at"], order["end_at"], when, received["at"]))
    need(prior <= a <= c < b and b - a <= WINDOW, "NEW_RETRY_ORDER_MUST_FOLLOW_OLD_ACTUAL_FAILURE")


def signed_stage(stage_sha, order_sha, *, live=False):
    data, stage_ref = stage_data(stage_sha)
    order_ref, order = AUDIT.doc(ORDER, order_sha)
    check_order(order, data, stage_ref, stamp())
    need(template() == data, "RETRY_OLD_INPUT_OR_RUNTIME_MOVED")
    if live:
        need(not observed_idle(order["same_inode"])["open_pids"], "WAIT_SHARED_PRODUCTION_INODE_OTHER_HOLDER")
        caps = data["caps"]
        need(old.memory_available() >= caps["workers"] * caps["rss_each"]
             and shutil.disk_usage(HERE).free >= caps["reserve"] + caps["workers"] * caps["output_each"],
             "RETRY_ORIGINAL_RESOURCE_FLOOR")
    return data, stage_ref, order, order_ref


def copy_windows(evidence, buckets):
    buckets.mkdir()
    rows = []
    for row in evidence["rows"]:
        k = row["bucket"]
        source = Path(row["old_owner"])
        target = buckets / f"bucket_{k:02d}"
        (target / "run1").mkdir(parents=True)
        records = []
        for name in FILES:
            before, after = source / "run1" / name, target / "run1" / name
            want = row["files"][name]
            need(before == Path(want["path"]), "EXACT_ORIGINAL_WINDOW_FILE_PATH")
            with before.open("rb") as source_io, after.open("xb") as sink:
                shutil.copyfileobj(source_io, sink)
                sink.flush()
                os.fsync(sink.fileno())
            observed = pin(after)
            need(file_matches(observed, want) and not before.samefile(after) and pin(before) == want,
                 "BYTE_IDENTICAL_NEW_COPY_REQUIRED_ORIGINAL_PRESERVED")
            records.append({"name": name, "old": want, "new": observed})
        rows.append({"bucket": k, "old_owner": str(source), "new_owner": str(target), "files": records})
    return {"scope": SCOPE, "old_order": evidence["old_order"], "old_parent_wait": evidence["old_parent_wait"],
            "rows": rows}


def open_audit(data, child_root, control, window):
    calendar = Path(data["calendar_pin"]["path"])
    library_refs = {Path(row["pin"]["path"]): row["pin"] for row in data["runtime"]["libraries"]}
    for path, ref in library_refs.items():
        need(pin(path, ref) == ref, "PUBLIC_LIBRARY_DRIFT")
    prepared = {Path(p["frozen_body_reference"]["path"]) for row in data["frozen_bucket_rows"] for p in row["d74"]["prepared_parts"]}
    counts = {"cached_window_opened": None, "cached_window_open_count": 0, "copied_oracle_open_count": 0,
              "D74_body_opens": 0, "raw_vendor_body_opens": 0,
              "public_libraries": [], "denied_input_attempts": []}

    def deny(path, reason):
        counts["denied_input_attempts"].append({"path": str(path), "reason": reason})
        raise PermissionError(reason + ":" + str(path))

    def permit_library(path):
        if path not in library_refs:
            deny(path, "UNPINNED_PROJECT_PUBLIC_LIBRARY")
        ref = library_refs[path]
        need(path.stat().st_size == ref["bytes"], "PUBLIC_RUNTIME_SIZE_MOVED")
        if ref not in counts["public_libraries"]:
            counts["public_libraries"].append(ref)

    def gate(event, args):
        if event.startswith(("socket.", "subprocess.")):
            raise PermissionError("RETRY_ORIGINAL_NATIVE_A_OFFLINE")
        if event == "ctypes.dlopen" and args[0]:
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(ROOT) and path.suffix == ".dylib":
                permit_library(path)
        if event in {"os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.chmod", "os.utime",
                     "os.link", "os.symlink"}:
            paths = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
            for name in paths:
                path = Path(os.fsdecode(name)).resolve()
                if event == "os.mkdir" and path == child_root.parent and path.is_dir():
                    continue
                need((path.is_relative_to(child_root) or path.is_relative_to(control))
                     and not path.is_relative_to(window.parent), "RETRY_MUTATION_OUTSIDE_ISOLATED_A")
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        writable = (args[2] or 0) & AUDIT.WRITE
        if path == LOCK:
            deny(path, "RETRY_CHILD_MUST_INHERIT_LEASE")
        if writable:
            need(path.is_relative_to(child_root) or path.is_relative_to(control)
                 or path.parent == child_root.parent and (path.name in {"lane_0.lock", "lane_1.lock"})
                 or path.parent == child_root.parents[1] and path.name.startswith(f"resume_{child_root.name[-2:]}_")
                       and path.name.endswith("_result.json"), "RETRY_WRITE_OUTSIDE_CURRENT_A")
            need(not path.is_relative_to(window.parent), "RETRY_COPIED_RUN1_MUST_NOT_BE_MUTATED")
        if path == window:
            need(not writable and counts["cached_window_open_count"] == 0, "RETRY_EXACT_ONE_READ_OF_OWN_CACHED_WINDOW")
            counts["cached_window_opened"] = str(path)
            counts["cached_window_open_count"] += 1
        elif path == window.with_name("phase0_oracles.json"):
            need(not writable and counts["copied_oracle_open_count"] == 0, "RETRY_EXACT_ONE_READ_OF_COPIED_ORACLE")
            counts["copied_oracle_open_count"] += 1
        elif path in prepared or path.is_relative_to(AUDIT.D74) and (
                "parts" in path.relative_to(AUDIT.D74).parts or path.suffix not in {".py", ".pyc", ".json"}):
            deny(path, "RETRY_D74_PREPARED_BODY_FORBIDDEN")
        elif path.is_relative_to(child_root) or path.is_relative_to(control) or path == calendar:
            return
        elif path.is_relative_to(ROOT) and path.suffix == ".dylib":
            permit_library(path)
        elif path.is_relative_to(ROOT) and path.suffix not in {".py", ".pyc", ".json", ".lock"}:
            deny(path, "RETRY_RAW_VENDOR_OR_UNAPPROVED_BODY_FORBIDDEN")
    return gate, counts


def original_worker(data, bucket, buckets):
    worker = old.load_worker(data["original_c100"])
    return old.narrow_worker(worker, bucket, buckets, data["original"]["old_order"]["sha256"],
                             data["frozen_bucket_rows"])[0]


def command(role, stage_ref, order_ref, bucket=None, fd=None):
    argv = [sys.executable, "-B", str(ENTRY), role]
    if bucket is not None:
        argv += [str(bucket), str(fd)]
    return argv + [stage_ref["sha256"], order_ref["sha256"]]


def child(bucket, fd, stage_sha, order_sha):
    need(bucket in C.FRESH, "RETRY_EXACT_TWO_BUCKETS")
    data, stage_ref = stage_data(stage_sha)
    order_ref, order = AUDIT.doc(ORDER, order_sha)
    lease = doc(BOARD / "LEASE.json")
    home = BOARD / f"bucket_{bucket:02d}"
    launch = old.await_launch(home / "LAUNCH.json")
    check_order(order, data, stage_ref, lease["at"])
    need(launch["scope"] == bucket and launch["argv"] == command("child", stage_ref, order_ref, bucket, fd)
         and lease["stage"] == stage_ref and lease["order"] == order_ref
         and lease["old_order"] == data["original"]["old_order"], "EXACT_RETRY_NATIVE_CHILD_AND_INHERITED_LEASE")
    old.inherited_worker_lease(fd, lease, launch)
    handoff_ref = lease["window_handoff"]
    handoff = doc(BOARD / "WINDOW_HANDOFF.json", handoff_ref)
    row, = [item for item in handoff["rows"] if item["bucket"] == bucket]
    bucket_home = BUCKETS / f"bucket_{bucket:02d}"
    need(row["new_owner"] == str(bucket_home)
         and handoff["old_order"] == data["original"]["old_order"], "EXACT_RETRY_CHILD_COPIED_OWNER")
    window_ref = next(item["new"] for item in row["files"] if item["name"] == "window.parquet")
    window = Path(window_ref["path"])
    audit, hits = open_audit(data, bucket_home, home, window)
    sys.addaudithook(audit)
    write(home / "IDENTITY.json", {"at": stamp(), "scope": bucket, "pid": os.getpid(), "parent_pid": os.getppid(),
          "same_inode": lease["same_inode"], "stage": stage_ref, "order": order_ref,
          "old_order": handoff["old_order"], "window_handoff": handoff_ref})
    result = 2
    try:
        worker = original_worker(data, bucket, BUCKETS)
        sys.argv = [str(ENTRY), "--resume-bucket", str(bucket)]
        result = worker.main()
        if result == 0:
            need(hits["cached_window_opened"] == str(window) and hits["cached_window_open_count"] == 1
                 and hits["copied_oracle_open_count"] == 1 and not hits["denied_input_attempts"],
                 "ACTUAL_RESUME_ONLY_FROM_CACHED_WINDOW_REQUIRED")
    finally:
        write(home / "BODY_OPEN_AUDIT.json", {"bucket": bucket, **hits, "expected_exit": result,
                                             "window_handoff": handoff_ref})
    return result


def run(stage_sha, order_sha):
    old.coordinator()
    data, stage_ref, order, order_ref = signed_stage(stage_sha, order_sha, live=True)
    launch = old.await_launch(BOARD / "LAUNCH.json")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE
         and launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid()
         and launch["identity"] == list(old.process_identity(os.getpid()))
         and launch["argv"] == command("run", stage_ref, order_ref) and launch["stage"] == stage_ref
         and launch["order"] == order_ref and launch["old_order"] == data["original"]["old_order"],
         "RETRY_ORIGINAL_OUTER_DISPATCH_IDENTITY_REQUIRED")
    with os.fdopen(os.open(LOCK, os.O_RDONLY | os.O_NOFOLLOW), "rb") as lease:
        fd = lease.fileno()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(fd)
        shape = order["same_inode"]
        need((st.st_dev, st.st_ino) == (shape["device"], shape["inode"]) and C.stat_shape(LOCK) == shape
             and signed_stage(stage_sha, order_sha) == (data, stage_ref, order, order_ref), "RETRY_PRODUCTION_LEASE_CHANGED")
        handoff_data = copy_windows(data["original"], BUCKETS)
        handoff = write(BOARD / "WINDOW_HANDOFF.json", handoff_data)
        acquired = stamp()
        check_order(order, data, stage_ref, acquired)
        write(BOARD / "LEASE.json", {"at": acquired, "pid": os.getpid(), "identity": launch["identity"],
              "stage": stage_ref, "order": order_ref, "old_order": data["original"]["old_order"],
              "same_inode": shape, "window_handoff": handoff})
        results = old.child_waits(BOARD, lambda k: command("child", stage_ref, order_ref, k, fd), write, lease_fd=fd)
    return 0 if set(results) == set(C.FRESH) and all(r["native_exit"] == 0 for r in results.values()) else 2


def parent_wait(stage_ref, order_ref):
    ref, wait = AUDIT.doc(BOARD / "WAIT.json")
    launch = doc(BOARD / "LAUNCH.json", wait["launch"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["scope"] == launch["scope"] == SCOPE and type(wait["native_exit"]) is int
         and wait["pid"] == launch["pid"] and launch["stage"] == stage_ref and launch["order"] == order_ref
         and launch["argv"] == command("run", stage_ref, order_ref)
         and old.process_identity(wait["pid"]) != tuple(launch["identity"])
         and wait["stdout"] == pin(BOARD / "native.stdout") and wait["stderr"] == pin(BOARD / "native.stderr"),
         "ACTUAL_RETRY_PARENT_WAIT_CUSTODY_CHANGED")
    return ref, wait


def dispatch(stage_sha, order_sha):
    old.coordinator()
    if ATTEMPT.exists():
        _, stage_ref = stage_data(stage_sha)
        order_ref = pin(ORDER, order_sha)
        ref, wait = parent_wait(stage_ref, order_ref)
        return {"status": "RETRY_PARENT_EXISTING_WAIT_PRESERVED", "parent_wait": ref}, wait["native_exit"]
    data, stage_ref, _, order_ref = signed_stage(stage_sha, order_sha, live=True)
    ATTEMPT.mkdir()
    BOARD.mkdir()
    stdout, stderr = BOARD / "native.stdout", BOARD / "native.stderr"
    cmd = command("run", stage_ref, order_ref)
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
            cmd, cwd=ROOT, stdout=out, stderr=err, stdin=subprocess.DEVNULL, start_new_session=True) as proc:
        identity = old.process_identity(proc.pid)
        need(identity is not None, "RETRY_ORIGINAL_PARENT_IDENTITY_MISSING")
        launch = write(BOARD / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": SCOPE,
                       "pid": proc.pid, "dispatcher_pid": os.getpid(), "identity": list(identity), "argv": cmd, "at": stamp(),
                       "stage": stage_ref, "order": order_ref, "old_order": data["original"]["old_order"]})
        code = proc.wait()
    path = BOARD / "WINDOW_HANDOFF.json"
    actual = write(BOARD / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "scope": SCOPE, "pid": proc.pid,
                   "native_exit": code, "at": stamp(), "launch": launch, "stdout": pin(stdout), "stderr": pin(stderr),
                   "window_handoff": pin(path) if path.is_file() else None})
    return {"status": "RETRY_ORIGINAL_PARENT_WAIT_COLLECTED", "parent_wait": actual}, code


def main(args):
    if args == ["preflight"]:
        data = template()
        observation = observed_idle(data["original"]["same_inode"])
        return {"status": "READ_ONLY_RETAINED_WINDOWS_AND_ORIGINAL_RUNTIME_READY",
                "stage_proposal": data, "lock_observation": observation, "production_started": False}, 0
    if args == ["stage"]:
        old.coordinator()
        need(not ATTEMPT.exists() and not ORDER.exists(), "RETRY_EXISTING_STAGE_ORDER_ATTEMPT_PRESERVED")
        proposal = template()
        if STAGE.is_file():
            ref = pin(STAGE)
            need(doc(STAGE, ref) == proposal, "RETRY_EXISTING_STAGE_CHANGED")
            return ref, 0
        return write(STAGE, proposal), 0
    if len(args) == 2 and args[0] == "verify-stage":
        data, ref = stage_data(args[1])
        need(template() == data, "RETRY_EXISTING_STAGE_NO_LONGER_CURRENT")
        return {"order_binding": unsigned(data, ref), "max_minutes": 10, "production_started": False}, 0
    if len(args) == 3 and args[0] == "controller-preflight":
        _, _, _, order_ref = signed_stage(*args[1:], live=True)
        return {"order": order_ref, "production_started": False, "lock_opened": False}, 0
    if len(args) == 3 and args[0] == "dispatch":
        return dispatch(*args[1:])
    if len(args) == 3 and args[0] == "run":
        return None, run(*args[1:])
    if len(args) == 5 and args[0] == "child":
        return None, child(int(args[1]), int(args[2]), *args[3:])
    if args == ["terminal-readback"]:
        ref, value = parent_wait(pin(STAGE), pin(ORDER))
        return {"parent_wait": ref, "window_handoff": value["window_handoff"], "actual_exit": value["native_exit"],
                "formal_written": False}, value["native_exit"]
    raise ValueError("EXACT_RETRY_ACTION_AND_ARGUMENTS_REQUIRED")


if __name__ == "__main__":
    need(__debug__, "UNOPTIMIZED_CONTROLLER_REQUIRED")
    value, code = main(sys.argv[1:])
    if value is not None:
        print(json.dumps(value, ensure_ascii=False, indent=2))
    raise SystemExit(code)
