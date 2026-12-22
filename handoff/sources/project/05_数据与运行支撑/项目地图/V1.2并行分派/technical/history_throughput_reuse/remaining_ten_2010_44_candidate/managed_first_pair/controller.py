"""Managed, two-seat 2010 dispatcher; publishing to project ledgers is outside this program."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from native import HERE, PAIR, STEPS, KEYS, CAP, a_phase, b_phase, frozen, need, plan, prefix

PY = frozen.PROJECT / ".venv-qlib/bin/python"
LANES = frozen.TECH.parent
LOCK = LANES / "v12-heavy.lock"
FISCAL = LANES / "fiscal/wave25_next_frozen_candidate"
FOLLOW = FISCAL / "follow_candidate/moderator_follow/FINAL_READBACK.json"
FISCAL_PAIR = "fiscal162.202004.202005"
SCOPE = "TECH265_2010_44_ONLY_198188_198252"
ISSUER = "REF_REDACTED"
SLOT = HERE / "COORDINATOR_SLOT.json"
ATTEMPT = HERE / "production_attempt_001"
CODE = Path(__file__).resolve()
MARKER = "NATIVE_RESULT "
sys.path.insert(0, str(frozen.FACTOR / "本地自动流水线_2026-12-03/scheduler_v2"))
import processes


class Pending(Exception):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def clock(value):
    stamp = datetime.fromisoformat(value)
    need(stamp.tzinfo is not None, "AWARE_COORDINATOR_CLOCK_REQUIRED")
    return stamp


def emit(path, document):
    with path.open("x") as stream:
        json.dump(document, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    return frozen.pin(path)


def inode(info):
    need(stat.S_ISREG(info.st_mode), "REGULAR_NOFOLLOW_LOCK_REQUIRED")
    return {"device": info.st_dev, "inode": info.st_ino}


def release_document(path, lock):
    reference, record = frozen.load(path)
    need(path.resolve() == path and path.name == "SAME_INODE_RELEASE.json"
         and record["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and record["acquired"] is record["closed"] is True, "ACTUAL_PREDECESSOR_RELEASE_REQUIRED")
    record_lock = record.get("path", (record.get("identity") or {}).get("path"))
    need(record_lock == str(lock) and all(type(record[x]) is int for x in ("device", "inode"))
         and inode(lock.lstat()) == {key: record[key] for key in ("device", "inode")},
         "PREDECESSOR_NOT_SAME_ORIGINAL_INODE")
    wait = frozen.exact(record["native_parent_wait"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and clock(wait["at"]) <= clock(record["acquired_at"]) <= clock(record["closed_at"]),
         "PREDECESSOR_GENUINE_WAIT_NOT_BEFORE_RELEASE")
    launch = frozen.exact(wait["launch"])
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and clock(launch["at"]) <= clock(wait["at"]), "RELEASE_PREVIOUS_ACTUAL_LAUNCH_MISMATCH")
    return reference, record, wait


def wave25():
    if not FOLLOW.is_file():
        raise Pending("WAIT_REAL_WAVE25_NATIVE_AND_OFFICIAL_126_MONTHS")
    follow_ref, follow = frozen.load(FOLLOW)
    final_directory = FISCAL / "adoption_candidate"
    final = frozen.exact(follow["formal_receipt"], final_directory / "FINAL_READBACK.json")
    acceptance = frozen.exact(final["formal_receipt"], final_directory / "FORMAL_ACCEPTANCE.json")
    native = frozen.exact(final["native_readback"])
    release_ref = final["same_inode_release"]
    release, release_value, wait = release_document(Path(release_ref["path"]), LOCK)
    post_wait = frozen.exact(final["post_wait"])
    event = final["formal_event"]
    present = []
    with (frozen.CONTROL / "验收记录.jsonl").open() as journal:
        for line in journal:
            row = json.loads(line)
            if row.get("task_id") == FISCAL_PAIR and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1":
                present.append(row)
    need(follow["status"] == "PASS_WAVE25_NATIVE_AND_FORMAL_FOLLOW"
         and final["status"] == "WAVE25_FISCAL126_READBACK"
         and acceptance["status"] == "PASS_FISCAL_202004_202005_OFFICIAL"
         and follow["scope"] == final["scope"] == acceptance["scope"] == native["scope"] == FISCAL_PAIR
         and (acceptance["official_months"], acceptance["official_keys"]) == (126, 48521592)
         and native["keys"] == acceptance["keys_this_pair"] == 778896
         and native["fixed_samples"] == acceptance["samples_this_pair"] == 5832
         and native["parent_actual_wait"] == final["native_wait"] == frozen.pin(Path(release_ref["path"]).parent / "WAIT.json")
         and native["release"] == release == release_ref == follow["same_inode_release"]
         and native["published_under_same_inode"] == {key: release_value[key] for key in ("path", "device", "inode")}
         and native["parent_actual_wait"] == release_value["native_parent_wait"]
         and native["parent_exit_code"] == wait["native_exit"] == 0
         and post_wait["source"] == "ACTUAL_PARENT_WAIT" and type(post_wait["exit"]) is int and post_wait["exit"] == 0
         and present == [event] and event["accepted_keys"] == 48521592 and event["added_keys"] == 778896,
         "WAVE25_EXACT_NATIVE_AND_FORMAL_126_MONTH_CHAIN")
    for role in ("compute", "check"):
        phase = native["native"][role]
        phase_wait = frozen.exact(phase["wait"])
        launch = frozen.exact(phase["launch"])
        need(phase_wait["source"] == "OWN_SUBPROCESS_WAIT" and type(phase_wait["exit_code"]) is int
             and phase_wait["exit_code"] == phase["exit_code"] == 0
             and phase_wait["pid"] == launch["pid"] == phase["pid"] and phase["ppid"] == wait["pid"]
             and phase_wait["argv_sha256"] == launch["argv_sha256"], "WAVE25_ACTUAL_NATIVE_A_AND_B_REQUIRED")
    return follow_ref, release, max(clock(final["at"]), clock(event["at"]))


def template(previous):
    verified = wave25()
    need(previous.is_relative_to(LANES) and previous.resolve() == previous,
         "COORDINATOR_MUST_PIN_ORIGINAL_LANE_RELEASE")
    release_ref, release, _ = release_document(previous, LOCK)
    mandatory = frozen.exact(verified[1])
    need(clock(release["closed_at"]) >= clock(mandatory["closed_at"]), "COORDINATOR_SELECTED_PRE_WAVE25_RELEASE")
    reference, _, _, sources = plan()
    for source in sources.values():
        prefix(source, 0, pristine=True)
    return {"scope": SCOPE, "wave25": verified[0], "previous_release": release_ref, "frozen_inventory": reference,
            "code": [frozen.pin(item) for item in (CODE, HERE / "native.py", Path(processes.__file__))],
            "owner": str(ATTEMPT), "lock": {"path": str(LOCK), **inode(LOCK.lstat())},
            "natives": list(PAIR), "block_ends": list(STEPS[1:]),
            "earliest_start": max(verified[2], clock(release["closed_at"])).isoformat()}


def authority(expected):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    reference, decision = frozen.load(SLOT)
    need(reference["sha256"] == expected and SLOT.resolve() == SLOT, "COORDINATOR_SLOT_SHA_MISMATCH")
    bindings = template(Path(decision["bindings"]["previous_release"]["path"]))
    start, end = map(clock, (decision["start_at"], decision["end_at"]))
    need(decision["bindings"] == bindings and decision["issuer_chat"] == ISSUER
         and decision["status"] == "RELEASED_FOR_THIS_SCOPE" and decision["queue_turn_confirmed"] is True
         and clock(bindings["earliest_start"]) <= start <= clock(now()) < end
         and (end-start).total_seconds() <= 7200, "COORDINATOR_SLOT_NOT_ACTIVE_OR_NOT_EXACT_NEXT_TURN")
    return reference, decision, end.timestamp()


def verify_descriptor(fd, lock_identity):
    need(inode(os.fstat(fd)) == {key: lock_identity[key] for key in ("device", "inode")},
         "WRONG_INHERITED_LOCK_INODE")


def native_command(*args):
    return list(map(str, (PY, "-I", "-B", "-u", CODE, *args)))


def uses_resources():
    use = {"available_bytes": processes.memory_available(), "disk_free_bytes": shutil.disk_usage(frozen.PROJECT).free}
    need(use["available_bytes"] >= 2*CAP and use["disk_free_bytes"] >= (8 << 30) + (512 << 20),
         "PAIR_REQUIRES_FOUR_THREADS_TWO_GIB_AND_DISK_RESERVE")
    return use


def phase(directory, name, args, fd, deadline):
    directory.mkdir()
    stdout, stderr = directory / "stdout.log", directory / "stderr.log"
    env = os.environ | {key: "2" for key in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS",
                                            "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS", "POLARS_MAX_THREADS")}
    with stdout.open("xb") as out, stderr.open("xb") as err:
        child = subprocess.Popen(args, start_new_session=True, pass_fds=(fd,), stdout=out, stderr=err, env=env)
        identity = processes.process_identity(child.pid)
        launch = emit(directory / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid,
                      "ppid": os.getpid(), "identity": identity, "argv": args, "at": now(), "name": name})
        peak, stopped = 0, None
        try:
            while child.poll() is None:
                peak = max(peak, processes.group_rss().get(child.pid, 0))
                if time.time() >= deadline or peak > CAP or max(stdout.stat().st_size, stderr.stat().st_size) > 16 << 20:
                    stopped = "DEADLINE_OR_RESOURCE_CAP"
                    break
                time.sleep(.15)
        finally:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            exit_code = child.wait()
    wait = emit(directory / "WAIT.json", {"source": "OWN_SUBPROCESS_WAIT", "pid": child.pid, "ppid": os.getpid(),
                "at": now(), "native_exit": exit_code, "launch": launch, "identity": identity, "peak_rss": peak,
                "stopped": stopped, "stdout": frozen.pin(stdout), "stderr": frozen.pin(stderr)})
    return phase_result(wait, require_success=False)


def phase_result(wait_ref, require_success=True):
    wait = frozen.exact(wait_ref)
    launch = frozen.exact(wait["launch"])
    valid = wait["native_exit"] == 0 and not wait["stopped"]
    need(wait["source"] == "OWN_SUBPROCESS_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and type(wait["native_exit"]) is int and wait["identity"] is not None
         and wait["identity"] == launch["identity"] and wait["pid"] == launch["pid"]
         and wait["ppid"] == launch["ppid"] and (valid or not require_success), "NATIVE_PHASE_WAIT_REQUIRED")
    result = None
    if valid:
        log = Path(wait["stdout"]["path"])
        need(frozen.pin(log) == wait["stdout"], "NATIVE_STDOUT_DRIFT")
        row, = [line[len(MARKER):] for line in log.read_text().splitlines() if line.startswith(MARKER)]
        result = json.loads(row)
        need(result["pid"] == wait["pid"] and result["ppid"] == wait["ppid"]
             and result["name"] == launch["name"], "NATIVE_RESULT_WRONG_CHILD")
    return {"wait": wait_ref, "result": result}


def lane(directory, native, spawn_args, fd, deadline):
    directory.mkdir()
    waits = []
    for name in [*(f"A{i}" for i in range(1, 7)), "B"]:
        result = phase(directory / name, name, spawn_args(native, name), fd, deadline)
        waits.append(result["wait"])
        if result["result"] is None:
            return {"native": native, "status": "FAILED_PRESERVE_NATIVE_OUTPUT", "waits": waits, "failed_phase": name}
    return {"native": native, "status": "NATIVE_A_AND_B_PASS", "waits": waits, "B": result["result"]}


def pair(directory, spawn_args, fd, deadline):
    with ThreadPoolExecutor(max_workers=2) as executor:
        tasks = [executor.submit(lane, directory / str(native), native, spawn_args, fd, deadline) for native in PAIR]
        return [task.result() for task in tasks]


def verify_lease(directory, fd):
    lease = frozen.load(directory / "LEASE.json")[1]
    verify_descriptor(fd, lease["lock"])
    need(lease["owner"] == str(directory) and lease["controller_pid"] == os.getppid()
         and lease["controller_identity"] == list(processes.process_identity(os.getppid())),
         "EXACT_DISPATCHER_PROCESS_AND_LEASE")
    frozen.exact(lease["order"], SLOT)
    return lease


def production_parent(fd):
    lease = verify_lease(ATTEMPT, fd)
    parent = {"pid": os.getpid(), "identity": processes.process_identity(os.getpid()), "at": now()}
    emit(ATTEMPT / "PAIR_PARENT.json", parent)
    args = lambda native, name: native_command("_native", fd, native, name)
    results = pair(ATTEMPT, args, fd, lease["deadline"])
    success = all(row["status"] == "NATIVE_A_AND_B_PASS" for row in results)
    emit(ATTEMPT / "PAIR_RESULT.json", {"scope": SCOPE, "parent": parent, "rows": results,
         "status": "NATIVE_STRUCTURAL_PAIR_PASS" if success else "PARTIAL_REQUIRES_REVIEW", "formal_credit": 0})
    return 0 if success else 2


def worker(fd, native, name):
    lease = frozen.load(ATTEMPT / "LEASE.json")[1]
    parent = frozen.load(ATTEMPT / "PAIR_PARENT.json")[1]
    verify_descriptor(fd, lease["lock"])
    need(parent["pid"] == os.getppid() and parent["identity"] == list(processes.process_identity(os.getppid()))
         and native in PAIR and time.time() < lease["deadline"], "NATIVE_MUST_BE_OWN_ACTUAL_PAIR_CHILD")
    frozen.exact(lease["order"], SLOT)
    _, prep, annual, sources = plan()
    index = 7 if name == "B" else int(name[1:])
    need(name == "B" or 1 <= index <= 6 and name == f"A{index}", "EXACT_A1_TO_A6_THEN_B")
    completed = []
    for step in range(1, index):
        wait = ATTEMPT / str(native) / f"A{step}" / "WAIT.json"
        receipt = phase_result(frozen.pin(wait))["result"]
        need(receipt["ppid"] == os.getppid() and receipt["native"] == native and receipt["name"] == f"A{step}"
             and (receipt["start"], receipt["end"], receipt["keys"]) == (STEPS[step-1], STEPS[step], STEPS[step]*1264),
             "SAME_OWNER_COMMIT_PREFIX_REQUIRES_EACH_ACTUAL_A")
        completed.extend(receipt["new_commit_refs"])
    if completed:
        need(prefix(sources[native], STEPS[index-1]) == completed, "ACTUAL_A_PREFIX_DRIFT")
    result = b_phase(prep, annual, sources[native]) if name == "B" else a_phase(prep, annual, sources[native], index)
    print(MARKER + json.dumps(result | {"name": name, "native": native, "pid": os.getpid(), "ppid": os.getppid()}))
    return 0


def dispatch(order_sha):
    reference, decision, deadline = authority(order_sha)
    capacity = uses_resources()
    fd = os.open(LOCK, os.O_RDWR | os.O_NOFOLLOW)
    try:
        verify_descriptor(fd, decision["bindings"]["lock"])
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise Pending("PRODUCTION_NEXT_TURN_BUSY") from error
        authority(order_sha)
        ATTEMPT.mkdir()
        lease = emit(ATTEMPT / "LEASE.json", {"owner": str(ATTEMPT), "controller_pid": os.getpid(),
                     "controller_identity": processes.process_identity(os.getpid()), "order": reference,
                     "deadline": deadline, "lock": decision["bindings"]["lock"], "capacity": capacity, "at": now()})
        argv = native_command("_pair", fd)
        with (ATTEMPT / "parent.stdout.log").open("xb") as out, (ATTEMPT / "parent.stderr.log").open("xb") as err:
            child = subprocess.Popen(argv, pass_fds=(fd,), stdout=out, stderr=err)
            launch = emit(ATTEMPT / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "argv": argv,
                          "pid": child.pid, "ppid": os.getpid(), "lease": lease, "at": now()})
            exit_code = child.wait()
        wait = emit(ATTEMPT / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": exit_code,
                    "pid": child.pid, "launch": launch, "at": now()})
    finally:
        os.close(fd)
    if exit_code == 0:
        return finish_release(wait, decision["bindings"]["lock"])
    return exit_code


def review_pair(wait_ref):
    parent = frozen.exact(wait_ref, ATTEMPT / "WAIT.json")
    parent_launch = frozen.exact(parent["launch"], ATTEMPT / "LAUNCH.json")
    result_ref, result = frozen.load(ATTEMPT / "PAIR_RESULT.json")
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and type(parent["native_exit"]) is int
         and parent["native_exit"] == 0 and parent_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and result["scope"] == SCOPE and result["status"] == "NATIVE_STRUCTURAL_PAIR_PASS"
         and result["formal_credit"] == 0 and parent_launch["pid"] == result["parent"]["pid"] == parent["pid"]
         and [row["native"] for row in result["rows"]] == list(PAIR), "ACTUAL_PAIR_PARENT_SUCCESS_AND_CUSTODY")
    _, prep, _, sources = plan()
    for row in result["rows"]:
        owner = row["native"]
        commits = []
        for index, name in enumerate([*(f"A{i}" for i in range(1, 7)), "B"]):
            wait_ref = row["waits"][index]
            frozen.exact(wait_ref, ATTEMPT / str(owner) / name / "WAIT.json")
            receipt = phase_result(wait_ref)["result"]
            need(receipt["ppid"] == parent["pid"] and receipt["native"] == owner
                 and receipt["name"] == name, "PAIR_READBACK_WRONG_NATIVE_CHILD")
            if name == "B":
                need(receipt == row["B"] and receipt["counts"]["structure"]["checked"] == KEYS
                     and receipt["counts"]["numeric"]["checked"] == receipt["formal_credit"] == 0
                     and frozen.exact(receipt["ready"])["binding"] == sources[owner]["expected_binding"],
                     "PAIR_READBACK_B_NOT_STRUCTURAL_ONLY_2010")
            else:
                part_count = len(prep["market_part_refs"]) if index == 0 else 0
                need((receipt["start"], receipt["end"], receipt["keys"]) ==
                     (STEPS[index], STEPS[index+1], STEPS[index+1]*1264)
                     and receipt["prepared_parts_opened"] == part_count and receipt["raw_vendor_body_opens"] == 0,
                     "PAIR_READBACK_BAD_FROZEN_A_SEGMENT")
                commits.extend(receipt["new_commit_refs"])
        need(len(row["waits"]) == 7 and commits == prefix(sources[owner], STEPS[-1]),
             "PAIR_READBACK_INCOMPLETE_OR_MUTATED_COMMIT_SET")
    return result_ref


def finish_release(wait, identity):
    parent = frozen.exact(wait, ATTEMPT / "WAIT.json")
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and type(parent["native_exit"]) is int
         and parent["native_exit"] == 0, "SUCCESSFUL_REAL_PAIR_PARENT_WAIT_REQUIRED")
    lease = frozen.load(ATTEMPT / "LEASE.json")[1]
    need(identity == lease["lock"] and frozen.exact(lease["order"], SLOT)["issuer_chat"] == ISSUER,
         "PAIR_RELEASE_MUST_MATCH_BOUND_LEASE_AND_ORDER")
    result_ref = review_pair(wait)
    existing = ATTEMPT / "SAME_INODE_RELEASE.json"
    if existing.is_file():
        reference, document, _ = release_document(existing, LOCK)
        need(document["pair_result"] == result_ref and document["native_parent_wait"] == wait,
             "OLD_RELEASE_MUST_BIND_SAME_PAIR")
        print(json.dumps(reference))
        return 0
    fd = os.open(LOCK, os.O_RDWR | os.O_NOFOLLOW)
    try:
        verify_descriptor(fd, identity)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise Pending("PAIR_DONE_REACQUIRE_BUSY_KEEP_ORIGINAL_WAITS") from error
        acquired = now()
    finally:
        os.close(fd)
    print(json.dumps(emit(ATTEMPT / "SAME_INODE_RELEASE.json", identity | {
        "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
        "native_parent_wait": wait, "pair_result": result_ref, "acquired_at": acquired, "closed_at": now()})))
    return 0


def read_preflight():
    reference, _, _, sources = plan()
    for source in sources.values():
        prefix(source, 0, pristine=True)
    try:
        previous = wave25()
        prerequisite = {"status": "ACTUAL_WAVE25_PREREQUISITE_PRESENT", "wave25": previous[0]}
    except Pending as error:
        prerequisite = {"status": str(error)}
    return {"scope": SCOPE, "frozen_inventory": reference, "prerequisite": prerequisite,
            "owners": {native: sources[native]["output_root"] for native in PAIR},
            "schedule": {native: sources[native]["expected_binding"]["schedule"] for native in PAIR},
            "sessions_per_native": 252, "components_per_session": 316, "A_segments_each": list(STEPS),
            "B_structural_keys_per_native": KEYS, "fixed_numeric_samples_per_native": 0,
            "formal_credit": 0, "production_lock_opened": False, "prepared_parts_opened": 0}


def main(args):
    if args == ["preflight"]:
        report = read_preflight()
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 75 if report["prerequisite"]["status"].startswith("WAIT_") else 0
    if len(args) == 2 and args[0] == "slot-template":
        print(json.dumps(template(Path(args[1])), indent=2, ensure_ascii=False))
        return 0
    if len(args) == 2 and args[0] == "dispatch":
        return dispatch(args[1])
    if len(args) == 2 and args[0] == "_pair":
        return production_parent(int(args[1]))
    if len(args) == 4 and args[0] == "_native":
        return worker(int(args[1]), int(args[2]), args[3])
    if args == ["readback"]:
        path = ATTEMPT / "SAME_INODE_RELEASE.json"
        if not path.is_file():
            raise Pending("WAIT_ACTUAL_PAIR_ORIGINAL_A_B_PARENT_WAIT_AND_RELEASE")
        reference, document, _ = release_document(path, LOCK)
        need(review_pair(document["native_parent_wait"]) == document["pair_result"], "PAIR_READBACK_AFTER_RELEASE_DRIFT")
        print(json.dumps({"scope": SCOPE, "same_inode_release": reference, "formal_credit": 0}))
        return 0
    if args == ["finish-release"]:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
        return finish_release(frozen.pin(ATTEMPT / "WAIT.json"), inode(LOCK.lstat()) | {"path": str(LOCK)})
    raise ValueError("READ_ONLY_PREFLIGHT_OR_COORDINATOR_MANAGED_COMMAND_REQUIRED")


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except Pending as error:
        print(str(error))
        sys.exit(75)
