"""Versioned Wave18 candidate. Only the main controller can release an actual run."""
from datetime import datetime
from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import FunctionType
import fcntl
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time

sys.dont_write_bytecode = True
CODE = Path(__file__).resolve()
HOME = CODE.parent
WAVE = HOME.parent
STAGING = HOME / "STAGING.json"
ORDER = WAVE / "CONTROLLER_ORDER.json"
RUN = HOME / "run-001"
OUT = RUN / "output"
BOARD = HOME / "controller_launch"
SOURCE_REPORT = HOME / "SOURCE_PREFLIGHT.stdout"


def load(name, path, expected_sha):
    assert path.resolve() == path and hashlib.sha256(path.read_bytes()).hexdigest() == expected_sha, path
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


source = load("_wave18_existing_preflight", WAVE / "preflight.py",
              "7d47a2b85a2b7b4ec46d78d85346d072fea690bc46055b137dc6bd3c5dbeeb67")
import books
import predecessor

A, R = source.A, source.R
SCOPE, PERIODS, KEYS = source.SCOPE, list(source.PERIODS), sum(source.EXPECTED.values())
GUARD = R.publication_baseline
READBACK = WAVE.parent / "wave15/fiscal_wave15_readback.py"
ENGINE = load("_wave18_original_results_readback", READBACK,
              "151ba150245150a6de93eec1fea0aba92e8d13d1971d8a6deaa56b723be30cbd")
SUPERVISOR = WAVE.parent / "wave8/run_pair.py"
PINNED_CODE = {
    R.CODE: "1a010dd2774db08df06d185a551d3761222025302df9f31b9b1f37d70eb83d87",
    Path(GUARD.__file__).resolve(): "92455756cd35dfce8d9bbfa8eb656c31e76219716d1481b1bbe669df878243b6",
    SUPERVISOR: "fe584999cdb80f44150e7a3c82722c7da615ac2b55267c75e4a9632e8d1a2a2e",
}
ORDER_SCHEMA = "WAVE18_FISCAL_CONTROLLER_ORDER_V1"


class Rejected(ValueError):
    pass


def need(value, reason):
    if not value:
        raise Rejected(reason)


def save(path, value):
    assert path.resolve() == path and path.is_relative_to(HOME)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    assert A.read(path) == value
    return A.pin(path)


@cache
def frozen_controls():
    policy_pin, policy, factory = R.frozen.context()
    _, old, _, _, _, handle = factory(policy, PERIODS, execution=True)
    return policy_pin, policy, old, handle


def resources():
    res = R.resources()
    need(res["lsof_exit"] in {0, 1} and bool(res["open_descriptor_pids"]) == (res["lsof_exit"] == 0)
         and res["shared_lock"] == R.lock_ref(), "ORIGINAL_INODE_OBSERVATION_FAILED")
    return res


def available(res, staged):
    need(not res["open_descriptor_pids"], "ORIGINAL_LOCK_IN_USE")
    caps = staged["caps"]
    need(res["available_memory_bytes"] >= caps["rss_bytes"]
         and res["available_disk_bytes"] >= caps["disk_reserve_bytes"] + caps["output_bytes"],
         "ORIGINAL_RESOURCE_FLOOR")


def code_pins():
    paths = [CODE, Path(source.__file__), Path(books.__file__), Path(predecessor.__file__), READBACK, *PINNED_CODE]
    pins = {str(path): A.pin(path) for path in paths}
    need(all(pins[str(path)]["sha256"] == sha for path, sha in PINNED_CODE.items()), "ORIGINAL_CODE_DRIFT")
    return pins


def baseline():
    previous = source.previous
    need(previous.native.FINAL.is_file(), "WAVE17_NATIVE_READBACK_REQUIRED")
    base = previous.T.lc.load()[0]["base"]
    official, ledger = source.check_ledger(base)
    policy, config, _, _ = frozen_controls()
    _, queue = source.queue_binding(base, official, policy, config)
    need(queue["old_OS_process_group_matches_historical_snapshot"]
         and all(queue["old_OS_process_group_states"][pid]["os_state"].startswith("T")
                 for pid in ("54806", "67237", "67240")),
         "OLD_PAUSED_PROCESS_GROUP_CHANGED")
    observed, proof = previous.native.check()
    adapter = previous.adapter_for(observed, proof)
    official_snapshot = previous.stable_state(adapter, base)
    records = adapter.accepted_records(previous.T, base, official_snapshot)
    readback = {
        "official_months": ledger["current_months"], "official_keys": ledger["current_keys"],
        "planned_months": ledger["denominator_months"], "planned_keys": ledger["denominator_keys"],
        "fiscal_index": ledger["files"][GUARD.INDEX], "fiscal_transaction_files": ledger["files"],
        "fiscal_events": ledger["files"][GUARD.EVENTS]["path"], "prior_pair_formal": True,
        "prior_formal_receipt": ledger["wave17_formal_receipt"], "prior_terminal_readback": ledger["wave17_native"],
        "prior_same_lock_release": ledger["wave17_same_inode_release"],
        "prior_pair_formal_identity": ledger["wave17_recovery_identity"],
        "task_identity": queue["identity"], "original_state": queue["original_row"]["state"],
        "original_attempts": queue["original_row"]["compute_attempts"], "original_output": queue["original_output"],
        "original_attempt": queue["original_attempt_root"], "old_processes": queue["old_OS_process_group_states"],
        "previously_accepted": {key: item["recovery"]["independent_recovery_identity"] for key, item in records.items()},
    }
    raw = GUARD.capture(readback, previous.JOURNAL)
    return readback, raw, books.verify(source, readback, raw)


def frozen_bindings(report):
    policy, config, old, handle = frozen_controls()
    plan = handle["calculation_plan"]
    prepared = plan["prepared"]
    prior = A.read(source.WAVE17 / "STAGING.json")
    trace = report["prepared_inputs"]["wave17_actual_compute_trace"]
    actual = [row for row in map(json.loads, A.checked(trace).read_bytes().splitlines())
              if row["event"] == "PREPARED_RETURNED"]
    need(len(prepared) == len(actual) == len({p["path"] for p in prepared}) == 709
         and sum(p["bytes"] for p in prepared) == plan["read_once_prepared_bytes"] == 350760923
         and prepared == prior["prepared_manifest"]
         and {p["path"]: p for p in prepared} == {
             p["path"]: {k: p[k] for k in ("path", "bytes", "sha256")} for p in actual}
         and prior["policy"] == policy
         and plan["month_keys"] == KEYS and handle["effects"] is False, "FROZEN_PREPARED_SCOPE_DRIFT")
    for item in prepared:
        path = Path(item["path"])
        need(path.is_relative_to(A.ROOT) and path.resolve() == path and path.stat().st_size == item["bytes"],
             "PREPARED_PATH_OR_SIZE_CHANGED")
    expected = {}
    calendar = {}
    for period in PERIODS:
        month = report["frozen_months"][period]
        ready = handle["independent_ready"][period]
        row = source.bound(ready)["months"][period]
        need(month["B_ready"] == ready and row["expected_rows"] == month["B_expected_gzip_checksum"]
             and row["keys"] == month["sample_keys"] == 2916
             and row["source_count"] == 162 and row["native_count"] == 18
             and row["decision_at"] == month["decision_at"] == plan["months"][period]["decision_at"]
             and month["total_keys"] == plan["months"][period]["total_keys"] == source.EXPECTED[period],
             "FROZEN_MONTH_OR_B_SCOPE_DRIFT")
        A.checked(row["expected_rows"])
        expected[period] = {"ready": ready, "expected_rows": row["expected_rows"],
                            "frozen_key_sha256": row["expected_key_sha256"], "frozen_sample_count": row["keys"]}
        calendar[period] = {"decision_at": row["decision_at"], "keys": month["total_keys"]}
    native = report["native_preflight"]
    need(native["exit"] == 0 and native["stdout"] == source.bound(native["archived_stdout"])
         and native["stdout"]["ready"] == handle["independent_ready"] and native["stdout"]["scope"] == SCOPE
         and native["stdout"]["numeric_body_opens"] == 0 and native["stdout"]["keys"] == KEYS, "NATIVE_PREFLIGHT_DRIFT")
    return {
        "policy": policy, "producer": A.pin(R.frozen.ADAPTER / "entry.py"),
        "wrapper": A.pin(R.frozen.VERSIONED / "versioned.py"),
        "independent_adapter": A.pin(R.frozen.ADAPTER / "check_fiscal.py"),
        "comparator": config["adapter_controls"]["fiscal_comparator"], "readback_module": A.pin(READBACK),
        "calendar": calendar, "expected": expected, "prepared_manifest": prepared, "metadata_inputs": plan["inputs"],
        "caps": old.CAPS, "native_preflight": native["archived_stdout"],
        "prior_same_readset_trace": trace,
    }


def stage_value():
    source_ref = A.pin(SOURCE_REPORT)
    report = source.bound(source_ref)
    need(report["scope"] == SCOPE and not report["production_started"] and not report["formal_write"],
         "SOURCE_PREFLIGHT_SCOPE_OR_EFFECTS")
    live, _, append_proof = baseline()
    need(live["fiscal_transaction_files"] == report["official_fiscal"]["files"]
         and live["task_identity"] == report["frozen_scheduler_binding"]["identity"], "SOURCE_PREFLIGHT_BASELINE_DRIFT")
    custody = predecessor.terminal(source, resources())
    need(live["prior_formal_receipt"] == custody["wave17_formal"]
         and live["prior_terminal_readback"] == custody["wave17_native"]
         and live["prior_same_lock_release"] == custody["wave17_release"], "PREDECESSOR_BASELINE_CHANGED")
    return {
        "scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": 5832,
        "implementation": A.pin(CODE), "source_preflight": source_ref, "code": code_pins(),
        "shared_lock": custody["original_inode"], "baseline": live, "known_official_appends": append_proof,
        "predecessors": custody, "effects": False, "formal_write": False,
    } | frozen_bindings(report)


def staged(sha):
    ref = A.pin(STAGING)
    need(ref["sha256"] == sha, "STAGING_SHA_MISMATCH")
    saved = source.bound(ref)
    need(saved["scope"] == SCOPE and saved["periods"] == PERIODS, "WRONG_STAGED_SCOPE")
    need(saved["code"] == code_pins(), "STAGED_CODE_DRIFT")
    return saved, ref


def compare_baseline(saved, current, appends):
    need(current == saved["baseline"] and appends == saved["known_official_appends"], "STAGED_THREE_BOOK_BASELINE_DRIFT")


def verify_stage(sha):
    saved, ref = staged(sha)
    fresh = stage_value()
    compare_baseline(saved, fresh["baseline"], fresh["known_official_appends"])
    need(saved == fresh, "STAGED_CUSTODY_OR_FROZEN_INPUT_DRIFT")
    return saved, ref


def order_binding(saved, ref):
    return {
        "schema": ORDER_SCHEMA, "scope": SCOPE, "staging": ref,
        "queue_order": predecessor.CHAIN, "predecessors": saved["predecessors"],
        "shared_lock": saved["shared_lock"], "formal_files": saved["baseline"]["fiscal_transaction_files"],
        "task_identity": saved["baseline"]["task_identity"],
    }


def check_order(order, saved, ref, now=None, admitted_at=None):
    need(order["issuer_chat"] == predecessor.ISSUER and order["status"] == "RELEASED_FOR_THIS_SCOPE",
         "CONTROLLER_ORDER_NOT_AUTHORIZED")
    binding = order_binding(saved, ref)
    need(set(order) == set(binding) | {"issuer_chat", "status", "start_at", "end_at"}, "CONTROLLER_ORDER_SCHEMA")
    need(order["scope"] == SCOPE, "WRONG_ORDER_SCOPE")
    need(order["queue_order"] == binding["queue_order"] and order["predecessors"] == binding["predecessors"],
         "WRONG_ORDER_PREDECESSOR")
    need(order["formal_files"] == binding["formal_files"], "ORDER_THREE_BOOK_BASELINE_DRIFT")
    need(all(order[key] == value for key, value in binding.items()), "WRONG_ORDER_BINDING")
    start, end, observed, cross_done = map(datetime.fromisoformat, (
        order["start_at"], order["end_at"], admitted_at or now or A.now(),
        saved["predecessors"]["cross_release_at"]))
    need(all(t.utcoffset() is not None for t in (start, end, observed, cross_done))
         and cross_done <= start <= observed < end, "CONTROLLER_WINDOW_NOT_CURRENT")


def read_order(sha):
    need(sha is not None and ORDER.is_file(), "CONTROLLER_ORDER_REQUIRED_NO_LOCK_ATTEMPT")
    ref = A.pin(ORDER)
    need(ref["sha256"] == sha, "CONTROLLER_ORDER_SHA_MISMATCH")
    return source.bound(ref), ref


def fresh_output():
    need(not any(HOME.glob("run-*")) and not (HOME / "VERIFICATION.json").exists(),
         "ORIGINAL_ATTEMPT_OR_OUTPUT_ALREADY_EXISTS_PRESERVE")


def pre_admission(stage_sha, order_sha):
    order, order_ref = read_order(order_sha)
    saved, staged_ref = staged(stage_sha)
    check_order(order, saved, staged_ref)
    fresh_output()
    available(resources(), saved)
    saved, staged_ref = verify_stage(stage_sha)
    check_order(order, saved, staged_ref)
    available(resources(), saved)
    return saved, staged_ref, order, order_ref


# Use the exact prior B function with the Wave18 scope and output variables.
check = FunctionType(R.check.__code__, R.check.__globals__ | {
    "frozen_controls": frozen_controls, "RUN": RUN, "OUT": OUT, "SCOPE": SCOPE, "KEYS": KEYS, "PERIODS": PERIODS,
})


def child(phase, fd, stage_sha):
    need(phase in ("compute", "check"), "INVALID_NATIVE_PHASE")
    admission = A.read(RUN / "admission.json")
    need(os.getppid() == admission["pid"] and A.process_identity(os.getppid()) == tuple(admission["parent_identity"]),
         "ACTUAL_WAVE18_PARENT_REQUIRED")
    current = A.process_identity(os.getpid())
    need(current and current[0] == os.getpgid(0) == os.getpid(), "NATIVE_PROCESS_IDENTITY_REQUIRED")
    need(A.process_identity(admission["pid"]) == tuple(admission["parent_identity"]),
         "ACTUAL_WAVE18_PARENT_LOST")
    saved, ref = staged(stage_sha)
    order, order_ref = read_order(admission["predecessors"]["controller_order_receipt"]["sha256"])
    need(admission["staged"] == ref and admission["predecessors"]["controller_order_receipt"] == order_ref,
         "NATIVE_ADMISSION_ORDER_DRIFT")
    check_order(order, saved, ref, admitted_at=admission["at"])
    stat = os.fstat(fd)
    lock = saved["shared_lock"]
    need((stat.st_dev, stat.st_ino) == (lock["device"], lock["inode"])
         == (admission["lock_device"], admission["lock_inode"]) and lock == R.lock_ref(),
         "NATIVE_INHERITED_INODE_MISMATCH")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    save(RUN / f"{phase}.identity.json", {
        "at": A.now(), "pid": os.getpid(), "ppid": os.getppid(), "pgid": current[0], "start_identity": current[1],
        "inherited_lock_device": stat.st_dev, "inherited_lock_inode": stat.st_ino, "staged_sha256": stage_sha,
    })
    if phase == "compute":
        policy_ref, policy, _, _ = frozen_controls()
        R.frozen.ORIGINAL.fiscal_run(policy_ref, policy, SCOPE, OUT)
    else:
        check(saved)


def actual_dispatch(staged_ref, order_ref):
    path = BOARD / "LAUNCH.json"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            launch = A.read(path)
            break
        except (FileNotFoundError, json.JSONDecodeError):
            time.sleep(0.05)
    else:
        raise Rejected("ACTUAL_CONTROLLER_LAUNCH_RECEIPT_REQUIRED")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE
         and launch["pid"] == os.getpid() and launch["identity"] == list(A.process_identity(os.getpid()))
         and launch["dispatcher_pid"] == os.getppid()
         and launch["staged"] == staged_ref and launch["order"] == order_ref,
         "ACTUAL_CONTROLLER_LAUNCH_IDENTITY_MISMATCH")


def run(stage_sha, order_sha):
    saved, staged_ref, order, order_ref = pre_admission(stage_sha, order_sha)
    actual_dispatch(staged_ref, order_ref)
    with A.HEAVY.open("rb") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise Rejected("ORIGINAL_FLOCK_BUSY") from exc
        st = os.fstat(lock.fileno())
        expected = saved["shared_lock"]
        need((st.st_dev, st.st_ino) == (expected["device"], expected["inode"])
             and expected == R.lock_ref(), "LOCK_INODE_REPLACED")
        before, before_bytes, appends = baseline()
        compare_baseline(saved, before, appends)
        need(predecessor.terminal(source, resources()) == saved["predecessors"], "PREDECESSOR_CHANGED_UNDER_LOCK")
        need(read_order(order_sha) == (order, order_ref), "CONTROLLER_ORDER_CHANGED_UNDER_LOCK")
        fresh_output()
        started = A.now()
        check_order(order, saved, staged_ref, now=started)
        need(R.memory_available() >= saved["caps"]["rss_bytes"]
             and shutil.disk_usage(HOME).free >= saved["caps"]["disk_reserve_bytes"] + saved["caps"]["output_bytes"],
             "ORIGINAL_RESOURCE_FLOOR")
        RUN.mkdir()
        archive = FunctionType(R.archive_progress.__code__, R.archive_progress.__globals__ | {"RUN": RUN})
        progress = archive("admitted_progress.json", before_bytes)
        save(RUN / "admission.json", {
            "at": started, "pid": os.getpid(), "parent_identity": list(A.process_identity(os.getpid())),
            "code": A.pin(CODE), "staged": staged_ref, "readback": before, "progress_raw": progress,
            "lock_device": st.st_dev, "lock_inode": st.st_ino,
            "predecessors": {"ready": True, "controller_order_receipt": order_ref,
                             "queue_predecessors": saved["predecessors"]},
        })
        supervisor = load("_wave18_original_phase_supervisor", SUPERVISOR, PINNED_CODE[SUPERVISOR])
        supervisor.RUN, supervisor.CODE = RUN, CODE
        for phase in ("compute", "check"):
            if supervisor.launch(phase, lock, stage_sha):
                return 1
        closing, after_bytes, appends = baseline()
        compare_baseline(saved, closing, appends)
        save(RUN / "final_live_readback.json", closing)
        transition = GUARD.prove(before, closing, before_bytes, after_bytes, releases={}, started=started, ended=A.now())
        transition.update(admitted_progress=progress, closing_progress=archive("closing_progress.json", after_bytes),
                          prior_formal_appends=appends)
        transition_ref = save(RUN / "publication_baseline.json", transition)
        ENGINE.publish(sys.modules[__name__], lease_fd=lock.fileno(), transition=transition_ref)
    return 0


def dispatch(stage_sha, order_sha):
    _, staged_ref, _, order_ref = pre_admission(stage_sha, order_sha)
    BOARD.mkdir()
    cmd = [str(A.PYTHON), "-B", "-u", str(CODE), "run", stage_sha, order_sha]
    with (BOARD / "native.stdout").open("xb") as stdout, (BOARD / "native.stderr").open("xb") as stderr:
        started = A.now()
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, start_new_session=True)
        launch = None
        try:
            identity = A.process_identity(proc.pid)
            need(identity is not None, "ACTUAL_WAVE18_LAUNCH_IDENTITY_MISSING")
            launch = save(BOARD / "LAUNCH.json", {"at": started, "scope": SCOPE, "source": "ACTUAL_CHILD_LAUNCH",
                          "pid": proc.pid, "identity": list(identity), "argv": cmd, "dispatcher_pid": os.getpid(),
                          "staged": staged_ref, "order": order_ref})
        finally:
            status = proc.wait()
            ended = A.now()
            print(json.dumps(save(BOARD / "WAIT.json", {"at": ended, "scope": SCOPE, "source": "ACTUAL_PARENT_WAIT",
                "pid": proc.pid, "native_exit": status, "launch": launch, "stdout": A.pin(BOARD / "native.stdout"),
                "stderr": A.pin(BOARD / "native.stderr")}), ensure_ascii=False), flush=True)
    return status


def terminal_readback():
    wait_path = BOARD / "WAIT.json"
    need(wait_path.is_file(), "ACTUAL_WAVE18_PARENT_WAIT_REQUIRED")
    wait = A.read(wait_path)
    need(wait["scope"] == SCOPE and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0,
         "FAILED_NATIVE_PARENT_PRESERVE_ATTEMPT")
    launch = source.bound(wait["launch"])
    admission = A.read(RUN / "admission.json")
    need(A.checked(wait["launch"]) == BOARD / "LAUNCH.json"
         and A.checked(wait["stdout"]) == BOARD / "native.stdout" and A.checked(wait["stderr"]) == BOARD / "native.stderr"
         and launch["argv"] == [str(A.PYTHON), "-B", "-u", str(CODE), "run",
                                launch["staged"]["sha256"], launch["order"]["sha256"]]
         and launch["scope"] == SCOPE and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["pid"] == wait["pid"] == admission["pid"]
         and launch["identity"] == admission["parent_identity"]
         and launch["staged"] == admission["staged"] and launch["order"] == admission["predecessors"]["controller_order_receipt"],
         "ACTUAL_WAVE18_PARENT_CUSTODY_MISMATCH")
    proof_ref = A.pin(HOME / "VERIFICATION.json")
    proof = source.bound(proof_ref)
    transition = source.bound(proof["publication_baseline"])
    validated = ENGINE.verify_completed(sys.modules[__name__], transition)
    protected = {k: proof[k] for k in ("publication_baseline", "shared_lock", "verification_published_under_shared_flock")}
    need(protected["verification_published_under_shared_flock"] is True
         and proof == validated | protected | {"at": proof["at"]} and proof["shared_lock"] == R.lock_ref(),
         "WAVE18_SAFE_PUBLICATION_READBACK_MISMATCH")
    native = proof["native"]
    pids = {wait["pid"], *(row["pid"] for row in native.values())}
    clocks = [launch["at"], admission["at"], native["compute"]["started"], native["compute"]["exited"],
              native["check"]["started"], native["check"]["exited"], proof["at"], wait["at"]]
    times = [datetime.fromisoformat(t) for t in clocks]
    need(len(pids) == 3 and times == sorted(times)
         and all(row["ppid"] == wait["pid"] and A.process_identity(row["pid"]) != (row["pgid"], row["start_identity"])
                 for row in native.values())
         and A.process_identity(wait["pid"]) != tuple(launch["identity"])
         and pids.isdisjoint(resources()["open_descriptor_pids"]), "WAVE18_ACTUAL_INODE_RELEASE_UNPROVED")
    return {"status": "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK", "scope": SCOPE,
            "production_verification": proof_ref, "parent_actual_wait": A.pin(wait_path),
            "parent_exit_code": 0, "native": native, "published_under_same_inode": proof["shared_lock"],
            "wave_pids_absent_from_same_inode": sorted(pids), "keys": proof["keys"],
            "fixed_samples": proof["prespecified_samples"], "formal_posted": False}


def controller_release():
    """Control-room step after the actual child waits and successful parent wait."""
    proof = terminal_readback()
    path = BOARD / "SAME_INODE_RELEASE.json"
    lock_ref = proof["published_under_same_inode"]
    need(not path.exists() and R.lock_ref() == lock_ref and not resources()["open_descriptor_pids"],
         "ORIGINAL_INODE_BUSY_OR_RELEASE_ALREADY_RECORDED")
    with A.HEAVY.open("rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        held = os.fstat(lock.fileno())
        need((held.st_dev, held.st_ino) == (lock_ref["device"], lock_ref["inode"]) and R.lock_ref() == lock_ref,
             "SAME_INODE_RELEASE_MISMATCH")
        acquired = A.now()
    return save(path, lock_ref | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
        "native_parent_wait": proof["parent_actual_wait"], "production_verification": proof["production_verification"],
        "acquired_at": acquired, "closed_at": A.now(), "acquired": True, "closed": True})


def main(argv):
    need(__debug__, "UNOPTIMIZED_PYTHON_REQUIRED")
    match argv:
        case ["stage"]:
            fresh_output()
            view = save(STAGING, stage_value())
        case ["verify-stage", sha]:
            saved, ref = verify_stage(sha)
            view = {"status": "REVIEW_ONLY", "order_binding": order_binding(saved, ref),
                    "production_started": False, "lock_attempted": False}
        case ["resources"]:
            view = resources()
        case ["controller-preflight", stage_sha, order_sha]:
            _, _, _, order_ref = pre_admission(stage_sha, order_sha)
            view = {"status": "AUTHORIZED_PREFLIGHT_ONLY", "order": order_ref,
                    "production_started": False, "lock_attempted": False}
        case ["run" | "dispatch" | "controller-preflight", _]:
            raise Rejected("CONTROLLER_ORDER_REQUIRED_NO_LOCK_ATTEMPT")
        case ["run", stage_sha, order_sha]:
            return run(stage_sha, order_sha)
        case ["dispatch", stage_sha, order_sha]:
            return dispatch(stage_sha, order_sha)
        case ["child", phase, fd, sha]:
            child(phase, int(fd), sha)
            return 0
        case ["terminal-readback"]:
            view = terminal_readback()
        case ["controller-release"]:
            view = controller_release()
        case _:
            raise Rejected("USAGE_stage_verify-stage_resources_controller-preflight_dispatch_terminal-readback_controller-release")
    print(json.dumps(view, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        result = main(sys.argv[1:])
    except (AssertionError, KeyError, OSError, TypeError, ValueError) as exc:
        # The caller must consult actual launch/phase receipts on a post-admission failure.
        print(json.dumps({"status": "REFUSED_OR_FAILED", "scope": SCOPE,
                          "reason": str(exc) or type(exc).__name__, "attempt_exists": RUN.exists()}, ensure_ascii=False),
              file=sys.stderr)
        result = 75
    raise SystemExit(result)
