"""Single frozen 123136/2014 original A then B under an inherited coordinator descriptor."""
import argparse
import ast
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from tempfile import NamedTemporaryFile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import contract as C
import predecessor as P

HERE, ROOT = C.HERE, C.PROJECT
E = HERE / "controller.py"
PY = ROOT / ".venv-qlib/bin/python"
ATTEMPT = HERE / "attempt-001"
OWNER, BOARD = ATTEMPT / "native_123136_2014", ATTEMPT / "controller_launch"
AUTH, SLOT = ATTEMPT / "A_SOURCE_AUTHORITY.json", ATTEMPT / "SLOT.json"
PHASE_SOURCE = C.GENERIC.parent / "fiscal_partial_recovery/supervise.py"
PHASE_SHA = "02f114ff76245b698ee5576ef38d73cc03ecec4a601d6c0518c3499d49045025"
RELEASE_SOURCE = C.LANES / "monthly/wave32_candidate/moderator_follow_candidate/follow.py"
RELEASE_SHA = "680e9a670bf21a020e7f440f92e0c3c973f523db3bd7db4d0a398475aee78dae"
need, pin, read, exact = C.need, C.pin, C.read, C.exact
timestamp, zero = P.timestamp, P.zero
LOCK = C.LOCK


def now():
    return datetime.now(timezone.utc)


def command(*args):
    return [str(PY), "-I", "-B", "-u", str(E), *map(str, args)]


def coordinator():
    need(os.environ.get("CODEX_THREAD_ID") == C.ISSUER, "EXACT_ORIGINAL_CONTROLLER_CHAT_REQUIRED")


def phase_resources():
    pressure = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                              check=True, text=True, capture_output=True, timeout=5)
    if pressure.stdout.strip() != "1" or shutil.disk_usage(HERE).free < (8 << 30) + C.MAX_OUTPUT:
        raise C.Pending("WAIT_ORIGINAL_SINGLE_LANE_HOST_CAPACITY")


def source(path, digest, function, replacements=(), extra=None):
    need(pin(path)["sha256"] == digest, "ORIGINAL_SUPERVISOR_SOURCE_DRIFT")
    raw = path.read_text()
    node, = (item for item in ast.parse(raw).body if isinstance(item, ast.FunctionDef) and item.name == function)
    code = ast.get_source_segment(raw, node)
    for old, new in replacements:
        need(code.count(old) == 1, "ORIGINAL_PARAMETER_SITE_CHANGED:" + old)
        code = code.replace(old, new)
    namespace = globals() | (extra or {})
    exec(compile(code, str(path), "exec"), namespace)
    return namespace[function]


def release_policy():
    publish_bytes = source(RELEASE_SOURCE, RELEASE_SHA, "publish_bytes")
    publish = source(RELEASE_SOURCE, RELEASE_SHA, "publish", extra={"publish_bytes": publish_bytes})
    return source(RELEASE_SOURCE, RELEASE_SHA, "release_once", extra={
        "REAL_LOCK": LOCK, "publish": publish, "Pending": C.Pending,
    })


def grant_template(expected):
    return {
        "schema": "TECH265_EXACT_SINGLE_NATIVE_A_PREPARED_BODY_ROLE_V1", "controller_chat": C.ISSUER,
        "scope": C.SCOPE, "owner": str(OWNER), "entry": pin(E),
        "role": "ORIGINAL_COMPUTE_A_PREPARED_LOCAL_ONLY_THEN_ORIGINAL_COLD_B",
        "allow_raw_archive": False, "allow_other_market_inputs": False, "allow_network": False,
        "allow_formal_post": False, "allow_B_prepared_body": False,
        "allowed_A_initial_parts": expected["d74"], "A_subsequent_prepared_body_reads": 0,
        "public_calendar": expected["calendar"], "original_expected": expected["inherited_oracle"],
        "max_output": C.MAX_OUTPUT, "max_A_segments": 6, "max_keys": C.KEYS, "frozen_B_samples": 12,
    }


def verify_user_source(evidence):
    prior = read(C.HERE.parent / "bucket00_2014_expected_candidate/CONTROLLER_LOCAL_D74_ROLE_AUTHORITY_003.json")
    transcript = Path(evidence["path"])
    line = evidence["line"]
    need(evidence["path"] == prior["actual_user_goal_evidence"]["path"] and transcript.resolve() == transcript
         and type(line) is int and line > max(ref["line"] for ref in prior["actual_user_goal_evidence"]["pins"]),
         "CURRENT_USER_SOURCE_MUST_BE_LATER_IN_EXACT_ORIGINAL_CHAT")
    with transcript.open("rb") as stream:
        for number, raw in enumerate(stream, 1):
            if number == line:
                payload = json.loads(raw)
                need(sha256(raw.rstrip(b"\r\n")).hexdigest() == evidence["sha256"]
                     and payload["type"] == "response_item" and payload["payload"]["type"] == "message"
                     and payload["payload"]["role"] == "user", "EXACT_CURRENT_NATIVE_USER_MESSAGE_REQUIRED")
                return
    raise C.Pending("WAIT_NATIVE_USER_MESSAGE_FOR_A_PREPARED_SOURCE_APPROVAL")


def grant(expected, *, live):
    if not AUTH.is_file():
        raise C.Pending("WAIT_EXACT_SEPARATE_ORIGINAL_A_D74_ROLE_APPROVAL")
    ref = pin(AUTH)
    body = exact(ref, AUTH)
    verify_user_source(body["actual_user_authority"])
    need(body == grant_template(expected) | {"actual_user_authority": body["actual_user_authority"],
         "issued_at": body["issued_at"], "expires_at": body["expires_at"]}, "EXACT_A_PREPARED_ROLE_REQUIRED")
    start, end = timestamp(body["issued_at"]), timestamp(body["expires_at"])
    need(start < end and (not live or start <= now() < end), "A_PREPARED_ROLE_WINDOW_REQUIRED")
    return ref


def fields(expected, *, live):
    prior = P.validate()
    phase_resources()
    return {"schema": "TECH265_SINGLE_123136_2014_GOVERNED_SLOT_V1", "scope": C.SCOPE, "controller_chat": C.ISSUER,
            "predecessor": prior, "a_source_authority": grant(expected, live=live),
            "owner": str(OWNER), "entry": pin(E), "contract": pin(HERE / "contract.py"),
            "prior_reader": pin(HERE / "predecessor.py"), "phase_driver": pin(PHASE_SOURCE),
            "close_driver": pin(RELEASE_SOURCE), "independent_oracle": expected["inherited_oracle"],
            "observations": 252, "keys": C.KEYS, "fixed_samples": 12, "formal_credit": 0}


def slot(digest, expected, *, live, check_current):
    ref = pin(SLOT)
    need(ref["sha256"] == digest, "AUTHENTIC_EXACT_SLOT_SHA_REQUIRED")
    body = exact(ref, SLOT)
    claimed = {k: value for k, value in body.items() if k not in {"start_at", "end_at"}}
    need(claimed["entry"] == pin(E) and claimed["scope"] == C.SCOPE and claimed["owner"] == str(OWNER)
         and claimed["controller_chat"] == C.ISSUER and claimed["a_source_authority"] == grant(expected, live=False)
         and claimed["contract"] == pin(HERE / "contract.py") and claimed["prior_reader"] == pin(HERE / "predecessor.py")
         and claimed["phase_driver"] == pin(PHASE_SOURCE) and claimed["close_driver"] == pin(RELEASE_SOURCE),
         "LIVE_SLOT_CODE_OR_SCOPE_DRIFT")
    if check_current:
        need(claimed == fields(expected, live=live), "RESERVED_PREDECESSORS_OR_ROLE_AUTHORITY_DRIFT")
    start, end = timestamp(body["start_at"]), timestamp(body["end_at"])
    approved = read(AUTH)
    need(timestamp(body["predecessor"]["minimum_start"]) <= start < end <= start + timedelta(minutes=30)
         and timestamp(approved["issued_at"]) <= start < end <= timestamp(approved["expires_at"])
         and (not live or start <= now() < end), "SHORT_WINDOW_AFTER_ACTUAL_WAVE29_REQUIRED")
    return ref, body


def descriptor(fd, inode):
    info, named = os.fstat(fd), LOCK.lstat()
    need(fd >= 3 and not LOCK.is_symlink() and (info.st_dev, info.st_ino) == (named.st_dev, named.st_ino)
         and inode == {"path": str(LOCK), "device": info.st_dev, "inode": info.st_ino},
         "INHERITED_COORDINATOR_INODE_REQUIRED")


def supervised_phase(owner, role, task, argv, fd):
    sys.path.insert(0, str(C.FACTOR / "本地自动流水线_2026-12-03/scheduler_v2"))
    from processes import group_rss, process_identity
    original = source(PHASE_SOURCE, PHASE_SHA, "phase", replacements=[
        ("cap=(3 if kind=='compute' else 2)*(1<<30)", "cap=1<<30"),
        ("command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]",
         "command=PHASE_ARGV"),
        ("start_new_session=True)", "start_new_session=True,pass_fds=(PHASE_FD,),cwd=ROOT)"),
    ], extra={"HERE": owner, "PHASE_ARGV": argv, "PHASE_FD": fd, "group_rss": group_rss,
              "process_identity": process_identity})
    original(task, role)
    return phase_readback(owner, role, task)


def phase_readback(owner, role, task):
    board = owner / "native" / task
    child = read(board / (role + ".exit.json"))
    launch = read(board / (role + ".launch.json"))
    need(child["source"] == "OWN_SUBPROCESS_WAIT" and zero(child["native_exit"]) and child["reason"] is None
         and child["pid"] == launch["pid"] and child["identity"] == launch["identity"]
         and launch["rss_cap"] == 1 << 30 and child["peak_sampled_rss"] <= (1 << 30), "ORIGINAL_NATIVE_PHASE_NOT_PASSED")
    return {"role": role, "task": task, "pid": child["pid"], "launch": pin(board / (role + ".launch.json")),
            "wait": pin(board / (role + ".exit.json")), "log": pin(board / (role + ".log"))}


def execute_phases(run_phase, result, verify_b):
    completed, previous = [], 0
    for segment in range(1, 7):
        task = f"{C.NATIVE}_segment{segment:03d}"
        completed.append(run_phase("compute", task))
        record = result(task)
        nblocks = min(12, 63 - previous)
        need(record["published"] == nblocks and record["keys"] == (previous + nblocks) * 4 * 316
             and record["complete"] is (segment == 6), "ORIGINAL_A_SEGMENT_KEYS_OR_BOUNDARY_CHANGED")
        previous += nblocks
    completed.append(run_phase("check", str(C.NATIVE)))
    return completed, verify_b()


def checked_b(owner):
    check = owner / f"CHECK_{C.NATIVE}.json"
    result = read(check)
    declared = {"structure": {"mode": "full", "checked": C.KEYS, "expected": C.KEYS, "differences": 0},
                "numeric": {"mode": "prespecified_sample", "checked": 12, "expected": 12, "differences": 0}}
    ready_path = owner / "runs" / str(C.NATIVE) / "READY.json"
    ready = exact(result["ready"], ready_path)
    own = owner / "runs" / str(C.NATIVE) / str(C.NATIVE)
    native = exact(ready["natives"][0], own / "READY.json")
    need(result["status"] == "2014_BUCKET0_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED"
         and result["native"] == C.NATIVE and result["expected"] == pin(owner / "EXPECTED_READY.json")
         and result["counts"] == declared and result["full_history_complete"] is False
         and result["efficacy_authorized"] is False and result["effects"] is False
         and (ready["keys"], native["keys"], len(native["blocks"])) == (C.KEYS, C.KEYS, 63),
         "ORIGINAL_B_FULL_STRUCTURE_AND_12_SAMPLES_REQUIRED")
    days = read(owner / "TARGETS.json")["targets"][str(C.NATIVE)]
    for off, ref in zip(range(248, -1, -4), native["blocks"], strict=True):
        commit = exact(ref, own / f"block_{off:03d}/COMMIT.json")
        need(commit["native"] == C.NATIVE and commit["dates"] == days[off:off + 4]
             and commit["keys"] == 1264, "ORIGINAL_COMMITTED_OWNER_SCOPE_DRIFT")
    return {"check": pin(check), "ready": result["ready"], "committed_blocks": 63, "structure_keys": C.KEYS,
            "fixed_finite_samples": 12, "abs_rel_tolerance": {"abs": 1e-12, "rel": 1e-12},
            "all_keys_independent_arithmetic": False, "formal_credit": 0}


def phase_process(digest, fd, role, task):
    settings = C.expectation()
    slot_ref, signed = slot(digest, settings, live=False, check_current=False)
    descriptor(fd, signed["predecessor"]["same_inode"])
    start = read(BOARD / "LAUNCH.json")
    intent = read(OWNER / "native" / task / "INTENT.json")
    is_compute = role == "compute"
    need((is_compute and task in {f"{C.NATIVE}_segment{i:03d}" for i in range(1, 7)}
          or role == "check" and task == str(C.NATIVE))
         and intent["parent_pid"] == start["pid"] == os.getppid() and start["slot"] == slot_ref
         and intent["argv"] == command("phase", digest, fd, role, task), "EXACT_RUNNING_NATIVE_SUPERVISOR_REQUIRED")
    first = task == f"{C.NATIVE}_segment001"
    reads, allowed = C.install_role_guard(OWNER, settings, role, first=first)
    adapter = C.original_adapter(OWNER)
    if is_compute:
        result = adapter.compute(C.NATIVE)
    else:
        result = adapter.check(C.NATIVE, allow_empty=False)
    need(set(reads) == allowed and len(reads) == len(allowed), "ORIGINAL_ROLE_ACTUAL_D74_OPEN_SET_CHANGED")
    if is_compute:
        native_reads = result["opens"]
        need(native_reads == (settings["d74"] if first else []), "ORIGINAL_A_PREPARED_BODY_LEDGER_CHANGED")
    return {"source": "EXACT_ORIGINAL_NATIVE_ROLE_RETURNED", "role": role, "task": task, "pid": os.getpid(),
            "scope": C.SCOPE, "d74_open_paths": list(map(str, reads)), "result": result}


def last_json(path):
    lines = path.read_text().splitlines()
    need(bool(lines), "NATIVE_OUTPUT_MISSING")
    return json.loads(lines[-1])


def original_parent(digest, fd):
    expected = C.expectation()
    ref, signed = slot(digest, expected, live=True, check_current=True)
    descriptor(fd, signed["predecessor"]["same_inode"])
    deadline = time.monotonic() + 8
    while not (BOARD / "LAUNCH.json").is_file() and time.monotonic() < deadline:
        time.sleep(.02)
    launch = read(BOARD / "LAUNCH.json")
    need(launch["pid"] == os.getpid() and launch["dispatcher_pid"] == os.getppid()
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["slot"] == ref
         and launch["argv"] == command("native-parent", digest, fd)
         and launch["inherited_exclusive_inode"] == signed["predecessor"]["same_inode"],
         "ACTUAL_ORIGINAL_CONTROLLER_PARENT_LAUNCH_REQUIRED")
    C.bind_owner(OWNER, expected, signed["a_source_authority"])
    receipts = {}

    def run_phase(role, task):
        board = OWNER / "native" / task
        board.mkdir(parents=True)
        argv = command("phase", digest, fd, role, task)
        intent = C.save(board / "INTENT.json", {"parent_pid": os.getpid(), "argv": argv, "slot": ref})
        observed = supervised_phase(OWNER, role, task, argv, fd)
        body = last_json(Path(observed["log"]["path"]))
        launch = exact(observed["launch"], board / (role + ".launch.json"))
        need(body["source"] == "EXACT_ORIGINAL_NATIVE_ROLE_RETURNED"
             and body["pid"] == observed["pid"] and body["scope"] == C.SCOPE and body["role"] == role
             and body["task"] == task and launch["argv"] == argv, "ORIGINAL_ROLE_COMMAND_OR_AUDIT_MISMATCH")
        receipts[task] = body["result"]
        return observed | {"intent": intent, "d74_open_paths": body["d74_open_paths"]}

    phases, checked = execute_phases(run_phase, receipts.__getitem__, lambda: checked_b(OWNER))
    return {"status": "ACTUAL_ORIGINAL_A_AND_B_PASSED", "scope": C.SCOPE, "slot": ref,
            "phases": phases, "checked": checked, "same_inode": signed["predecessor"]["same_inode"],
            "formal_credit": 0}


def attach(digest, fd):
    coordinator()
    expected = C.expectation()
    ref, signed = slot(digest, expected, live=True, check_current=True)
    descriptor(fd, signed["predecessor"]["same_inode"])
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    need(not os.path.lexists(BOARD) and not os.path.lexists(OWNER), "EXISTING_ATTEMPT_PRESERVED")
    BOARD.mkdir()
    argv = command("native-parent", digest, fd)
    stdout, stderr = BOARD / "native.stdout", BOARD / "native.stderr"
    env = os.environ | {name: "2" for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                                              "ARROW_NUM_THREADS", "VECLIB_MAXIMUM_THREADS")}
    with stdout.open("xb") as out, stderr.open("xb") as err:
        with subprocess.Popen(argv, cwd=ROOT, stdout=out, stderr=err, start_new_session=True, pass_fds=(fd,), env=env) as child:
            launch = C.save(BOARD / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid,
                 "dispatcher_pid": os.getpid(), "slot": ref, "argv": argv, "scope": C.SCOPE, "at": now().isoformat(),
                 "inherited_exclusive_inode": signed["predecessor"]["same_inode"]})
            code = child.wait()
    waited = C.save(BOARD / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "launch": launch,
                  "native_exit": code, "stdout": pin(stdout), "stderr": pin(stderr), "scope": C.SCOPE, "at": now().isoformat()})
    return {"status": "ACTUAL_PARENT_WAIT_PUBLISHED", "scope": C.SCOPE, "parent_wait": waited,
            "native_exit": code, "formal_credit": 0}, code


def close(digest):
    coordinator()
    expected = C.expectation()
    ref, signed = slot(digest, expected, live=False, check_current=False)
    wait_path = BOARD / "WAIT.json"
    if not wait_path.is_file():
        raise C.Pending("WAIT_ACTUAL_NATIVE_PARENT_EXIT")
    waited, wait = pin(wait_path), read(wait_path)
    launch = exact(wait["launch"], BOARD / "LAUNCH.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["pid"] == launch["pid"] and wait["scope"] == launch["scope"] == C.SCOPE and launch["slot"] == ref
         and pin(BOARD / "native.stdout") == wait["stdout"] and pin(BOARD / "native.stderr") == wait["stderr"]
         and type(wait["native_exit"]) is int and timestamp(launch["at"]) <= timestamp(wait["at"]),
         "ACTUAL_TERMINAL_RECEIPT_CHANGED")
    inode = signed["predecessor"]["same_inode"]
    if zero(wait["native_exit"]):
        result = last_json(BOARD / "native.stdout")
        sequence = [("compute", f"{C.NATIVE}_segment{i:03d}") for i in range(1, 7)] + [("check", str(C.NATIVE))]
        phases = [phase_readback(OWNER, role, task) for role, task in sequence]
        need(result["status"] == "ACTUAL_ORIGINAL_A_AND_B_PASSED" and result["slot"] == ref and result["scope"] == C.SCOPE
             and result["same_inode"] == inode and result["checked"] == checked_b(OWNER)
             and [{k: item[k] for k in phase} for item, phase in zip(result["phases"], phases, strict=True)] == phases,
             "ORIGINAL_A_B_READBACK_DRIFT")
        for index, item in enumerate(result["phases"]):
            path = OWNER / "native" / item["task"] / "INTENT.json"
            intent = exact(item["intent"], path)
            need(intent["parent_pid"] == wait["pid"] and intent["slot"] == ref
                 and item["d74_open_paths"] == ([ref["path"] for ref in expected["d74"]] if index == 0 else []),
                 "ORIGINAL_ROLE_READBACK_DRIFT")
    else:
        result = {"status": "ACTUAL_NATIVE_FAILURE_PRESERVED", "scope": C.SCOPE, "native_exit": wait["native_exit"],
                  "slot": ref, "formal_credit": 0}
    result_path = BOARD / "RESULT.json"
    result_ref = pin(result_path) if result_path.is_file() else C.save(result_path, result)
    need(exact(result_ref, result_path) == result, "ORIGINAL_OUTER_RESULT_CHANGED")
    closure = release_policy()(BOARD, waited, result_ref,
        {"lock": inode["path"], "device": inode["device"], "inode": inode["inode"]}, budget=10)
    final = {"status": "ACTUAL_123136_2014_ORIGINAL_A_B_SAME_INODE_CLOSED" if zero(wait["native_exit"]) else
             "ACTUAL_123136_2014_NATIVE_FAILURE_SAME_INODE_CLOSED",
             "scope": C.SCOPE, "parent_wait": waited, "result": result_ref,
             "same_inode_release": closure, "formal_credit": 0}
    saved = BOARD / "FINAL_READBACK.json"
    need(exact(pin(saved), saved) == final if saved.is_file() else bool(C.save(saved, final)), "FINAL_READBACK_DRIFT")
    return final, wait["native_exit"]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("preview", "authority-template", "slot-template", "attach", "close", "native-parent", "phase"))
    cli.add_argument("args", nargs="*")
    args = cli.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_EXACT_ISOLATED_ORIGINAL_ENVIRONMENT")
    mode, values = args.mode, args.args
    if mode in {"preview", "authority-template", "slot-template"}:
        need(not values, "NO_LOCK_OR_AUTHORIZATION_ARGUMENT_IN_METADATA_MODE")
        expected = C.expectation()
        template = grant_template(expected)
        if mode == "authority-template":
            return {"status": "EXACT_A_ROLE_TEMPLATE_UNSIGNED", "approval_required": True, "role_fields": template,
                    "scope": C.SCOPE, "lock_opened": False, "source_body_opened": False}, 0
        desired = fields(expected, live=True)
        return {"status": "UNSIGNED_ORIGINAL_SINGLE_NATIVE_SLOT_FIELDS", "slot_fields": desired,
                "slot_path": str(SLOT), "scope": C.SCOPE, "lock_opened": False, "source_body_opened": False}, 0
    if mode == "close":
        need(len(values) == 1, "CLOSE_AFTER_CONTROLLER_HAS_RELEASED_OWN_DESCRIPTOR")
        return close(values[0])
    if mode == "phase":
        need(len(values) == 4, "EXACT_PHASE_ARGUMENTS_REQUIRED")
        return phase_process(values[0], int(values[1]), values[2], values[3]), 0
    need(len(values) == 2, "EXACT_SLOT_HASH_AND_INHERITED_DESCRIPTOR_REQUIRED")
    if mode == "attach":
        return attach(values[0], int(values[1]))
    return original_parent(values[0], int(values[1])), 0


if __name__ == "__main__":
    try:
        answer, exit_code = main()
    except (C.Pending, BlockingIOError) as error:
        answer, exit_code = {"status": "WAITING_NO_COMPUTE", "reason": str(error), "formal_credit": 0}, 75
    except (ValueError, OSError, KeyError, AssertionError, TypeError, subprocess.SubprocessError) as error:
        answer, exit_code = {"status": "REJECTED_OR_FAILURE_PRESERVED", "reason": str(error), "formal_credit": 0}, 2
    print(json.dumps(answer, ensure_ascii=False), flush=True)
    raise SystemExit(exit_code)
