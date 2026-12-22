"""Read the exact production old-window proof before permitting a fresh PRICE77 order."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import audit

HERE = audit.HERE
LANES = HERE.parents[1]
LOCK = LANES / "v12-heavy.lock"
OLD = HERE.with_name("recursive77_existing_endpoint_audit")
BOARD = OLD / "original_resume_dispatch"
ORIGINAL = OLD / "resume_pair.py"
RELEASE_DRIVER = OLD / "read_resume_release.py"
OLD_GATE = OLD / "ORIGINAL_RESUME_GATE.json"
SHA = "3185ce4a3927407bebd0245572a49762d0e6c712fe2c88b0ee772ca7c5f61753"
RELEASE_SHA = "e1927cf21ab45c036ae901d0c5623fe792ba7be7cd3b8615be31cef4c6ca5479"
CANDIDATE = HERE / "CANDIDATE.json"
CANDIDATE_SHA = "2c2e8f2ebe8965159a27f3b34d91b4b2738f3a6060ac976b38e355107b67fcdf"
CENSUS = HERE / "audit.py"
CENSUS_SHA = "0c660e5b513d3056344ae73ecf237c1c50370e7386ba03acdba8178c0586e83a"
FRESH = (28, 31)
TARGETS = {5: 3745, 6: 3638}
OWNER = "REF_REDACTED"
STATE = "PASS_FULL_BUCKET_KEYS_ORDERED_DEPENDENCIES_AND_INDEPENDENT_EMA_RSI_ONLY"
SELF = Path(__file__).resolve()
need = audit.need


class Waiting(ValueError):
    pass


def pin(path, expected=None):
    return audit.control(path, expected)[0]


def optional(path, missing):
    if not path.is_file():
        raise Waiting(missing)
    return audit.doc(path)


def iso(value):
    clock = datetime.fromisoformat(value)
    need(clock.utcoffset() is not None, "PRICE77_ZERO_OR_NO_TIMEZONE")
    return clock


def ordered(*clocks):
    items = list(map(iso, clocks))
    need(items == sorted(items), "PRICE77_FRESH_PREDECESSOR_TIME_ORDER")


def shape(value):
    return {k: value[k] for k in ("path", "device", "inode")}


def stat_shape(path):
    st = path.stat()
    return {"path": str(path), "device": st.st_dev, "inode": st.st_ino}


def old_rows():
    pin(ORIGINAL, SHA)
    pin(RELEASE_DRIVER, RELEASE_SHA)
    gate_ref, gate = audit.doc(OLD_GATE)
    need(gate["status"] == "TWO_ORIGINAL_READ_ONLY_RESUME_GATES_PASS"
         and gate["actual_resume_started"] is False and gate["prepared_upstream_body_opens"] == 0
         and gate["original_entry"] == pin(audit.C100 / "entry.py")
         and gate["authority"] == pin(audit.FIX_AUTH, audit.FIX_SHA)
         and {item["bucket"]: item["expected_keys"] for item in gate["rows"]} == TARGETS,
         "PRICE77_EXISTING_WINDOWS_PRECHECK_DRIFT")
    return gate_ref, gate["rows"]


def original_wave33():
    sys.path.insert(0, str(OLD))
    try:
        import resume_pair
    finally:
        sys.path.remove(str(OLD))
    need(Path(resume_pair.__file__).resolve() == ORIGINAL, "PRICE77_ORIGINAL_WAVE33_VERIFIER_REQUIRED")
    answer = resume_pair.predecessor()
    if answer is None:
        raise Waiting("WAIT_WAVE33_ACTUAL_FORMAL_POST")
    return answer


def verified_pair(board, wave33, gate_rows, lock, producer, python):
    """Verify actual wait/review pairs and the immutable shared-inode handoff."""
    need(board.resolve() == board and lock["path"] == str(LOCK), "PRICE77_OLD_RECOVERY_SCOPE_OR_INODE_PATH")
    lease_ref, lease = optional(board / "LEASE.json", "WAIT_OLD_PRICE77_ACTUAL_LEASE")
    need(lease["predecessor"] == wave33 and wave33["device"] == lock["device"]
         and wave33["inode"] == lock["inode"] and type(lease["parent_pid"]) is int and lease["parent_pid"] > 1,
         "PRICE77_OLD_RECOVERY_DID_NOT_USE_REAL_WAVE33_INODE")
    final = audit.doc(Path(wave33["final"]["path"]), wave33["final"])[1]
    accepted, phases, clocks = [], [], []
    for spec in gate_rows:
        number = spec["bucket"]
        home = board / f"bucket_{number:02}"
        wait_ref, wait = optional(home / "WAIT.json", f"WAIT_OLD_PRICE77_BUCKET_{number:02}_ACTUAL_EXIT")
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
             and wait["native_exit"] == 0, f"PRICE77_OLD_BUCKET_{number:02}_FAILED_PRESERVE")
        launch_ref, launch = audit.doc(home / "LAUNCH.json", wait["launch"])
        expect = [str(python), "-B", "-u", str(producer), *spec["resume_argv"]]
        need(launch["argv"] == expect and launch["pid"] == wait["pid"]
             and type(wait["pid"]) is int and wait["pid"] > 1 and wait["pid"] != lease["parent_pid"],
             "PRICE77_OLD_NATIVE_ACTUAL_LAUNCH_OR_ATTEMPT_DRIFT")
        review_ref, review = optional(home / "INDEPENDENT_REVIEW.json", f"WAIT_OLD_PRICE77_BUCKET_{number:02}_INDEPENDENT_REVIEW")
        result = review["result"]
        need(type(review["actual_exit"]) is int and review["actual_exit"] == 0
             and review["native_wait"] == wait_ref and result["status"] == STATE
             and result["bucket"] == number and result["keys"] == TARGETS[number] == spec["expected_keys"]
             and result["natives"] == spec["target_natives"] and result["sources"] == 77
             and result["independent_numeric_cases"] + result["independent_nonfinite_cases"] == 2 * result["natives"]
             and result["effects"] is result["fullhistory"] is result["all77_independent_arithmetic"] is False,
             "PRICE77_OLD_INDEPENDENT_REVIEW_WRONG_SOURCE_OR_SCOPE")
        ordered(final["at"], lease["at"], launch["at"], wait["at"], review["at"])
        clocks.append(review["at"])
        phases.append({"bucket": number, "pid": wait["pid"], "launch": launch_ref, "exit": 0})
        accepted.append({"bucket": number, "wait": wait_ref, "review": review_ref})
    need([row["bucket"] for row in accepted] == [5, 6] and len({p["pid"] for p in phases}) == 2,
         "PRICE77_TWO_DISTINCT_OLD_ORIGINAL_EXITS_REQUIRED")
    release_ref, release = optional(board / "SAME_INODE_RELEASE.json", "WAIT_OLD_PRICE77_ACTUAL_SAME_INODE_RELEASE")
    need(release["original_lease"] == lease_ref and release["accepted_buckets"] == accepted
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True and shape(release) == lock,
         "PRICE77_OLD_RELEASE_NOT_OWNED_BY_BOTH_ACCEPTED_REAL_BUCKETS")
    for at in clocks:
        ordered(at, release["acquired_at"], release["closed_at"])
    return {"wave33": wave33, "original_lease": lease_ref, "phase_custody": phases, "actual_reviews": accepted,
            "same_inode_release": release_ref, "closed_at": release["closed_at"], "same_inode": lock}


def census():
    ref = pin(CENSUS, CENSUS_SHA)
    package_ref, package = audit.doc(CANDIDATE, CANDIDATE_SHA)
    expected_ref = package["artifacts"]["ELEVEN_BUCKETS.json"]
    approved = audit.doc(Path(expected_ref["path"]), expected_ref)[1]
    proc = subprocess.run([sys.executable, "-B", str(CENSUS)], cwd=audit.PROJECT, capture_output=True, text=True,
                          check=False, timeout=45)
    need(proc.returncode == 0, "PRICE77_FRESH_METADATA_REPLAY_REFUSED:" + proc.stderr.strip())
    actual = json.loads(proc.stdout)
    need(actual["status"] == approved["status"] == "PRICE77_ELEVEN_FIRST_PREPARED_READ_CANDIDATES_METADATA_VERIFIED"
         and actual["first_candidate"] == approved["first_candidate"] == package["scope"]
         and actual["totals"] == approved["totals"]
         and actual["buckets"] == approved["buckets"],
         "PRICE77_FRESH_MEMBERSHIP_OR_INPUT_STAT_CHANGED")
    for identity in ("parked", "original_c99_authority", "original_c100_authority", "c100_entry", "c98_batch_plan",
                     "c96_scope_and_readplan"):
        need(actual["references"][identity] == approved["references"][identity], "PRICE77_APPROVED_SOURCE_DRIFT:" + identity)
    by_bucket = {item["bucket"]: item for item in actual["buckets"]}
    need(tuple(actual["first_candidate"]["selection"]) == FRESH, "PRICE77_ONLY_TWO_ORIGINAL_HEADS")
    return {"candidate": package_ref, "census_code": ref, "approved_census": expected_ref,
            "scope": actual["first_candidate"], "buckets": [by_bucket[k] for k in FRESH],
            "approved_sources": {key: actual["references"][key] for key in (
                "original_c99_authority", "original_c100_authority", "c100_entry", "c98_batch_plan", "c96_scope_and_readplan")}}


def active_descriptors(lock):
    need(stat_shape(LOCK) == lock, "PRICE77_FRESH_ACTUAL_INODE_MOVED")
    result = subprocess.run(["lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, text=True, check=False, timeout=5)
    pids = sorted({int(line[1:]) for line in result.stdout.splitlines() if line.startswith("p")})
    need(not result.stderr.strip() and result.returncode in (0, 1)
         and (result.returncode == 0) == bool(pids) and stat_shape(LOCK) == lock,
         "PRICE77_FRESH_LIVE_INODE_OBSERVATION_REFUSED")
    return pids


def accept_input(require_idle):
    own = census()
    gate, rows = old_rows()
    for number in TARGETS:
        wait_path = BOARD / f"bucket_{number:02d}" / "WAIT.json"
        if wait_path.is_file():
            wait = audit.doc(wait_path)[1]
            need(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
                 and wait["native_exit"] == 0, f"PRICE77_OLD_BUCKET_{number:02}_FAILED_PRESERVE")
    missing = [str(path) for path in (BOARD / "LEASE.json", BOARD / "SAME_INODE_RELEASE.json",
               *(BOARD / f"bucket_{k:02d}" / name for k in TARGETS for name in ("WAIT.json", "INDEPENDENT_REVIEW.json")))
               if not path.is_file()]
    if missing:
        raise Waiting("PRICE77_OLD_REAL_RECEIPTS_PENDING:" + ",".join(missing))
    wave33 = original_wave33()
    old = verified_pair(BOARD, wave33, rows, stat_shape(LOCK), audit.C100 / "entry.py", sys.executable)
    need(old["same_inode"] == stat_shape(LOCK), "PRICE77_CURRENT_INODE_DIFFERS_FROM_OLD_CLOSE")
    if require_idle and active_descriptors(old["same_inode"]):
        raise Waiting("PRICE77_OLD_INODE_CURRENTLY_HAS_OPENERS")
    return own | {"predecessor_old_pair": old, "old_original_gate": gate,
                  "release_code": pin(RELEASE_DRIVER, RELEASE_SHA), "old_code": pin(ORIGINAL, SHA)}


def no_writes(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "os.remove", "os.rename", "os.mkdir", "os.utime"}:
        raise PermissionError("PRICE77_FRESH_READONLY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes)):
        path = Path(args[0]).resolve() if isinstance(args[0], str) else Path(args[0].decode()).resolve()
        if path.name.endswith(".lock") or args[2] & audit.WRITE:
            raise PermissionError("PRICE77_FRESH_READONLY_OPEN_DENIED:" + path.name)
        if path.is_relative_to(audit.PROJECT):
            need(path.suffix in {".log", ".json", ".jsonl", ".py", ".pyc"}, "PRICE77_FRESH_METADATA_ONLY")
    if event == "subprocess.Popen":
        argv = args[1]
        need(argv in ([sys.executable, "-B", str(CENSUS)], ["lsof", "-nP", "-Fp", str(LOCK)]),
             "PRICE77_FRESH_READONLY_CHILD_SCOPE")


if __name__ == "__main__":
    need(sys.flags.optimize == 0 and not sys.argv[1:], "PRICE77_ONLY_UNSIGNED_PREFLIGHT")
    sys.addaudithook(no_writes)
    try:
        stage = accept_input(True)
    except Waiting as issue:
        print(json.dumps({"status": "PRICE77_FRESH_WAITING_FOR_REAL_PREDECESSOR", "reason": str(issue)}, ensure_ascii=False))
        raise SystemExit(75)
    print(json.dumps({"status": "PRICE77_FRESH_UNSIGNED_STAGE_READY", "data": stage}, ensure_ascii=False))
