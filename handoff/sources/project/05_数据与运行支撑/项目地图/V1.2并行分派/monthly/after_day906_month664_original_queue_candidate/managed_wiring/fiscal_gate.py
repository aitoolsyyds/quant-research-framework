"""Check actual Wave29 formal 134 and the later original Cross048/056 release."""
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

from contract import FBOARD, FHOME, FRUN, HERE, LANES, PAIR, REAL_LOCK, ROOT, lock_stat, need, pin, read_pin

CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX, BOOK, EVENTS = "自动财报162阶段验收索引_v1.json", "阶段进度百分比_当前.json", "验收记录.jsonl"
NAMES = (BOOK, EVENTS, INDEX)
JOURNAL = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
PREVIOUS = HERE.parent.parent / "daily_month_next_after_cross032_040_candidate/adoption_candidate/FINAL_READBACK.json"
PREVIOUS_SHA = "519f9febb3f95ff86a46acab1acd7d3e6e428788f819e622ac4156f0f51f92ea"
CROSS = LANES / "cross26/wave20_2017_00_048_056_readonly_candidate"
CROSS_BOARD = CROSS / "attempt-001"
CROSS_CODE = {
    "terminal_readback.py": "67d65a0a17d85c6d14b9656da44e77d1ae8d8c35a3f438a39387c8c237e369ca",
    "managed.py": "8ccae576d1c32ff7dc43d5dc0529374fb0574ac9a3bde01f8dbecc2e9a798184",
    "gate.py": "fed21660e63453c493bfc91cf8bcc2b107ce951240177d762a8262f9b78224c7",
    "preflight.py": "66753f642f41ff6d2c8d80d9746d0b46d0bca688d122c61cff9ced6941e38b99",
}
FISCAL_FINAL = FHOME.parents[1] / "adoption_candidate/FINAL_READBACK.json"
DAILY, MONTHLY = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
BASE = {DAILY: [906, 54092922], MONTHLY: [664, 19121914]}
PROJECTION = {DAILY: [907, 54154740], MONTHLY: [665, 19146924]}
FISCAL_SCOPE = "fiscal162.202101.202102"
FISCAL_COUNTS = (134, 51782490)


class Pending(ValueError):
    pass


def no_shared_access():
    def audit(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("NO_NETWORK_OR_PRODUCTION_LEASE_IN_PREVIEW")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.suffix != ".lock", "NO_LOCK_OPEN_IN_PREVIEW")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            need(path.is_relative_to(HERE) or path == Path(os.devnull), "NO_SHARED_WRITE_IN_PREVIEW")
        need(path.suffix.lower() not in {".parquet", ".npy", ".npz", ".gz", ".zip", ".zst", ".arrow", ".feather"},
             "NO_LICENSED_PAYLOAD_BODY_OPEN_IN_PREVIEW")
    sys.addaudithook(audit)


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    need(parsed.utcoffset() is not None, "RECEIPT_NEEDS_ORIGINAL_AWARE_TIME")
    return parsed


def zero(value):
    return type(value) is int and value == 0


def exact(path, ref):
    need(path.resolve() == path and pin(path) == ref, "EXACT_PREDECESSOR_PATH_OR_SHA:" + str(path))
    return read_pin(ref)


def books(historical):
    if (JOURNAL / "active.json").exists():
        raise Pending("WAIT_SHARED_FORMAL_JOURNAL_TO_CLOSE")
    refs = {name: pin(CONTROL / name) for name in NAMES}
    state = read_pin(refs[BOOK])
    event_bytes = (CONTROL / EVENTS).read_bytes()
    need(sha256(event_bytes).hexdigest() == refs[EVENTS]["sha256"], "FORMAL_EVENTS_MOVED")
    events = [json.loads(line) for line in event_bytes.splitlines()]
    prior_ref = pin(PREVIOUS)
    prior = read_pin(prior_ref)
    actual_counts = {name: [state[name]["accepted_bucket_years"], state[name]["accepted_keys"]] for name in BASE}
    need(prior_ref["sha256"] == PREVIOUS_SHA and prior["scope"] == ["other39-daily6.03.2024", "month61.36.2018"]
         and prior["counts"] == BASE and all(events.count(event) == 1 for event in prior["formal_events"])
         and (actual_counts == BASE or historical and actual_counts == PROJECTION),
         "EXACT_PRIOR_906_664_AND_CURRENT_PAIR_BASELINE_REQUIRED")
    return refs, state, event_bytes, events, prior_ref


def same_released_inode(receipt, lock):
    return ({name: receipt[name] for name in lock} == lock
            and receipt["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and receipt["acquired"] is receipt["closed"] is True)


def fiscal(refs, state, event_bytes, events, lock, historical):
    axis = state["FISCAL162_formal_axis_current"]
    counts = len(axis["accepted_periods"]), axis["accepted_keys"]
    wait_path = FBOARD / "WAIT.json"
    if not FISCAL_FINAL.is_file():
        if wait_path.is_file():
            observed = read_pin(pin(wait_path))
            need(observed["scope"] == FISCAL_SCOPE and zero(observed["native_exit"]), "PRESERVE_FAILED_WAVE29_PARENT")
        need(counts in {(132, 50920974), FISCAL_COUNTS}, "EXACT_FISCAL_132_TO_134_REQUIRED")
        raise Pending("WAIT_ACTUAL_WAVE29_FORMAL134_AND_SAME_INODE_RELEASE")
    formal_ref = pin(FISCAL_FINAL)
    final = read_pin(formal_ref)
    need(final["status"] == "WAVE29_FISCAL134_READBACK" and final["scope"] == FISCAL_SCOPE
         and counts == FISCAL_COUNTS, "EXACT_WAVE29_FORMAL_134_REQUIRED")
    adopted = exact(FISCAL_FINAL.with_name("FORMAL_ACCEPTANCE.json"), final["formal_receipt"])
    terminal = exact(FBOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    wait = exact(wait_path, final["native_wait"])
    launched = exact(FBOARD / "LAUNCH.json", wait["launch"])
    release = exact(FBOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    native_stage = exact(FHOME / "STAGING.json", terminal["staging"])
    post_path = Path(final["post_wait"]["path"])
    need(post_path.name == "POST_WAIT.json" and post_path.parent.parent == FISCAL_FINAL.parent
         and post_path.parent.name in {"post-001", "post-002"}, "EXACT_WAVE29_POST_OWNER_REQUIRED")
    post = exact(post_path, final["post_wait"])
    post_launch = exact(post_path.with_name("POST_LAUNCH.json"), post["launch"])
    official = final["formal_books"]
    if official != refs:
        prefix = event_bytes[:official[EVENTS]["bytes"]]
        suffix = [json.loads(line) for line in event_bytes[official[EVENTS]["bytes"]:].splitlines()]
        need(historical and refs[INDEX] == official[INDEX]
             and sha256(prefix).hexdigest() == official[EVENTS]["sha256"]
             and [v["slots"] for v in suffix] == [[v] for v in PAIR[::-1]],
             "WAVE29_FORMAL_THREE_BOOK_SNAPSHOT_CHANGED")
    event = final["formal_event"]
    index = read_pin(refs[INDEX])
    need(adopted["status"] == "PASS_FISCAL_202101_202102_OFFICIAL"
         and (adopted["official_months"], adopted["official_keys"]) == FISCAL_COUNTS
         and (adopted["keys_this_pair"], adopted["samples_this_pair"], adopted["repeat_added"]) == (861516, 5832, 0)
         and adopted["formal_index"] == refs[INDEX] and events.count(event) == 1
         and event["task_id"] == native_stage["scope"] == terminal["scope"] == wait["scope"] == FISCAL_SCOPE
         and event["periods"] == ["202101", "202102"]
         and (event["added_keys"], event["prespecified_numeric_cases"]) == (861516, 5832)
         and event["standalone_recovery"] == index["pairs"][FISCAL_SCOPE]["recovery"]
         and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
         and zero(wait["native_exit"]) and zero(terminal["parent_exit_code"]) and zero(post["exit"])
         and launched["source"] == post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launched["pid"] == wait["pid"] and post_launch["pid"] == post["pid"]
         and terminal["parent_actual_wait"] == release["native_parent_wait"] == final["native_wait"]
         and terminal["release"] == final["same_inode_release"] and same_released_inode(release, lock)
         and terminal["published_under_same_inode"] == native_stage["shared_lock"] == lock,
         "EXACT_WAVE29_FORMAL_NATIVE_PARENT_OR_INODE_DRIFT")
    native = terminal["native"]
    need(set(native) == {"compute", "check"}, "WAVE29_ORIGINAL_A_B_MISSING")
    for phase, actual in native.items():
        child = exact(FRUN / (phase + ".exit.json"), actual["wait"])
        need(child["source"] == "OWN_SUBPROCESS_WAIT" and zero(actual["exit_code"]) and zero(child["exit_code"])
             and child["pid"] == actual["pid"] and actual["ppid"] == wait["pid"], "WAVE29_ORIGINAL_A_OR_B_DRIFT")
    need(timestamp(launched["at"]) <= timestamp(wait["at"]) <= timestamp(release["closed_at"])
         <= timestamp(post["at"]) <= timestamp(final["at"]), "WAVE29_ORIGINAL_WAIT_RELEASE_POST_TIME_DRIFT")
    return {"final": formal_ref, "actual_native": final["native_readback"], "actual_native_wait": final["native_wait"],
            "release": final["same_inode_release"], "proof": terminal["production_verification"],
            "closed_at": release["closed_at"], "formal_at": final["at"], "pid": wait["pid"]}


def validate_cross(report, upstream, lock):
    need(report["status"] == "CROSS048_056_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and (report["structure_keys"], report["fixed_HELD_samples"], report["formal_bucket_credit"]) == (16224, 15, 0)
         and report["production_lock_opened"] is False
         and report["wave29_fiscal_release"] == upstream["release"]
         and report["wave29_fiscal_formal"] == upstream["final"],
         "CROSS048_056_WRONG_RESULT_OR_WAVE29_SCOPE")
    terminal = exact(CROSS_BOARD / "NATIVE_TERMINAL_READBACK.json", report["terminal"])
    release = exact(CROSS_BOARD / "SAME_INODE_RELEASE.json", report["same_inode_release"])
    wait = exact(CROSS_BOARD / "WAIT.json", terminal["native_wait"])
    launch = exact(CROSS_BOARD / "LAUNCH.json", wait["launch"])
    need(terminal["status"] == "ACTUAL_CROSS26_2017_00_048_056_PARENT_AND_AB_SAME_INODE_CLOSED"
         and all(r["scope"] == "cross26.00.2017" and r["segment"] == "048_056" for r in (terminal, release, wait, launch))
         and terminal["native_phases"] == report["actual_original_AB"]
         and terminal["same_inode_release"] == report["same_inode_release"]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and same_released_inode(release, lock)
         and timestamp(upstream["formal_at"]) <= timestamp(launch["at"]) <= timestamp(wait["at"]) <= timestamp(release["closed_at"]),
         "CROSS048_056_ACTUAL_PARENT_OR_SAME_INODE_DRIFT")
    return {"terminal": report["terminal"], "release": report["same_inode_release"],
            "parent": terminal["native_wait"], "AB": report["actual_original_AB"],
            "closed_at": release["closed_at"]}


def cross_latest(upstream, lock):
    sources = {name: pin(CROSS / name) for name in CROSS_CODE}
    need(all(source["sha256"] == CROSS_CODE[name] for name, source in sources.items()), "CROSS048_056_SOURCE_DRIFT")
    command = [sys.executable, "-I", "-B", str(CROSS / "terminal_readback.py")]
    child = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=120, check=False)
    report = json.loads(child.stdout)
    if child.returncode == 75 and report["status"] == "WAIT_ACTUAL_CROSS048_056_PARENT_A_B_AND_SAME_INODE_RELEASE":
        raise Pending(report["status"])
    need(child.returncode == 0 and not child.stderr, "PRESERVE_ORIGINAL_CROSS048_056_REFUSAL:" + str(report))
    return validate_cross(report, upstream, lock) | {"reader": sources["terminal_readback.py"]}


def custody(*, historical=False):
    refs, state, event_bytes, events, previous = books(historical)
    lock = lock_stat(REAL_LOCK)
    upstream = fiscal(refs, state, event_bytes, events, lock, historical)
    cross = cross_latest(upstream, lock)
    need(refs == {key: pin(CONTROL/key) for key in NAMES} and lock_stat(REAL_LOCK) == lock,
         "PREDECESSOR_BOOKS_OR_ORIGINAL_INODE_MOVED")
    return {"fiscal": upstream, "previous_pair": previous, "cross_if_preceded": cross, "shared_lock": lock,
            "books": refs, "proof": upstream["proof"], "closed_at": upstream["closed_at"], "posted_at": upstream["formal_at"],
            "last_predecessor_released_at": cross["closed_at"], "pid": upstream["pid"]}


def handoff(live):
    return live["fiscal"] | {"cross_if_preceded": live["cross_if_preceded"],
                             "last_predecessor_released_at": live["last_predecessor_released_at"]}


def fiscal_gate(lock, formal, *, sealed=False):
    actual = custody(historical=sealed)
    need(actual["shared_lock"] == lock and actual["fiscal"]["final"] == formal, "EXACT_FISCAL134_AND_CROSS048_RELEASE_REQUIRED")
    if sealed:
        staged = read_pin(pin(HERE / "PREDECESSORS.json"))
        need(handoff(staged) == handoff(actual), "STAGED_FISCAL134_CROSS048_CUSTODY_CHANGED")
    return handoff(actual)


def validate(case, formal, identities, openers):
    contract, _, sources, *_, queue = case
    live = custody()
    prior = live["fiscal"]
    need(not set(openers) - {os.getpid()} and contract["shared_lock"] == live["shared_lock"]
         and queue["fiscal134"] == prior["final"] == formal and queue["formal_three_books"] == live["books"]
         and read_pin(sources["custody"]) == live, "DAY04_MONTH43_LIVE_PREDECESSOR_OR_OWNER_CHANGED")
    wait = read_pin(prior["actual_native_wait"])
    launch = read_pin(wait["launch"])
    need(identities(wait["pid"]) != tuple(launch["identity"]), "WAVE29_NATIVE_PARENT_STILL_LIVE")
    return {"formal": formal, "index": live["books"][INDEX], "progress": live["books"][BOOK], "events": live["books"][EVENTS],
            "wait": prior["actual_native_wait"], "proof": live["proof"], "release": live["cross_if_preceded"]["release"],
            "closed_at": live["closed_at"], "posted_at": live["posted_at"], "fiscal_pid": live["pid"],
            "last_predecessor_released_at": live["last_predecessor_released_at"], "wave27_handoff": handoff(live)}
