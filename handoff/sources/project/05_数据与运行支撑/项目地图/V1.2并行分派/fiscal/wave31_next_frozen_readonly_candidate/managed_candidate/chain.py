"""Verify the actual retry002 custody and wait for its original joint formal readback."""

from datetime import datetime
from hashlib import file_digest, sha256
from pathlib import Path
import json
import os
import sys


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
ROOT = LANES.parents[2]
FISCAL = LANES / "fiscal/wave30_202103_202104_readonly_candidate"
CROSS = LANES / "cross26/wave21_2017_00_064_072_readonly_candidate/managed_candidate"
PAIR_HOME = LANES / "monthly/next_after_day907_month665_candidate/managed_candidate/controller_wiring_recovery_candidate"
JOB = "day05-month29-after-cross064-072-retry002"
BOARD = PAIR_HOME / "controller_runs" / JOB
JOINT = PAIR_HOME / "adoption_candidate"
CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX, EVENTS, PROGRESS = "自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json"
BOOK_NAMES = (INDEX, EVENTS, PROGRESS)
AXIS = "FISCAL162_formal_axis_current"
DAY, MONTH = "other39-daily6.05.2024", "month61.29.2019"
PAIR = [DAY, MONTH]
DAY_AXIS, MONTH_AXIS = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
BEFORE = {DAY_AXIS: [907, 54154740], MONTH_AXIS: [665, 19146924]}
AFTER = {DAY_AXIS: [908, 54214608], MONTH_AXIS: [666, 19173093]}
TERMINAL_SHA = "60e02c00d2b5bb4317f7620d7747e1197e439d372a55d27f9f66160ee367785b"
ADOPTION_SHA = "dd3426f4f07b86f26a586ecf85fbe9d35df290589eb5dd0a0d768739b70a4189"
JOINT_FINAL_SHA = "6c751ef9e7ba6ede31b5e84c29e292cdbc2ab59b6e70fd1e8e0dad1c33cec561"
FISCAL_SHA = "645f1ecea777262b47e29b5821170cda88153013495c3c543282c58ea2f785bc"
ISSUER = "REF_REDACTED"


def need(condition, label):
    if not condition:
        raise ValueError(label)


def safe_io(event, args):
    if event == "open":
        name, _, flags = args
        if not isinstance(name, int):
            path = Path(os.fsdecode(name))
            need(path.suffix.lower() not in {".parquet", ".gz", ".lock", ".npz", ".npy", ".zst", ".zip"}
                 and not flags & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_WRONLY | os.O_RDWR),
                 "ONLY_READ_EXISTING_METADATA:" + path.name)
    need(not event.startswith(("socket.", "subprocess.", "fcntl."))
         and event not in {"os.remove", "os.rename", "os.mkdir", "os.link", "os.symlink"}, "NO_MUTATION_LOCK_OR_NETWORK")


def pin(path, digest=None):
    need(path.is_file() and path.is_relative_to(ROOT) and path.resolve() == path, "WRONG_CONTROL_PATH:" + str(path))
    with path.open("rb") as stream:
        actual = file_digest(stream, "sha256").hexdigest()
    need(digest is None or actual == digest, "UNCHANGED_RECEIPT_REQUIRED:" + path.name)
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": actual}


def pinned_raw(ref, path):
    need(Path(ref["path"]) == path and path.is_relative_to(ROOT) and path.resolve() == path, "WRONG_RECEIPT_PATH:" + path.name)
    raw = path.read_bytes()
    need((len(raw), sha256(raw).hexdigest()) == (ref["bytes"], ref["sha256"]), "RECEIPT_CHANGED:" + path.name)
    return raw


def exact(ref, path):
    return json.loads(pinned_raw(ref, path))


def ordered(*times):
    values = [datetime.fromisoformat(value) for value in times]
    need(all(value.utcoffset() is not None for value in values) and values == sorted(values), "PREDECESSOR_TIME_ORDER")


def axes(progress, expected):
    fiscal = progress[AXIS]
    need((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (136, 52692606)
         and {key: [progress[key]["accepted_bucket_years"], progress[key]["accepted_keys"]]
              for key in expected} == expected, "THREE_BOOK_AXES_DO_NOT_MATCH_BOUND_PREDECESSOR")


def upstream():
    path = FISCAL / "adoption_candidate/FINAL_READBACK.json"
    ref = pin(path, FISCAL_SHA)
    final = exact(ref, path)
    native = FISCAL / "managed_candidate/attempt-001/controller_launch"
    wave_release = exact(final["same_inode_release"], native / "SAME_INODE_RELEASE.json")
    lock = LANES / "v12-heavy.lock"
    info = lock.lstat()
    inode = {"path": str(lock), "device": info.st_dev, "inode": info.st_ino}
    need(final["status"] == "WAVE30_FISCAL136_READBACK" and final["scope"] == "fiscal162.202103.202104"
         and all(wave_release[key] == value for key, value in inode.items())
         and wave_release["acquired"] is wave_release["closed"] is True, "FISCAL136_ORIGINAL_RELEASE_REQUIRED")
    cross_path = CROSS / "controller_after_fiscal136_001/INDEPENDENT_TERMINAL_READBACK_V2.json"
    cross_ref = pin(cross_path)
    cross = exact(cross_ref, cross_path)
    cross_release = exact(cross["same_inode_release"], CROSS / "attempt-001/SAME_INODE_RELEASE.json")
    need(cross["status"] == "CROSS064_072_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and cross["wave30_fiscal_formal"] == ref and cross["wave30_fiscal_release"] == final["same_inode_release"]
         and cross["terminal"] == pin(CROSS / "attempt-001/NATIVE_TERMINAL_READBACK.json")
         and all(cross_release[key] == value for key, value in inode.items())
         and cross_release["acquired"] is cross_release["closed"] is True
         and (cross["structure_keys"], cross["fixed_HELD_samples"], cross["formal_bucket_credit"]) == (15808, 15, 0),
         "CROSS064_ORIGINAL_RELEASE_REQUIRED")
    return ref, final, cross_ref, cross, cross_release, inode


def native_pair(inode, cross_release):
    ref = pin(BOARD / "NATIVE_TERMINAL_READBACK.json", TERMINAL_SHA)
    native = exact(ref, BOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(native["actual_parent_wait"], BOARD / "WAIT.json")
    launch = exact(wait["launch"], BOARD / "LAUNCH.json")
    released = exact(native["same_inode_release"], BOARD / "SAME_INODE_RELEASE.json")
    result = exact(native["original_result"], BOARD / "RESULT.json")
    need(native["status"] == "ACTUAL_PAIR_DAY05_MONTH29_RELEASED" and native["pair"] == PAIR
         and native["formal_write"] is False and result["shared_fd_closed"] is True
         and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["pid"] == launch["pid"] and released["pair_result"] == native["original_result"]
         and released["parent_actual_wait"] == native["actual_parent_wait"]
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and released["acquired"] is released["closed"] is True
         and all(released[key] == value for key, value in inode.items()), "RETRY002_NATIVE_PARENT_AND_RELEASE_REQUIRED")
    for lane, scope, keys, samples in (("daily", DAY, 59868, 72), ("month", MONTH, 26169, 1464)):
        phase = native["original_A_B_phases"][lane]
        observed = result["business"][lane]
        need(phase["receipt"] == observed["receipt"] and [phase["exits"][key] for key in ("compute", "check")] == observed["exits"],
             "ORIGINAL_PAIR_NATIVE_PHASE_BINDING_DRIFT")
        for role, item in phase["exits"].items():
            item_path = Path(item["path"])
            child = exact(item, item_path)
            need(item_path.name == "exit.json" and item_path.parent.name.startswith(role + "-")
                 and item_path.parent.parent.name == scope and child["phase"] == role
                 and type(child["native_exit"]) is type(child["supervisor_exit"]) is int
                 and child["native_exit"] == child["supervisor_exit"] == 0,
                 "ORIGINAL_RETRY002_CHILD_NOT_CLOSED:" + scope + ":" + role)
        need(observed["coverage"] == {"structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
                                       "numeric": {"mode": "prespecified_sample", "expected": samples,
                                                   "checked": samples, "differences": 0}}, "PAIR_RETRY002_COUNTS_MOVED")
    ordered(cross_release["closed_at"], launch["at"], wait["at"], released["acquired_at"], released["closed_at"])
    return ref, native, released


def joint_formal(fiscal_ref, fiscal, cross, native_ref, native, released):
    final_path = JOINT / "FINAL_READBACK.json"
    if not final_path.is_file():
        return None
    final_ref = pin(final_path, JOINT_FINAL_SHA)
    final = exact(final_ref, final_path)
    release_ref = pin(JOINT / "RELEASE.json", ADOPTION_SHA)
    binding = exact(release_ref, JOINT / "RELEASE.json")
    grant = exact(final["formal_grant"], Path(final["formal_grant"]["path"]))
    need(Path(final["formal_grant"]["path"]).parent == JOINT and grant["issuer_chat"] == ISSUER
         and grant["adoption_release"] == release_ref and grant["pair"] == PAIR
         and grant["decision"] == "POST_REAL_DAILY05_2024_MONTH29_2019_RETRY002_AFTER_FISCAL136_AND_CROSS064_072"
         and grant["books"] == fiscal["formal_books"] == grant["evidence"]["formal_three_books_before"]
         and all(item == pin(JOINT / name) for name, item in binding["members"].items())
         and binding["status"] == "RETRY002_FORMAL_ADOPTION_WIRING_ONLY"
         and binding["actual_native_terminal"] == native_ref["sha256"]
         and grant["admission_source"] == pin(JOINT / "adopt.py") and binding["job"] == JOB,
         "EXACT_RETRY002_FORMAL_ADOPTION_GRANT_REQUIRED")
    formal = exact(final["formal_post"], JOINT / "FORMAL_POST.json")
    board = Path(final["post_wait"]["path"]).parent
    need(board.parent == JOINT and board.name in {"post-001", "post-002"}, "FORMAL_FOREIGN_JOB_RECEIPT")
    wait = exact(final["post_wait"], board / "POST_WAIT.json")
    launch = exact(wait["launch"], board / "POST_LAUNCH.json")
    intent = exact(launch["intent"], board / "POST_INTENT.json")
    ended = pinned_raw(wait["stdout"], board / "post.stdout")
    pinned_raw(wait["stderr"], board / "post.stderr")
    reply = json.loads(ended.strip().splitlines()[-1])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["pid"] == launch["pid"] and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and intent["job"] == JOB and intent["grant"] == final["formal_grant"]
         and reply["formal_post"] == final["formal_post"] and reply["repeat_added"] == 0
         and final["status"] == formal["status"] == reply["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and final["scope"] == formal["scope"] == PAIR and formal["formal_write"] is True
         and final["counts"] == formal["counts"] == AFTER
         and final["fiscal_final"] == fiscal_ref and final["native_readback"] == native_ref
         and final["native_wait"] == formal["parent_actual_wait"] == native["actual_parent_wait"]
         and final["same_inode_release"] == formal["same_inode_release"] == native["same_inode_release"]
         and final["native_result"] == formal["pair"] == native["original_result"]
         and final["cross_predecessor"]["terminal"] == cross["terminal"]
         and final["cross_predecessor"]["release"] == cross["same_inode_release"]
         and formal["wave30_formal136"]["final"] == fiscal_ref
         and (final["key_total_this_pair"], final["sample_total_this_pair"], final["repeat_added"]) == (86037, 1536, 0)
         and final["at"] == wait["at"], "RETRY002_ORIGINAL_JOINT_FORMAL_POST_REQUIRED")
    entries = final["formal_events"]
    need(entries == formal["events"] and [row["slots"] for row in entries] == [[MONTH], [DAY]]
         and [row["event"] for row in entries] ==
         ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"],
         "EXACT_TWO_FORMAL_EVENTS_REQUIRED")
    ordered(released["closed_at"], intent["at"], launch["at"], *[row["at"] for row in entries], wait["at"])
    books = fiscal["formal_books"]
    live = final["formal_books"]
    need(set(live) == set(BOOK_NAMES) and all(pin(CONTROL / name) == live[name] for name in BOOK_NAMES)
         and live[INDEX] == books[INDEX], "LIVE_THREE_BOOKS_MUST_MATCH_FORMAL_READBACK")
    with (CONTROL / EVENTS).open("rb") as stream:
        prefix = stream.read(books[EVENTS]["bytes"])
        tail = stream.read(2**20)
        need(not stream.read(1), "UNEXPECTED_FURTHER_FORMAL_EVENT_BYTES")
    need(len(prefix) == books[EVENTS]["bytes"] and sha256(prefix).hexdigest() == books[EVENTS]["sha256"]
         and tail == b"".join((json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n").encode() for row in entries),
         "EXACT_RETRY002_EVENT_LOG_APPEND_REQUIRED")
    raw = (HERE / "PROGRESS_AT_FISCAL136.json").read_bytes()
    need((len(raw), sha256(raw).hexdigest()) == (books[PROGRESS]["bytes"], books[PROGRESS]["sha256"]),
         "FISCAL136_PROGRESS_BEFORE_PAIR_CHANGED")
    before, after = json.loads(raw), exact(live[PROGRESS], CONTROL / PROGRESS)
    axes(before, BEFORE)
    axes(after, AFTER)
    need({key: val for key, val in before.items() if key not in AFTER} ==
         {key: val for key, val in after.items() if key not in AFTER}, "UNRELATED_PROGRESS_CHANGED")
    need(pin(final_path) == final_ref and all(pin(CONTROL / name) == live[name] for name in BOOK_NAMES),
         "LIVE_THREE_BOOKS_MOVED_DURING_READ")
    return {"formal": final_ref, "formal_books": live, "adoption_release": release_ref,
            "post_wait": final["post_wait"], "earliest_start": final["at"],
            "known_official_appends": [MONTH, DAY]}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ISOLATED_READ_ONLY_ENTRY")
    sys.addaudithook(safe_io)
    fiscal_ref, fiscal, cross_ref, cross, cross_release, inode = upstream()
    native_ref, native, released = native_pair(inode, cross_release)
    result = {"scope": "fiscal162.202105.202106", "wave30_formal": fiscal_ref,
              "wave30_release": fiscal["same_inode_release"], "cross_readback": cross_ref,
              "cross_terminal": cross["terminal"], "cross_release": cross["same_inode_release"],
              "native_pair": native_ref, "native_release": native["same_inode_release"], "same_inode": inode,
              "issued": False, "production_started": False, "production_lock_opened": False, "formal_written": False}
    joint = joint_formal(fiscal_ref, fiscal, cross, native_ref, native, released)
    if joint is None:
        current = {name: pin(CONTROL / name) for name in BOOK_NAMES}
        progress = exact(current[PROGRESS], CONTROL / PROGRESS)
        result["current_formal_axes"] = {"fiscal": len(progress[AXIS]["accepted_periods"]),
                                         "daily": progress[DAY_AXIS]["accepted_bucket_years"],
                                         "monthly": progress[MONTH_AXIS]["accepted_bucket_years"]}
        return result | {"status": "WAIT_ACTUAL_RETRY002_JOINT_FORMAL_FINAL_AND_LIVE_THREE_BOOKS",
                         "expected_original_final": str(JOINT / "FINAL_READBACK.json"),
                         "checked_original_136_before_pair": current == fiscal["formal_books"]}, 75
    return result | {"status": "ACTUAL_RETRY002_FORMAL_CHAIN_VERIFIED", "joint": joint}, 0


if __name__ == "__main__":
    try:
        response, code = main()
    except (AssertionError, OSError, ValueError, KeyError, TypeError) as issue:
        response, code = {"status": "READ_ONLY_PREDECESSOR_REFUSED", "reason": str(issue)}, 2
    print(json.dumps(response, ensure_ascii=False, indent=2))
    raise SystemExit(code)
