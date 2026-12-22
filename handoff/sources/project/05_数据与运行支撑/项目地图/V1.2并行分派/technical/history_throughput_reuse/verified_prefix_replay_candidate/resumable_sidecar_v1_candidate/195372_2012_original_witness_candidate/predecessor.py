"""Exact read-only predecessor contract for the one 195372 recovery."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import stat

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
LANES = HERE.parents[4]
LOCK = LANES / "v12-heavy.lock"
OLDER = LANES / "technical/paired_2010_188808_2011_198252_candidate/after_board_recovery_candidate/attempt-001"
FISCAL = LANES / "fiscal/wave27_next_frozen_candidate"
HOME = FISCAL / "managed_candidate/attempt-001"
BOARD = HOME / "controller_launch"
ADOPT = FISCAL / "adoption_candidate"
BOOKS = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
FISCAL_SCOPE = "fiscal162.202008.202009"


class Pending(ValueError):
    pass


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin(path):
    need(path.resolve() == path and path.is_file() and path.stat().st_size <= 32 << 20, "EXACT_BOUNDED_METADATA_REQUIRED:" + str(path))
    with path.open("rb") as stream:
        digest = sha256(stream.read((32 << 20) + 1)).hexdigest()
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": digest}


def exact(ref, path):
    need(ref == pin(path), "EXACT_PREDECESSOR_PIN_CHANGED:" + str(path))
    return json.loads(path.read_bytes())


def read(path):
    return exact(pin(path), path)


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    need(parsed.utcoffset() is not None, "ACTUAL_TIMEZONE_REQUIRED")
    return parsed


def order(*values):
    parsed = list(map(timestamp, values))
    need(parsed == sorted(parsed), "ACTUAL_PREDECESSOR_TIME_ORDER_CHANGED")


def zero(value):
    return type(value) is int and value == 0


def inode():
    got = LOCK.lstat()
    need(LOCK.resolve() == LOCK and stat.S_ISREG(got.st_mode) and got.st_nlink == 1, "EXACT_PRODUCTION_INODE_PATH")
    return {"path": str(LOCK), "device": got.st_dev, "inode": got.st_ino}


def stream_refs(wait, out, err):
    need(wait["stdout"] == pin(out) and wait["stderr"] == pin(err), "EXACT_ACTUAL_SUPERVISOR_LOG_PINS_REQUIRED")


def predecessor():
    live = inode()
    stage = read(HOME / "STAGING.json")
    tech = stage["predecessors"]["tech265"]
    previous = exact(tech["release"], OLDER / "RUN/SAME_INODE_RELEASE.json")
    pair = exact(tech["pair"], OLDER / "RUN/PAIR_RESULT.json")
    tech_wait = exact(tech["parent"], OLDER / "COORDINATOR_NATIVE_WAIT.json")
    tech_launch = exact(tech["launch"], OLDER / "COORDINATOR_LAUNCH.json")
    release_wait = exact(tech["release_wait"], OLDER / "COORDINATOR_RELEASE_WAIT.json")
    need(tech_launch["pid"] == tech_wait["pid"] == 48952 and zero(tech_wait["actual_exit"])
         and pair["status"] == "BOTH_ORIGINAL_LANES_PASSED" and all(row["success"] is True for row in pair["lanes"].values())
         and zero(release_wait["actual_exit"]) and previous["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and previous["closed"] is True and previous["pair_result"] == tech["pair"]
         and previous["lease"] == pair["lease"] == stage["shared_lock"] == live and stage["scope"] == FISCAL_SCOPE,
         "EXACT_PRIOR_TECH_PAIR_AND_WAVE27_CHAIN")
    order(tech_wait["at"], previous["acquired_at"], previous["closed_at"], release_wait["at"])
    native_parent_path = BOARD / "WAIT.json"
    if native_parent_path.is_file():
        wait = read(native_parent_path)
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
             "WAVE27_NONZERO_NATIVE_PARENT_PRESERVED:" + str(wait.get("native_exit")))
    final_path = ADOPT / "FINAL_READBACK.json"
    if not final_path.is_file():
        raise Pending("WAIT_ACTUAL_WAVE27_ORIGINAL_NATIVE_AND_FORMAL_THREE_BOOKS_AND_LATEST_RELEASE")
    final_ref = pin(final_path)
    final = exact(final_ref, final_path)
    native = exact(final["native_readback"], BOARD / "NATIVE_TERMINAL_READBACK.json")
    parent = exact(final["native_wait"], native_parent_path)
    launched = exact(parent["launch"], BOARD / "LAUNCH.json")
    stream_refs(parent, BOARD / "native.stdout", BOARD / "native.stderr")
    formal = exact(final["formal_receipt"], ADOPT / "FORMAL_ACCEPTANCE.json")
    review = exact(final["independent_review"], ADOPT / "INDEPENDENT_REVIEW.json")
    registered_native = exact(formal["actual_native_terminal"], ADOPT / "NATIVE_TERMINAL_READBACK.json")
    release = exact(final["same_inode_release"], BOARD / "SAME_INODE_RELEASE.json")
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent in (ADOPT / "post-001", ADOPT / "post-002") and post_path.name == "POST_WAIT.json",
         "EXACT_WAVE27_FORMAL_POST_SCOPE_REQUIRED")
    post = exact(final["post_wait"], post_path)
    post_launch = exact(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    stream_refs(post, post_path.with_name("post.stdout"), post_path.with_name("post.stderr"))
    need(final["status"] == "WAVE27_FISCAL130_READBACK" and formal["status"] == "PASS_FISCAL_202008_202009_OFFICIAL"
         and final["scope"] == formal["scope"] == native["scope"] == parent["scope"] == launched["scope"] == post["scope"] == FISCAL_SCOPE
         and native["parent_actual_wait"] == final["native_wait"] == release["native_parent_wait"]
         and native["published_under_same_inode"] == live and native["release"] == final["same_inode_release"]
         and {k:release[k] for k in live} == live and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True and release["production_verification"] == native["production_verification"]
         and launched["source"] == "ACTUAL_CHILD_LAUNCH" and parent["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
         and parent["pid"] == launched["pid"] == launched["identity"][0] and launched["staged"] == pin(HOME / "STAGING.json")
         and post_launch["source"] == "ACTUAL_CHILD_LAUNCH" and post_launch["role"] == post["role"] == "FORMAL_FISCAL_POST"
         and post["pid"] == post_launch["pid"] and zero(parent["native_exit"]) and zero(post["exit"])
         and native["parent_exit_code"] == registered_native["parent_exit_code"] == 0
         and registered_native["scope"] == FISCAL_SCOPE and registered_native["native"] == native["native"]
         and registered_native["release"] == native["release"] and registered_native["parent_actual_wait"] == final["native_wait"]
         and review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE27_EVIDENCE" and review["scope"] == FISCAL_SCOPE
         and formal["original_journal_review"] == final["independent_review"]
         and zero(formal["repeat_added"]) and [formal["official_months"], formal["official_keys"]] == [130, 50102712]
         and (native["keys"], native["fixed_samples"], formal["keys_this_pair"], formal["samples_this_pair"]) ==
             (797040, 5832, 797040, 5832), "WAVE27_SOURCE_NATIVE_FORMAL_OR_SAME_INODE_DRIFT")
    for role in ("compute", "check"):
        info = native["native"][role]
        original = exact(info["wait"], HOME / "run-001" / f"{role}.exit.json")
        started = exact(info["launch"], HOME / "run-001" / f"{role}.launch.json")
        need(original["source"] == "OWN_SUBPROCESS_WAIT" and zero(original["exit_code"]) and zero(info["exit_code"])
             and original["pid"] == started["pid"] == info["pid"] and started["heavy_lock_device"] == live["device"]
             and started["heavy_lock_inode"] == live["inode"], "WAVE27_ACTUAL_ORIGINAL_A_AND_B_REQUIRED:" + role)
    books = final["formal_books"]
    need(set(books) == {"自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json"}
         and formal["formal_index"] == books["自动财报162阶段验收索引_v1.json"]
         and all(pin(BOOKS / name) == ref for name, ref in books.items()), "WAVE27_FORMAL_THREE_BOOKS_CHANGED_AFTER_ACCEPTANCE")
    record = final["formal_event"]
    event_path = BOOKS / "验收记录.jsonl"
    events = [json.loads(line) for line in event_path.read_bytes().splitlines() if b"AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" in line]
    need(events.count(record) == 1 and record["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
         and record["periods"] == ["202008", "202009"] and record["added_keys"] == 797040
         and record["accepted_keys"] == 50102712 and record["prespecified_numeric_cases"] == 5832,
         "WAVE27_UNIQUE_OFFICIAL_JOURNAL_EVENT_REQUIRED")
    order(previous["closed_at"], release_wait["at"], launched["at"], parent["at"], release["acquired_at"],
          release["closed_at"], post["at"], final["at"])
    return {"wave27_formal": final_ref, "wave27_native": final["native_readback"], "wave27_actual_parent": final["native_wait"],
            "wave27_actual_post": final["post_wait"], "wave27_same_inode_release": final["same_inode_release"],
            "wave27_formal_books": books, "older_tech_pair_release": tech["release"], "shared_inode": live,
            "latest_required_owner": FISCAL_SCOPE, "latest_required_release_at": release["closed_at"],
            "minimum_new_slot_start": final["at"]}
