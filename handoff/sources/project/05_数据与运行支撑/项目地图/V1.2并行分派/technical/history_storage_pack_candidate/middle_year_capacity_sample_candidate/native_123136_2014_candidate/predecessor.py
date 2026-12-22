"""Verify the original Wave29 formal terminal as the final reserved predecessor."""
from datetime import datetime
import json
from pathlib import Path

from contract import FACTOR, LANES, LOCK, Pending, exact, need, pin, read


WAVE = LANES / "fiscal/wave29_next_frozen_candidate"
ADOPT = WAVE / "adoption_candidate"
ATTEMPT = WAVE / "managed_candidate/attempt-001"
BOARD = ATTEMPT / "controller_launch"
RUN = ATTEMPT / "run-001"
DAY = LANES / "monthly/daily_month_next_after_cross032_040_candidate"
MONTH = LANES / "monthly/retained_29_2012_managed_candidate/controller_after_wave28_001"
CROSS = LANES / "cross26/wave19_2017_00_032_040_after_month29_candidate"
BOOK = FACTOR / "中控/新中控接手_2026-12-01"
SCOPE = "fiscal162.202101.202102"
BOOKS = ("自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json")


def timestamp(value):
    when = datetime.fromisoformat(value)
    need(when.utcoffset() is not None, "PREDECESSOR_TIMEZONE_REQUIRED")
    return when


def zero(code):
    return type(code) is int and code == 0


def validate():
    final_path = ADOPT / "FINAL_READBACK.json"
    if not final_path.is_file():
        raise Pending("WAIT_ACTUAL_WAVE29_FISCAL134_THREE_BOOKS_AND_SAME_INODE")
    final_ref = pin(final_path)
    final = exact(final_ref, final_path)
    formal = exact(final["formal_receipt"], ADOPT / "FORMAL_ACCEPTANCE.json")
    terminal = exact(final["native_readback"], BOARD / "NATIVE_TERMINAL_READBACK.json")
    accepted_native = exact(formal["actual_native_terminal"], ADOPT / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(final["native_wait"], BOARD / "WAIT.json")
    launch = exact(wait["launch"], BOARD / "LAUNCH.json")
    release = exact(final["same_inode_release"], BOARD / "SAME_INODE_RELEASE.json")
    stage = exact(terminal["staging"], ATTEMPT / "STAGING.json")
    exact(terminal["production_verification"], ATTEMPT / "VERIFICATION.json")
    inode = terminal["published_under_same_inode"]
    # Inspect the named filesystem entry only. The controller supplies its open descriptor later.
    info = LOCK.lstat()
    need(LOCK.resolve() == LOCK and inode == {"path": str(LOCK), "device": info.st_dev, "inode": info.st_ino}
         and all(release[k] == v for k, v in inode.items()) and stage["shared_lock"] == inode,
         "ORIGINAL_SHARED_INODE_CHANGED")
    need(final["status"] == "WAVE29_FISCAL134_READBACK"
         and formal["status"] == "PASS_FISCAL_202101_202102_OFFICIAL"
         and final["scope"] == formal["task"] == terminal["scope"] == stage["scope"] == wait["scope"] == SCOPE
         and wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["pid"] == launch["pid"] and zero(wait["native_exit"]) and zero(terminal["parent_exit_code"])
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["native_parent_wait"] == terminal["parent_actual_wait"] == final["native_wait"]
         and terminal["release"] == final["same_inode_release"]
         and terminal["production_verification"] == release["production_verification"] == accepted_native["production_verification"]
         and release["acquired"] is release["closed"] is True
         and (formal["official_months"], formal["official_keys"]) == (134, 51782490)
         and (formal["keys_this_pair"], formal["samples_this_pair"], terminal["keys"], terminal["fixed_samples"])
             == (861516, 5832, 861516, 5832), "EXACT_WAVE29_NATIVE_AND_FORMAL_SCOPE_REQUIRED")
    for key, name in (("stdout", "native.stdout"), ("stderr", "native.stderr")):
        need(pin(BOARD / name) == wait[key],
             "WAVE29_NATIVE_STREAM_DRIFT:" + name)
    for role in ("compute", "check"):
        phase = terminal["native"][role]
        phase_wait = exact(phase["wait"], RUN / f"{role}.exit.json")
        phase_launch = exact(phase["launch"], RUN / f"{role}.launch.json")
        exact(phase["identity"], RUN / f"{role}.identity.json")
        need(phase["ppid"] == wait["pid"] and phase["pid"] == phase_wait["pid"] == phase_launch["pid"]
             and zero(phase["exit_code"]) and zero(phase_wait["exit_code"]) and phase_wait["launched"] == phase["launch"]
             and phase_wait["source"] == "OWN_SUBPROCESS_WAIT", "ACTUAL_WAVE29_PHASE_NOT_CLOSED:" + role)
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent.parent == ADOPT and post_path.parent.name in {"post-001", "post-002"}
         and post_path.name == "POST_WAIT.json", "EXACT_WAVE29_POST_OWNER_REQUIRED")
    post = exact(final["post_wait"], post_path)
    post_launch = exact(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    need(post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["exit"])
         and post["role"] == "FORMAL_FISCAL_POST" and post["scope"] == SCOPE and post["pid"] == post_launch["pid"],
         "WAVE29_FORMAL_PARENT_DID_NOT_EXIT_0")
    need(all(post[key] == pin(post_path.with_name(name)) for key, name in (("stdout", "post.stdout"), ("stderr", "post.stderr"))),
         "WAVE29_FORMAL_STREAM_DRIFT")
    book_refs = {name: pin(BOOK / name) for name in BOOKS}
    need(final["formal_books"] == book_refs and formal["formal_index"] == book_refs[BOOKS[0]],
         "PENDING_COORDINATOR_REVIEW_NEWER_OR_CHANGED_FORMAL_BOOKS")
    event = final["formal_event"]
    with (BOOK / BOOKS[1]).open("rb") as log:
        actual_event = [row for raw in log if (row := json.loads(raw)).get("task_id") == SCOPE
                        and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    need(actual_event == [event] and event["accepted_keys"] == 51782490
         and event["added_keys"] == 861516 and event["periods"] == ["202101", "202102"],
         "EXACT_WAVE29_FORMAL_EVENT_REQUIRED")
    prior = stage["predecessors"]
    path = Path(prior["cross26"]["terminal"]["path"])
    need(path == CROSS / "attempt-001/NATIVE_TERMINAL_READBACK.json", "EXACT_CROSS_NATIVE_OWNER")
    cross = exact(prior["cross26"]["terminal"], path)
    projection_path = CROSS / "controller_after_actual_month29_001/RESULT.json"
    projection_ref = pin(projection_path)
    projection = exact(projection_ref, projection_path)
    day = exact(prior["daily_month"]["outer"], DAY / "controller_after_cross_run_001/RESULT.json")
    month_release = exact(prior["month29"]["same_inode_release"], MONTH / "SAME_INODE_RELEASE.json")
    day_release = exact(prior["daily_month"]["release"], DAY / "managed_pair_candidate/controller_runs/day03-month36-after-cross032-040/SAME_INODE_RELEASE.json")
    cross_release = exact(prior["cross26"]["same_inode_release"], CROSS / "attempt-001/SAME_INODE_RELEASE.json")
    exact(prior["fiscal132"]["formal"], LANES / "fiscal/wave28_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json")
    need(projection["status"] == "CROSS032_040_ACTUAL_ORIGINAL_A_B_AND_RELEASE_PROVED"
         and cross["status"] == "ACTUAL_CROSS26_2017_00_032_040_PARENT_AND_AB_SAME_INODE_CLOSED"
         and projection["terminal"] == prior["cross26"]["terminal"]
         and projection["same_inode_release"] == cross["same_inode_release"] == prior["cross26"]["same_inode_release"]
         and projection["month29_release"] == prior["month29"]["same_inode_release"]
         and month_release["lock"] == inode
         and all(row[k] == v for k, v in inode.items() for row in (cross_release, day_release))
         and all(item["acquired"] is item["closed"] is True for item in (month_release, cross_release, day_release))
         and day["status"] == "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK",
         "RESERVED_WAVE28_MONTH29_CROSS_DAY_CHAIN_REQUIRED")
    chronology = [cross_release["closed_at"], day_release["closed_at"], day["at"], launch["at"], terminal["native"]["compute"]["started"],
                  terminal["native"]["compute"]["exited"], terminal["native"]["check"]["started"],
                  terminal["native"]["check"]["exited"], wait["at"], release["acquired_at"],
                  release["closed_at"], event["at"], post["at"], final["at"]]
    times = list(map(timestamp, chronology))
    need(times == sorted(times) and pin(final_path) == final_ref
         and all(pin(BOOK / name) == ref for name, ref in book_refs.items()), "PREDECESSOR_TIME_OR_BOOKS_CHANGED")
    return {"scope": SCOPE, "official": final_ref, "formal": final["formal_receipt"], "formal_wait": final["post_wait"],
            "native_wait": final["native_wait"], "release": final["same_inode_release"], "same_inode": inode, "cross_outer": projection_ref,
            "reserved_chain": {key: prior[key] for key in ("fiscal132", "month29", "cross26", "daily_month")},
            "minimum_start": final["at"]}
