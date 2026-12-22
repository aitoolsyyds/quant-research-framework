"""Bind task 56 to the actual #55 → Cross128 → day10/month43 releases."""

from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
FISCAL = LANES / "fiscal"
FAMILY = HERE.parent
PREVIOUS = FISCAL / "after_fiscal142_next_frozen_candidate"
FBOARD = PREVIOUS / "managed_candidate/attempt-001/controller_launch"
FISCAL_FINAL = PREVIOUS / "adoption_candidate/FINAL_READBACK.json"
CROSS = LANES / "cross26/after_fiscal144_next_frozen_candidate/managed_candidate"
CBOARD = CROSS / "attempt-001"
PAIR = LANES / "monthly/after_day911_month669_cross128_candidate/managed_candidate"
PAIR_FINAL = PAIR.parent / "adoption_candidate/FINAL_READBACK.json"
PBOARD = PAIR / "controller_runs/day10-month43-after-cross128-136"
START = LANES / "monthly/after_day910_month668_cross112_candidate/adoption_candidate/FINAL_READBACK.json"
START_SHA = "dfce0ad6e5582290c30d6b57d54571d4b83a23c1729345543cd1835671eec0c1"
FISCAL_LAUNCH_SHA = "f14f20b00611c56deb8ae8dd88b1c1212c0a7840b278912c6c72430f218bfb53"
CROSS_READER_SHA = "5e8e159805fc3dccb5ec354eda31de7948041100e83ae4b6dfbdde6ca8359584"
LOCK = LANES / "v12-heavy.lock"
SCOPE, PRIOR = "fiscal162.202201.202202", "fiscal162.202111.202112"
CROSS_SCOPE = "cross26.00.2017.segment.128_136"
DAY, MONTH = "other39-daily6.10.2024", "month61.43.2019"
DAY_KEYS, MONTH_KEYS = 61_032, 25_315
FISCAL_INDEX = "自动财报162阶段验收索引_v1.json"
EVENTS = "验收记录.jsonl"
PROGRESS = "阶段进度百分比_当前.json"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def reference(path, digest=None):
    need(path.is_absolute() and path.resolve() == path, "ORIGINAL_RECEIPT_PATH_REQUIRED:" + str(path))
    raw = path.read_bytes()
    current = sha256(raw).hexdigest()
    need(digest is None or current == digest, "ORIGINAL_RECEIPT_DIGEST_DRIFT:" + str(path))
    return {"path": str(path), "bytes": len(raw), "sha256": current}, raw


def pin(path, digest=None):
    return reference(path, digest)[0]


def exact(ref, path=None):
    candidate = Path(ref["path"])
    need(path is None or candidate == path, "EXACT_RECEIPT_LOCATION_REQUIRED:" + str(candidate))
    actual, raw = reference(candidate)
    need(actual == ref, "ORIGINAL_RECEIPT_DRIFT:" + str(candidate))
    return json.loads(raw)


def protect(event, args):
    if event.startswith(("fcntl.", "subprocess.", "socket.", "os.exec")) or event in {
        "os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"
    }:
        raise PermissionError("READ_ONLY_PREDECESSOR_METADATA:" + event)
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.suffix in {".py", ".pyc", ".json", ".jsonl"} and path != LOCK
             and not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
             and all(not name.lower().startswith("d74") and not name.lower().endswith("_v74") for name in path.parts),
             "ORIGINAL_PREDECESSOR_METADATA_READ_ONLY:" + str(path))


def zero(value):
    return type(value) is int and value == 0


def clock(value):
    time = datetime.fromisoformat(value)
    need(time.utcoffset() is not None, "ORIGINAL_TIMEZONE_REQUIRED")
    return time


def formal_counts(books):
    doc = exact(books[PROGRESS])
    fiscal = doc["FISCAL162_formal_axis_current"]
    return {"fiscal": [len(fiscal["accepted_periods"]), fiscal["accepted_keys"]]} | {
        label: [doc[key]["accepted_bucket_years"], doc[key]["accepted_keys"]]
        for label, key in (("daily", "OTHER39_daily6_formal_axis_current"), ("monthly", "MONTH61_formal_axis_current"))
    }


def releases(ref, location, shared, latest_wait):
    item = exact(ref, location)
    need(all(item[key] == val for key, val in shared.items())
         and item["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and item["acquired"] is item["closed"] is True
         and clock(latest_wait["at"]) <= clock(item["acquired_at"]) <= clock(item["closed_at"]),
         "ACTUAL_SAME_INODE_RELEASE_REQUIRED:" + location.parent.name)
    return item


def append_matches(start, ending, events):
    actual, raw = reference(Path(ending[EVENTS]["path"]))
    previous = start[EVENTS]
    need(actual == ending[EVENTS] and previous["path"] == actual["path"]
         and sha256(raw[:previous["bytes"]]).hexdigest() == previous["sha256"]
         and [json.loads(line) for line in raw[previous["bytes"]:].splitlines()] == events,
         "EXACT_FORMAL_APPEND_MISMATCH")


def fiscal_ready(ref, shared, before):
    final = exact(ref, FISCAL_FINAL)
    publisher = exact(final["post_wait"], FISCAL_FINAL.parent / "post-001/POST_WAIT.json"
                      if Path(final["post_wait"]["path"]).parent.name == "post-001"
                      else FISCAL_FINAL.parent / "post-002/POST_WAIT.json")
    formal = exact(final["formal_receipt"], FISCAL_FINAL.parent / "FORMAL_ACCEPTANCE.json")
    native = exact(final["native_readback"], FBOARD / "NATIVE_TERMINAL_READBACK.json")
    parent = exact(final["native_wait"], FBOARD / "WAIT.json")
    launched = exact(parent["launch"], FBOARD / "LAUNCH.json")
    released = releases(final["same_inode_release"], FBOARD / "SAME_INODE_RELEASE.json", shared, parent)
    copied = exact(formal["actual_native_terminal"], FISCAL_FINAL.parent / "NATIVE_TERMINAL_READBACK.json")
    event = final["formal_event"]
    need(final["scope"] == PRIOR and final["status"] == "WAVE34_FISCAL144_READBACK" and zero(publisher["exit"])
         and publisher["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
         and parent["scope"] == launched["scope"] == PRIOR and parent["pid"] == launched["pid"]
         and launched["source"] == "ACTUAL_CHILD_LAUNCH" and zero(parent["native_exit"])
         and parent["launch"] == pin(FBOARD / "LAUNCH.json", FISCAL_LAUNCH_SHA)
         and native["order"] == launched["order"] and native["staging"] == launched["staged"]
         and copied["parent_actual_wait"] == native["parent_actual_wait"] == final["native_wait"]
         and copied["release"] == native["release"] == final["same_inode_release"]
         and copied["production_verification"] == native["production_verification"]
         and copied["keys"] == native["keys"] == 1_029_672
         and formal["status"] == "PASS_FISCAL_202111_202112_OFFICIAL"
         and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (144, 56_659_500, 0)
         and event["task_id"] == PRIOR and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
         and event["periods"] == ["202111", "202112"]
         and (event["added_keys"], event["prespecified_numeric_cases"]) == (1_029_672, 5832)
         and clock(before["at"]) < clock(launched["at"]) < clock(released["closed_at"])
         and clock(released["closed_at"]) < clock(final["at"]) == clock(publisher["at"]),
         "EXACT_FISCAL55_NATIVE_AND_FORMAL_EVIDENCE_REQUIRED")
    need(set(native["native"]) == {"compute", "check"}, "FISCAL55_TWO_NATIVE_PHASES_REQUIRED")
    for role, receipt in native["native"].items():
        location = FBOARD.parent / "run-001"
        start = exact(receipt["launch"], location / f"{role}.launch.json")
        stop = exact(receipt["wait"], location / f"{role}.exit.json")
        need(receipt["pid"] == start["pid"] == stop["pid"] and start["argv"] == stop["argv"]
             and zero(receipt["exit_code"]) and zero(stop["exit_code"]), "FISCAL55_ACTUAL_A_B_WAIT_REQUIRED:" + role)
    return final, {"formal": ref, "native_terminal": final["native_readback"], "actual_parent": final["native_wait"],
                   "same_inode_release": final["same_inode_release"], "actual_formal_wait": final["post_wait"],
                   "formal_at": final["at"]}


def cross_ready(stage, fiscal, shared):
    refs = stage["cross_if_preceded"]
    review_path = Path(refs["independent_readback"]["path"])
    need(review_path.is_relative_to(CROSS) and review_path.suffix == ".json",
         "EXACT_CROSS128_CONTROLLER_INDEPENDENT_RECEIPT_LOCATION_REQUIRED")
    need(refs["reader"] == pin(CROSS / "terminal_readback.py", CROSS_READER_SHA),
         "ORIGINAL_CROSS128_INDEPENDENT_READER_CHANGED")
    proof = exact(refs["independent_readback"])
    terminal = exact(refs["native_terminal"], CBOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(refs["native_wait"], CBOARD / "WAIT.json")
    launch = exact(wait["launch"], CBOARD / "LAUNCH.json")
    result = exact(terminal["result"], CBOARD / "RESULT.json")
    acquired = exact(result["acquisition"], CBOARD / "LOCK_ACQUIRED.json")
    close = releases(refs["same_inode_release"], CBOARD / "SAME_INODE_RELEASE.json", shared, wait)
    need(proof["status"] == "CROSS128_136_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and (proof["structure_keys"], proof["fixed_HELD_samples"], proof["formal_bucket_credit"]) == (15028, 10, 0)
         and proof["terminal"] == refs["native_terminal"] and proof["same_inode_release"] == refs["same_inode_release"]
         and proof["wave34_fiscal_formal"] == fiscal["formal"] and proof["wave34_fiscal_release"] == fiscal["same_inode_release"]
         and terminal["status"] == "ACTUAL_CROSS26_2017_00_128_136_PARENT_AND_AB_SAME_INODE_CLOSED"
         and terminal["segment"] == launch["segment"] == wait["segment"] == "128_136"
         and terminal["native_wait"] == refs["native_wait"] == close["parent_wait"]
         and terminal["result"] == close["result"]
         and refs["same_inode_release"] == terminal["same_inode_release"]
         and refs["actual_AB"] == proof["actual_original_AB"] == terminal["native_phases"] == result["native_phases"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["pid"] == wait["pid"] == acquired["pid"] and zero(wait["native_exit"])
         and acquired["latest_real_predecessor_release"] == fiscal["same_inode_release"]
         and clock(fiscal["formal_at"]) < clock(launch["at"]) <= clock(wait["at"]),
         "EXACT_CROSS128_INDEPENDENT_AND_NATIVE_REQUIRED")
    phases = refs["actual_AB"]
    for role in ("compute", "check"):
        location = CBOARD / "native" / CROSS_SCOPE
        started = exact(phases[role + "_launch"], location / (role + ".launch.json"))
        stopped = exact(phases[role + "_exit"], location / (role + ".exit.json"))
        need(started["pid"] == stopped["pid"] and zero(stopped["native_exit"]), "ACTUAL_CROSS128_A_B_WAIT_REQUIRED")
    partial = exact(phases["original_partial_check"])
    need((partial["independent_samples"], partial["states"], partial["differences"], partial["complete"]) ==
         (10, {"HELD": 15028}, 0, False), "CROSS128_PARTIAL_VERIFY_DRIFT")
    return refs, close


def verified_pair_launch(job, fiscal, scopes, *, request_required=False):
    launch_path = job / "LAUNCH.json"
    launched_ref, raw = reference(launch_path)
    launch = json.loads(raw)
    argv = launch["argv"]
    request_path = job / "REQUEST.json"
    if job == PBOARD:
        pin(job.parents[1] / "controller.py", "a0d3a1a793427517bf145f2c7d5c1b26a1a6e32da09db2270be57966067be717")
    need(set(launch) == {"pid", "dispatcher_pid", "argv", "at"}
         and all(type(launch[key]) is int and launch[key] > 0 for key in ("pid", "dispatcher_pid"))
         and launch["pid"] != launch["dispatcher_pid"] and isinstance(argv, list) and len(argv) == 16
         and argv[:13] == [sys.executable, "-I", "-B", "-u", str(job.parents[1] / "controller.py"),
                           "parent", "--job", job.name, "--formal", fiscal["path"], "--formal-sha256",
                           fiscal["sha256"], "--contract-sha256"]
         and isinstance(argv[13], str) and len(argv[13]) == 64 and all(c in "0123456789abcdef" for c in argv[13])
         and argv[14] == "--wait-seconds" and isinstance(argv[15], str) and argv[15].isdigit()
         and 1 <= int(argv[15]) <= 900, "ORIGINAL_PAIR_DISPATCH_LAUNCH_OR_ARGV_REQUIRED")
    clock(launch["at"])
    request_ref = pin(request_path) if request_path.is_file() else None
    if request_ref is None:
        need(not request_required, "ORIGINAL_PAIR_REQUEST_REQUIRED")
        return launched_ref, launch, None, None
    request = exact(request_ref, request_path)
    identity = request["identity"]
    need(request["pid"] == launch["pid"] and request["pair"] == scopes
         and request["contract_sha256"] == argv[13] and isinstance(identity, list) and len(identity) == 2
         and type(identity[0]) is int and identity[0] > 0
         and isinstance(identity[1], str) and len(identity[1]) == 64
         and all(c in "0123456789abcdef" for c in identity[1])
         and clock(launch["at"]) <= clock(request["at"]), "ORIGINAL_PAIR_DISPATCH_PARENT_CHILD_REQUEST_REQUIRED")
    return launched_ref, launch, request_ref, request


def verified_pair_child_launch(job, role, launch, slot_ref, acquisition):
    child_ref = pin(job / f"{role}.launch.json")
    child = exact(child_ref)
    ticket = pin(job / f"{role.upper()}_DISPATCH.json")
    body = exact(ticket)
    lease = exact(acquisition, job / "LOCK_ACQUIRED.json")
    need(child["parent"] == launch["pid"] == lease["pid"]
         and child["inherited_fd"] == lease["fd"] == body["fd"]
         and body["slot"] == slot_ref and body["acquisition"] == acquisition
         and child["argv"] == [sys.executable, "-I", "-B", "-u", str(job.parents[1] / "native.py"),
                               role, str(job), ticket["sha256"]]
         and child["process_identity"][0] == child["pid"]
         and clock(lease["at"]) <= clock(child["at"]), "ORIGINAL_PAIR_ROLE_LAUNCH_AND_ARGV_REQUIRED:" + role)
    return child_ref, child


def verify_pair_children(job, fiscal, scopes, shared, wait, result, native, result_ref):
    launch_ref, launch, request_ref, request = verified_pair_launch(job, fiscal, scopes, request_required=True)
    slot_ref = pin(job / "JOINT_SLOT.json")
    slot = exact(slot_ref)
    acquired = exact(result["acquisition"], job / "LOCK_ACQUIRED.json")
    need(wait["launch"] == launch_ref and wait["controller_result"] == result_ref
         and launch["pid"] == wait["pid"] == slot["controller_pid"] == acquired["pid"]
         and slot["controller_identity"] == request["identity"] and slot["request"] == request_ref
         and slot["pair"] == scopes and slot["contract_sha256"] == request["contract_sha256"]
         and slot["fiscal_formal"] == fiscal and slot["shared_lock"] == shared
         and acquired["lock"] == shared["path"] and acquired["device"] == shared["device"] and acquired["inode"] == shared["inode"]
         and type(acquired["fd"]) is int and acquired["fd"] >= 3
         and set(result["waits"]) == set(result["business"]) == set(native["original_A_B_phases"]) == {"daily", "month"}
         and result["status"] == "PASS_PAIR" and result["production"] is True and result["shared_fd_closed"] is True
         and result["explicit_unlock"] is result["formal_write"] is False
         and result["drain"]["all_other_openers_gone"] and not result["drain"]["other_openers"]
         and not result["problems"] and result["daily_plan"]["task"] == scopes[0]
         and clock(request["at"]) <= clock(acquired["at"]) <= clock(wait["at"]),
         "ORIGINAL_PAIR_ACTUAL_WAIT_REQUEST_SLOT_AND_INODE_REQUIRED")
    for role in ("daily", "month"):
        child_wait = exact(pin(job / f"{role}.exit.json"))
        child_ref, child_launch = verified_pair_child_launch(job, role, launch, slot_ref, result["acquisition"])
        branches = native["original_A_B_phases"][role]
        business = result["business"][role]
        need(child_wait == result["waits"][role] and child_wait["source"] == "OWN_SUBPROCESS_WAIT"
             and zero(child_wait["native_exit"]) and not child_wait["interruption"]
             and child_launch["pid"] == child_wait["pid"] and child_wait["launch"] == child_ref
             and branches["receipt"] == business["receipt"]
             and [branches["exits"][phase] for phase in ("compute", "check")] == business["exits"]
             and clock(acquired["at"]) <= clock(child_launch["at"]) <= clock(child_wait["at"])
             <= clock(result["drain"]["at"]) <= clock(wait["at"]), "ORIGINAL_EFFECTIVE_ROLE_LAUNCH_AND_WAIT_REQUIRED:" + role)
    return launch


def pair_ready(ref, stage, fiscal, chain, shared, cross_close, books):
    final = exact(ref, PAIR_FINAL)
    native_ref = final["native_readback"]
    native = exact(native_ref, PBOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(native["actual_parent_wait"], PBOARD / "WAIT.json")
    result = exact(native["original_result"], PBOARD / "RESULT.json")
    launch = verify_pair_children(PBOARD, fiscal["formal"], [DAY, MONTH], shared, wait, result, native, native["original_result"])
    close = releases(native["same_inode_release"], PBOARD / "SAME_INODE_RELEASE.json", shared, wait)
    post = exact(final["post_wait"])
    post_receipt = exact(final["formal_post"], PAIR_FINAL.parent / "FORMAL_POST.json")
    events = final["formal_events"]
    counts = {"OTHER39_daily6_formal_axis_current": [912, 54_457_836], "MONTH61_formal_axis_current": [670, 19_277_952]}
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and native["status"] == "ACTUAL_PAIR_DAY10_MONTH43_RELEASED"
         and final["scope"] == native["pair"] == [DAY, MONTH]
         and (final["key_total_this_pair"], final["sample_total_this_pair"], final["repeat_added"]) == (86_347, 1536, 0)
         and result["status"] == "PASS_PAIR" and wait["controller_result"] == close["pair_result"] == native["original_result"]
         and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
         and launch["pid"] == wait["pid"] and zero(wait["native_exit"]) and zero(post["native_exit"])
         and close["parent_actual_wait"] == native["actual_parent_wait"] == final["native_wait"]
         and native["original_result"] == final["native_result"]
         and native["same_inode_release"] == final["same_inode_release"]
         and clock(cross_close["closed_at"]) < clock(launch["at"]) <= clock(wait["at"])
         and clock(close["closed_at"]) < clock(final["at"]) == clock(post["at"])
         and stage["fiscal"]["final"] == fiscal["formal"] == final["fiscal_final"]
         and final["cross_predecessor"] == chain == stage["cross_if_preceded"]
         and final["formal_books"] == books and final["counts"] == counts
         and post_receipt["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and post_receipt["events"] == events
         and [(event["event"], event["slots"]) for event in events] == [
             ("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", [MONTH]),
             ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", [DAY])], "EXACT_DAY10_MONTH43_NATIVE_AND_FORMAL_REQUIRED")
    branches = native["original_A_B_phases"]
    for name, scope, keys, samples in (("daily", DAY, DAY_KEYS, 72), ("month", MONTH, MONTH_KEYS, 1464)):
        branch = branches[name]
        verified = exact(branch["receipt"])
        observed = verified["observed"]["counts"]
        need(verified["task_id"] == scope and verified["status"] == "passed" and verified["complete"] is True
             and all(observed[field]["checked"] == observed[field]["expected"] == expected
                     and observed[field]["differences"] == 0 for field, expected in (("structure", keys), ("numeric", samples))),
             "EXACT_DAY10_MONTH43_FULL_AND_FIXED_A_B_COUNTS_REQUIRED:" + scope)
        for role in ("compute", "check"):
            stopped = exact(branch["exits"][role])
            need(stopped["phase"] == role and zero(stopped["native_exit"]) and zero(stopped["supervisor_exit"]),
                 "DAY10_MONTH43_ORIGINAL_A_B_WAIT_REQUIRED:" + scope + ":" + role)
    return {"formal": ref, "actual_native": native_ref, "actual_native_wait": native["actual_parent_wait"],
            "post_wait": final["post_wait"], "actual_same_inode_release": native["same_inode_release"],
            "formal_at": final["at"], "formal_books": books}, events


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_CHAIN_REQUIRED")
    sys.addaudithook(protect)
    baseline = exact(pin(START, START_SHA))
    books = {name: pin(Path(ref["path"])) for name, ref in baseline["formal_books"].items()}
    info = LOCK.lstat()
    need(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and LOCK.resolve() == LOCK, "ORIGINAL_LOCK_FILE_TYPE_DRIFT")
    shared = {"path": str(LOCK), "device": info.st_dev, "inode": info.st_ino}
    result = {"scope": SCOPE, "same_inode": shared, "formal_now": formal_counts(books)}
    if not FISCAL_FINAL.is_file():
        launched = exact(pin(FBOARD / "LAUNCH.json", FISCAL_LAUNCH_SHA))
        need(launched["scope"] == PRIOR and launched["pid"] == 18429
             and books == baseline["formal_books"], "ACTUAL_SIGNED_FISCAL55_OR_142_911_669_BASELINE_DRIFT")
        return result | {"status": "WAIT_ACTUAL_FISCAL55_TERMINAL_RELEASE_AND_FORMAL_144",
                         "actual_fiscal55_parent": pin(FBOARD / "LAUNCH.json"), "pending_receipt": str(FISCAL_FINAL)}, 75
    formal, fiscal = fiscal_ready(pin(FISCAL_FINAL), shared, baseline)
    result["fiscal144"] = fiscal
    locator_path = PAIR / "PREDECESSORS.json"
    if not locator_path.is_file():
        need(books == formal["formal_books"], "ACTUAL_FISCAL144_911_669_BOOKS_DRIFT")
        return result | {"status": "WAIT_ACTUAL_CROSS128_NATIVE_RELEASE_INDEPENDENT_AND_JOINT_STAGE",
                         "pending_receipt": str(locator_path)}, 75
    locator = pin(locator_path)
    stage = exact(locator)
    need(stage["shared_lock"] == shared and stage["fiscal"]["final"] == fiscal["formal"]
         and stage["fiscal"]["release"] == fiscal["same_inode_release"] and stage["books"] == formal["formal_books"],
         "ACTUAL_JOINT_PREDECESSOR_LOCATOR_DRIFT")
    cross, cross_close = cross_ready(stage, fiscal, shared)
    result |= {"cross128": cross, "locator": locator}
    if not PAIR_FINAL.is_file():
        need(books == formal["formal_books"], "ACTUAL_FISCAL144_911_669_BOOKS_DRIFT")
        trace = {}
        if (PBOARD / "LAUNCH.json").is_file():
            launched_ref, launched, request_ref, _ = verified_pair_launch(PBOARD, fiscal["formal"], [DAY, MONTH])
            need(clock(cross_close["closed_at"]) < clock(launched["at"]), "PAIR_STARTED_BEFORE_CROSS128_RELEASE")
            trace = {"actual_pair_launch": launched_ref, "actual_pair_parent_pid": launched["pid"],
                     "actual_pair_dispatcher_pid": launched["dispatcher_pid"], "actual_pair_request": request_ref}
            slot_path, lease_path = (PBOARD / "JOINT_SLOT.json", PBOARD / "LOCK_ACQUIRED.json")
            if request_ref is not None and slot_path.is_file() and lease_path.is_file():
                slot_ref, lease_ref = pin(slot_path), pin(lease_path)
                slot, lease = exact(slot_ref), exact(lease_ref)
                request = exact(request_ref)
                need(slot["request"] == request_ref and slot["controller_identity"] == request["identity"]
                     and slot["fiscal_formal"] == fiscal["formal"] and slot["shared_lock"] == shared
                     and lease["pid"] == slot["controller_pid"] == launched["pid"]
                     and (lease["lock"], lease["device"], lease["inode"]) == (shared["path"], shared["device"], shared["inode"]),
                     "ACTUAL_RUNNING_PAIR_SLOT_OR_INHERITED_INODE_CHANGED")
                trace["actual_pair_child_launches"] = {role: verified_pair_child_launch(PBOARD, role, launched, slot_ref, lease_ref)[0]
                                                       for role in ("daily", "month")
                                                       if (PBOARD / f"{role}.launch.json").is_file()}
        return result | trace | {"status": "WAIT_ACTUAL_DAY10_MONTH43_NATIVE_RELEASE_AND_FORMAL_912_670",
                                 "pending_receipt": str(PAIR_FINAL)}, 75
    pair, events = pair_ready(pin(PAIR_FINAL), stage, fiscal, cross, shared, cross_close, books)
    need(books[FISCAL_INDEX] == formal["formal_books"][FISCAL_INDEX]
         and result["formal_now"] == {"fiscal": [144, 56_659_500], "daily": [912, 54_457_836], "monthly": [670, 19_277_952]}
         and all(pin(Path(ref["path"])) == ref for ref in books.values()), "CURRENT_FINAL_THREE_BOOKS_DRIFT")
    append_matches(baseline["formal_books"], books, [formal["formal_event"], *events])
    # The intermediate index and event prefix are tied to the exact #55 formal receipt.
    actual, raw = reference(Path(books[EVENTS]["path"]))
    intermediate = formal["formal_books"][EVENTS]
    need(actual == books[EVENTS] and sha256(raw[:intermediate["bytes"]]).hexdigest() == intermediate["sha256"],
         "FISCAL144_FORMAL_EVENT_PREFIX_DRIFT")
    return result | {"status": "ACTUAL_SELECTED_FISCAL144_CROSS128_JOINT912_670_VERIFIED", "joint": pair}, 0


if __name__ == "__main__":
    try:
        payload, rc = main()
    except (ValueError, OSError, KeyError, TypeError, IndexError, AssertionError) as error:
        payload, rc = {"status": "REFUSE_PRESERVE", "scope": SCOPE, "reason": str(error)}, 2
    print(json.dumps(payload | {"production_lock_opened": False, "production_started": False,
                                "formal_written": False}, ensure_ascii=False))
    raise SystemExit(rc)
