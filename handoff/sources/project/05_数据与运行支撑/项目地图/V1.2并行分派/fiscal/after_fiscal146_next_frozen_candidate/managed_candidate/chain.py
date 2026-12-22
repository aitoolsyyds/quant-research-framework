"""Read only the actual #56 -> Cross144/152 -> day11/month46 receipts."""
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
PREVIOUS = LANES / "fiscal/after_fiscal144_next_frozen_candidate"
FBOARD = PREVIOUS / "managed_candidate/attempt-001/controller_launch"
FISCAL_FINAL = PREVIOUS / "adoption_candidate/FINAL_READBACK.json"
CROSS = LANES / "cross26/after_fiscal146_next_frozen_candidate/managed_candidate"
CBOARD = CROSS / "attempt-001"
PAIR = LANES / "monthly/after_day912_month670_cross144_candidate/managed_candidate"
PBOARD = PAIR / "controller_runs/day11-month46-after-cross144-152"
PAIR_FINAL = PAIR.parent / "adoption_candidate/FINAL_READBACK.json"
START = LANES / "monthly/after_day911_month669_cross128_candidate/adoption_candidate/FINAL_READBACK.json"
LOCK = LANES / "v12-heavy.lock"
SCOPE, PRIOR = "fiscal162.202203.202204", "fiscal162.202201.202202"
CROSS_TASK = "cross26.00.2017.segment.144_152"
DAY, MONTH = "other39-daily6.11.2024", "month61.46.2019"
DAY_KEYS, MONTH_KEYS = 67_350, 35_624
START_SHA = "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"
FISCAL_LAUNCH_SHA = "05c2859fea246c4b4d5b33f202c758a6f859611bc3378035b828f92fd19ad7f6"
CROSS_READER_SHA = "46198041cd2e4aa2ed66d48d9e5c6a8a0dd7c8b5c346ef2ffcb4b492e82c63a9"
PAIR_CONTROLLER_SHA = "35673a4f0e071a0855d55a06e258b9a188934b506e893557e3e131ef7b41c07b"
PAIR_NATIVE_SHA = "728b444babab183d07eb2863ddd184bd7914a45c9a79e7606d29c62fd75e62d8"
DONOR = PREVIOUS / "managed_candidate/chain_v2.py"
DONOR_SHA = "3f26ff61a67f567661ff2152fb00c418da0af4ff2bd2db2654139fe05fd5ebf1"
BEFORE = {"fiscal": [144, 56_659_500], "daily": [912, 54_457_836], "monthly": [670, 19_277_952]}
MID = BEFORE | {"fiscal": [146, 57_716_226]}
AFTER = MID | {"daily": [913, 54_525_186], "monthly": [671, 19_313_576]}


def donor_namespace():
    raw = DONOR.read_bytes()
    if DONOR.resolve() != DONOR or sha256(raw).hexdigest() != DONOR_SHA:
        raise ValueError("ORIGINAL_56_CUSTODY_SOURCE_DRIFT")
    ns = {"__name__": "_original_task56_chain", "__file__": str(DONOR)}
    exec(compile(raw, str(DONOR), "exec"), ns)
    return ns


D = donor_namespace()
for name in ("FISCAL_INDEX", "EVENTS", "PROGRESS", "clock", "zero", "need"):
    globals()[name] = D[name]
for name in ("reference", "pin", "exact", "protect", "formal_counts", "releases", "append_matches",
             "verified_pair_child_launch", "verify_pair_children"):
    # Keep the original checks, using the paths for this exact batch.
    source = D[name]
    globals()[name] = FunctionType(source.__code__, globals(), name, source.__defaults__, source.__closure__)


def verified_pair_launch(job, fiscal, scopes, *, request_required=False):
    pin(PAIR / "controller.py", PAIR_CONTROLLER_SHA)
    pin(PAIR / "native.py", PAIR_NATIVE_SHA)
    # The donor's historical controller hash applies only to the original job.
    return D["verified_pair_launch"](job, fiscal, scopes, request_required=request_required)


def fiscal_ready(final_ref, shared, baseline):
    final = exact(final_ref, FISCAL_FINAL)
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent.parent == FISCAL_FINAL.parent and post_path.parent.name in {"post-001", "post-002"}
         and post_path.name == "POST_WAIT.json", "ORIGINAL_FISCAL56_PUBLISHER_LOCATION_REQUIRED")
    publisher = exact(final["post_wait"], post_path)
    formal = exact(final["formal_receipt"], FISCAL_FINAL.parent / "FORMAL_ACCEPTANCE.json")
    native = exact(final["native_readback"], FBOARD / "NATIVE_TERMINAL_READBACK.json")
    parent = exact(final["native_wait"], FBOARD / "WAIT.json")
    launched_ref = pin(FBOARD / "LAUNCH.json", FISCAL_LAUNCH_SHA)
    launch = exact(parent["launch"], FBOARD / "LAUNCH.json")
    released = releases(final["same_inode_release"], FBOARD / "SAME_INODE_RELEASE.json", shared, parent)
    copied = exact(formal["actual_native_terminal"], FISCAL_FINAL.parent / "NATIVE_TERMINAL_READBACK.json")
    event = final["formal_event"]
    need(final["scope"] == PRIOR and final["status"] == "WAVE35_FISCAL146_READBACK" and zero(publisher["exit"])
         and publisher["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
         and parent["scope"] == launch["scope"] == PRIOR and parent["pid"] == launch["pid"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and zero(parent["native_exit"])
         and parent["launch"] == launched_ref
         and native["order"] == launch["order"] and native["staging"] == launch["staged"]
         and copied["parent_actual_wait"] == native["parent_actual_wait"] == final["native_wait"]
         and copied["release"] == native["release"] == final["same_inode_release"]
         and copied["production_verification"] == native["production_verification"]
         and copied["keys"] == native["keys"] == 1_056_726
         and formal["status"] == "PASS_FISCAL_202201_202202_OFFICIAL"
         and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (146, 57_716_226, 0)
         and event["task_id"] == PRIOR and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
         and event["periods"] == ["202201", "202202"]
         and (event["added_keys"], event["prespecified_numeric_cases"]) == (1_056_726, 5832)
         and clock(baseline["at"]) < clock(launch["at"]) <= clock(parent["at"]) <= clock(released["closed_at"])
         and clock(released["closed_at"]) < clock(final["at"]) == clock(publisher["at"]),
         "EXACT_FISCAL56_NATIVE_AND_FORMAL_EVIDENCE_REQUIRED")
    need(set(native["native"]) == {"compute", "check"}, "FISCAL56_TWO_NATIVE_PHASES_REQUIRED")
    for role, receipt in native["native"].items():
        location = FBOARD.parent / "run-001"
        start = exact(receipt["launch"], location / f"{role}.launch.json")
        stop = exact(receipt["wait"], location / f"{role}.exit.json")
        need(receipt["pid"] == start["pid"] == stop["pid"] and start["argv"] == stop["argv"]
             and zero(receipt["exit_code"]) and zero(stop["exit_code"]), "FISCAL56_ACTUAL_A_B_WAIT_REQUIRED:" + role)
    return final, {"formal": final_ref, "native_terminal": final["native_readback"], "actual_parent": final["native_wait"],
                   "same_inode_release": final["same_inode_release"], "actual_formal_wait": final["post_wait"],
                   "formal_at": final["at"]}


def cross_ready(stage, fiscal, shared):
    refs = stage["cross_if_preceded"]
    review_ref = refs["independent_readback"]
    review_path = Path(review_ref["path"])
    need(review_path.is_relative_to(CROSS) and not review_path.is_relative_to(CBOARD) and review_path.suffix == ".json",
         "EXACT_CROSS144_CONTROLLER_INDEPENDENT_RECEIPT_LOCATION_REQUIRED")
    need(refs["reader"] == pin(CROSS / "terminal_readback.py", CROSS_READER_SHA),
         "ORIGINAL_CROSS144_INDEPENDENT_READER_CHANGED")
    review = exact(review_ref)
    terminal = exact(refs["native_terminal"], CBOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(refs["native_wait"], CBOARD / "WAIT.json")
    launch = exact(wait["launch"], CBOARD / "LAUNCH.json")
    slot = exact(launch["slot"], CROSS / "SLOT-attempt-001.json")
    result = exact(terminal["result"], CBOARD / "RESULT.json")
    acquired = exact(result["acquisition"], CBOARD / "LOCK_ACQUIRED.json")
    close = releases(refs["same_inode_release"], CBOARD / "SAME_INODE_RELEASE.json", shared, wait)
    need(review["status"] == "CROSS144_152_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and review["production_lock_opened"] is False
         and (review["structure_keys"], review["fixed_HELD_samples"], review["formal_bucket_credit"]) == (15_392, 16, 0)
         and review["terminal"] == refs["native_terminal"] and review["same_inode_release"] == refs["same_inode_release"]
         and review["wave35_fiscal_formal"] == fiscal["formal"] and review["wave35_fiscal_release"] == fiscal["same_inode_release"]
         and terminal["status"] == "ACTUAL_CROSS26_2017_00_144_152_PARENT_AND_AB_SAME_INODE_CLOSED"
         and result["status"] == "CROSS26_2017_00_144_152_ORIGINAL_NATIVE_A_B_PASSED"
         and all(row["scope"] == "cross26.00.2017" and row["segment"] == "144_152"
                 for row in (terminal, launch, wait, slot, result, close))
         and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["formal_credit"], terminal["full_bucket_year"]) ==
         (15_392, 16, 0, False)
         and terminal["native_wait"] == refs["native_wait"] == close["parent_wait"]
         and terminal["result"] == close["result"] and refs["closed_at"] == close["closed_at"]
         and refs["same_inode_release"] == terminal["same_inode_release"]
         and refs["actual_AB"] == review["actual_original_AB"] == terminal["native_phases"] == result["native_phases"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["pid"] == wait["pid"] == acquired["pid"] and zero(wait["native_exit"])
         and launch["slot"] == result["slot"] == acquired["slot"] and slot["shared_lock"] == shared
         and acquired["latest_real_predecessor_release"] == fiscal["same_inode_release"]
         and slot["predecessors"]["refs"]["fiscal146"]["formal"] == fiscal["formal"]
         and clock(fiscal["formal_at"]) < clock(launch["at"]) <= clock(acquired["at"]) <= clock(wait["at"]),
         "EXACT_CROSS144_INDEPENDENT_AND_NATIVE_REQUIRED")
    phases = refs["actual_AB"]
    for role in ("compute", "check"):
        location = CBOARD / "native" / CROSS_TASK
        started = exact(phases[role + "_launch"], location / (role + ".launch.json"))
        stopped = exact(phases[role + "_exit"], location / (role + ".exit.json"))
        need(started["pid"] == stopped["pid"] and zero(stopped["native_exit"]), "ACTUAL_CROSS144_A_B_WAIT_REQUIRED")
    partial = exact(phases["original_partial_check"])
    need((partial["independent_samples"], partial["states"], partial["differences"], partial["complete"]) ==
         (16, {"HELD": 15_392}, 0, False), "CROSS144_PARTIAL_VERIFY_DRIFT")
    return refs, close


def pair_ready(ref, stage, fiscal, cross, shared, cross_close, books):
    final = exact(ref, PAIR_FINAL)
    native_ref = final["native_readback"]
    native = exact(native_ref, PBOARD / "NATIVE_TERMINAL_READBACK.json")
    wait = exact(native["actual_parent_wait"], PBOARD / "WAIT.json")
    result = exact(native["original_result"], PBOARD / "RESULT.json")
    launch = verify_pair_children(PBOARD, fiscal["formal"], [DAY, MONTH], shared, wait, result, native, native["original_result"])
    close = releases(native["same_inode_release"], PBOARD / "SAME_INODE_RELEASE.json", shared, wait)
    post_ref = final["post_wait"]
    post_path = Path(post_ref["path"])
    need(post_path.is_relative_to(PAIR_FINAL.parent) and post_path.name == "POST_WAIT.json",
         "ORIGINAL_DAY11_MONTH46_PUBLISHER_LOCATION_REQUIRED")
    post = exact(post_ref)
    post_receipt = exact(final["formal_post"], PAIR_FINAL.parent / "FORMAL_POST.json")
    events = final["formal_events"]
    counts = {"OTHER39_daily6_formal_axis_current": AFTER["daily"], "MONTH61_formal_axis_current": AFTER["monthly"]}
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and native["status"] == "ACTUAL_PAIR_DAY11_MONTH46_RELEASED"
         and final["scope"] == native["pair"] == [DAY, MONTH]
         and (final["key_total_this_pair"], final["sample_total_this_pair"], final["repeat_added"]) == (102_974, 1536, 0)
         and result["status"] == "PASS_PAIR" and wait["controller_result"] == close["pair_result"] == native["original_result"]
         and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
         and launch["pid"] == wait["pid"] and zero(wait["native_exit"]) and zero(post["native_exit"])
         and close["parent_actual_wait"] == native["actual_parent_wait"] == final["native_wait"]
         and native["original_result"] == final["native_result"]
         and native["same_inode_release"] == final["same_inode_release"]
         and clock(cross_close["closed_at"]) < clock(launch["at"]) <= clock(wait["at"])
         and clock(close["closed_at"]) < clock(final["at"]) == clock(post["at"])
         and stage["fiscal"]["final"] == fiscal["formal"] == final["fiscal_final"]
         and final["cross_predecessor"] == cross == stage["cross_if_preceded"]
         and final["formal_books"] == books and final["counts"] == counts
         and post_receipt["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and post_receipt["events"] == events
         and [(event["event"], event["slots"]) for event in events] == [
             ("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", [MONTH]),
             ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", [DAY])], "EXACT_DAY11_MONTH46_NATIVE_AND_FORMAL_REQUIRED")
    for name, scope, keys, samples in (("daily", DAY, DAY_KEYS, 72), ("month", MONTH, MONTH_KEYS, 1464)):
        branch = native["original_A_B_phases"][name]
        verified = exact(branch["receipt"])
        observed = verified["observed"]["counts"]
        need(verified["task_id"] == scope and verified["status"] == "passed" and verified["complete"] is True
             and all(observed[field]["checked"] == observed[field]["expected"] == expected
                     and observed[field]["differences"] == 0 for field, expected in (("structure", keys), ("numeric", samples))),
             "EXACT_DAY11_MONTH46_FULL_AND_FIXED_A_B_COUNTS_REQUIRED:" + scope)
        for role in ("compute", "check"):
            stopped = exact(branch["exits"][role])
            need(stopped["phase"] == role and zero(stopped["native_exit"]) and zero(stopped["supervisor_exit"]),
                 "DAY11_MONTH46_ORIGINAL_A_B_WAIT_REQUIRED:" + scope + ":" + role)
    return {"formal": ref, "actual_native": native_ref, "actual_native_wait": native["actual_parent_wait"],
            "post_wait": final["post_wait"], "actual_same_inode_release": native["same_inode_release"],
            "formal_at": final["at"], "formal_books": books}, events


def pending_after_wait(path, scope):
    if path.is_file():
        wait = exact(pin(path))
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
             "KNOWN_NONZERO_OR_FOREIGN_ACTUAL_PARENT_PRESERVE:" + scope)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_CHAIN_REQUIRED")
    sys.addaudithook(protect)
    baseline = exact(pin(START, START_SHA))
    books = {name: pin(Path(ref["path"])) for name, ref in baseline["formal_books"].items()}
    info = LOCK.lstat()
    need(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and LOCK.resolve() == LOCK, "ORIGINAL_LOCK_FILE_TYPE_DRIFT")
    shared = {"path": str(LOCK), "device": info.st_dev, "inode": info.st_ino}
    counts = formal_counts(books)
    report = {"scope": SCOPE, "same_inode": shared, "formal_now": counts}
    if not FISCAL_FINAL.is_file():
        launched_ref = pin(FBOARD / "LAUNCH.json", FISCAL_LAUNCH_SHA)
        launch = exact(launched_ref)
        pending_after_wait(FBOARD / "WAIT.json", PRIOR)
        need(launch["scope"] == PRIOR and launch["pid"] == 31366 and (books == baseline["formal_books"] or counts == MID),
             "ACTUAL_SIGNED_FISCAL56_OR_144_912_670_BASELINE_DRIFT")
        return report | {"status": "WAIT_ACTUAL_FISCAL56_TERMINAL_RELEASE_AND_FORMAL_146",
                         "actual_fiscal56_parent": launched_ref, "pending_receipt": str(FISCAL_FINAL)}, 75
    formal, fiscal = fiscal_ready(pin(FISCAL_FINAL), shared, baseline)
    report["fiscal146"] = fiscal
    locator_path = PAIR / "PREDECESSORS.json"
    if not locator_path.is_file():
        pending_after_wait(CBOARD / "WAIT.json", CROSS_TASK)
        need(counts == MID and books == formal["formal_books"], "ACTUAL_FISCAL146_912_670_BOOKS_DRIFT")
        return report | {"status": "WAIT_ACTUAL_CROSS144_152_NATIVE_RELEASE_INDEPENDENT_AND_JOINT_STAGE",
                         "pending_receipt": str(locator_path)}, 75
    locator = pin(locator_path)
    stage = exact(locator)
    need(stage["shared_lock"] == shared and stage["fiscal"]["final"] == fiscal["formal"]
         and stage["fiscal"]["release"] == fiscal["same_inode_release"] and stage["books"] == formal["formal_books"]
         and stage["previous_pair"] == pin(START, START_SHA), "ACTUAL_DAY11_MONTH46_PREDECESSOR_LOCATOR_DRIFT")
    cross, cross_close = cross_ready(stage, fiscal, shared)
    report |= {"cross144_152": cross, "locator": locator}
    if not PAIR_FINAL.is_file():
        pending_after_wait(PBOARD / "WAIT.json", DAY + "/" + MONTH)
        need(books == formal["formal_books"] or counts == AFTER, "ACTUAL_FISCAL146_912_670_BOOKS_DRIFT")
        if (PBOARD / "LAUNCH.json").is_file():
            launch_ref, launch, request_ref, _ = verified_pair_launch(PBOARD, fiscal["formal"], [DAY, MONTH])
            need(clock(cross_close["closed_at"]) < clock(launch["at"]), "PAIR_STARTED_BEFORE_CROSS144_152_RELEASE")
            report |= {"actual_pair_launch": launch_ref, "actual_pair_parent_pid": launch["pid"],
                       "actual_pair_dispatcher_pid": launch["dispatcher_pid"], "actual_pair_request": request_ref}
        return report | {"status": "WAIT_ACTUAL_DAY11_MONTH46_NATIVE_RELEASE_AND_FORMAL_913_671",
                         "pending_receipt": str(PAIR_FINAL)}, 75
    pair, events = pair_ready(pin(PAIR_FINAL), stage, fiscal, cross, shared, cross_close, books)
    need(books[FISCAL_INDEX] == formal["formal_books"][FISCAL_INDEX]
         and counts == AFTER and all(pin(Path(ref["path"])) == ref for ref in books.values()),
         "CURRENT_FINAL_THREE_BOOKS_DRIFT")
    append_matches(baseline["formal_books"], books, [formal["formal_event"], *events])
    actual, raw = reference(Path(books[EVENTS]["path"]))
    intermediate = formal["formal_books"][EVENTS]
    need(actual == books[EVENTS] and sha256(raw[:intermediate["bytes"]]).hexdigest() == intermediate["sha256"],
         "FISCAL146_FORMAL_EVENT_PREFIX_DRIFT")
    return report | {"status": "ACTUAL_SELECTED_FISCAL146_CROSS144_152_JOINT913_671_VERIFIED", "joint": pair}, 0


if __name__ == "__main__":
    try:
        payload, rc = main()
    except (ValueError, OSError, KeyError, TypeError, IndexError, AssertionError) as error:
        payload, rc = {"status": "REFUSE_PRESERVE", "scope": SCOPE, "reason": str(error)}, 2
    print(json.dumps(payload | {"production_lock_opened": False, "production_started": False,
                                "formal_written": False}, ensure_ascii=False))
    raise SystemExit(rc)
