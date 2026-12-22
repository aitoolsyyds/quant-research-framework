"""Read the exact Wave28, Month29, Cross032_040 and day03/month36 custody in order."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

ISSUER = "REF_REDACTED"
LANES = Path(__file__).resolve().parents[3]
CROSS_HOME = LANES / "cross26/wave19_2017_00_032_040_after_month29_candidate"
CROSS_PREFLIGHT = CROSS_HOME / "preflight.py"
CROSS_TERMINAL = CROSS_HOME / "terminal_readback.py"
CROSS_ATTEMPT = CROSS_HOME / "attempt-001"
CROSS_PREFLIGHT_SHA = "a3b33ee9a7332dc78949baf759168668105b8da631d9824c83f29b3bc1b806f7"
CROSS_TERMINAL_SHA = "807380b91f1e09490b17657f29b08f6c8ad0cf9b66f62599d0048b1369cf0cd7"
MONTH_RUN = LANES / "monthly/retained_29_2012_managed_candidate/controller_after_wave28_001"
FISCAL = LANES / "fiscal/wave28_next_frozen_candidate"
FISCAL_ADOPT = FISCAL / "adoption_candidate"
FISCAL_NATIVE = FISCAL / "managed_candidate/attempt-001/controller_launch"
FISCAL_OUTER = FISCAL_ADOPT / "controller_actual_formal_watch_001"
DAY = LANES / "monthly/daily_month_next_after_cross032_040_candidate"
DAY_JOB = "day03-month36-after-cross032-040"
DAY_NATIVE = DAY / "managed_pair_candidate/controller_runs" / DAY_JOB
DAY_ADOPT = DAY / "adoption_candidate"
DAY_OUTER = DAY / "controller_after_cross_run_001"
DAILY_SCOPE = ["other39-daily6.03.2024", "month61.36.2018"]
DAY_TOTALS = {"OTHER39_daily6_formal_axis_current": [906, 54_092_922],
              "MONTH61_formal_axis_current": [664, 19_121_914]}
ARCHIVED_DAY36_HANDOFF_SHA = "8e57abb836e626076d83e2138cf160964e2e8138e0b6b2b77342282c91db829a"


def matches_day_month_handoff(outer, outer_ref, formal_ref):
    """Recognize the sealed producer receipt with its inherited status label."""
    status = outer.get("status")
    expected_status = status == "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK"
    sealed_old_label = (status == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK"
                        and outer_ref["sha256"] == ARCHIVED_DAY36_HANDOFF_SHA)
    return ((expected_status or sealed_old_label) and outer.get("job") == DAY_JOB
            and outer.get("pair") == DAILY_SCOPE and outer.get("counts") == DAY_TOTALS
            and outer.get("formal") == formal_ref)


def code_paths():
    return (CROSS_PREFLIGHT, CROSS_TERMINAL, FISCAL_ADOPT / "adopt.py")


def when(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("WAVE29_TIMEZONE_REQUIRED")
    return result


def order(M, *clocks):
    parsed = list(map(when, clocks))
    M.need(parsed == sorted(parsed), "WAVE29_ACTUAL_ORDER_OR_CLOCK_MISMATCH")


def zero(value):
    return type(value) is int and value == 0


def bound(M, path, ref=None):
    return M.P.exact(path, ref or M.P.pin(path))


def original_lease(data, actual):
    return {key: data[key] for key in actual} == actual and data["acquired"] is data["closed"] is True         and data["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"


def fiscal(M, inode, books, progress, index, events):
    final_path = FISCAL_ADOPT / "FINAL_READBACK.json"
    projected = FISCAL_OUTER / "RESULT.json"
    if not final_path.is_file() or not projected.is_file():
        if (FISCAL_OUTER / "FAILURE.json").is_file():
            raise M.readiness.Waiting("WAIT_WAVE28_FORMAL_PARENT_FAILURE_REVIEW")
        raise M.readiness.Waiting("WAIT_WAVE28_ACTUAL_NATIVE_A_B_RELEASE_AND_FORMAL132")
    projection = bound(M, projected)
    final = bound(M, final_path, projection["final"])
    formal = bound(M, FISCAL_ADOPT / "FORMAL_ACCEPTANCE.json", final["formal_receipt"])
    native = bound(M, FISCAL_NATIVE / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    wait = bound(M, FISCAL_NATIVE / "WAIT.json", final["native_wait"])
    released = bound(M, FISCAL_NATIVE / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    post_path = Path(final["post_wait"]["path"])
    M.need(post_path.name == "POST_WAIT.json" and post_path.parent in (FISCAL_ADOPT / "post-001", FISCAL_ADOPT / "post-002"),
           "WAVE29_WRONG_WAVE28_FORMAL_POST_OWNER")
    post = bound(M, post_path, final["post_wait"])
    post_launch = bound(M, post_path.with_name("POST_LAUNCH.json"), post["launch"])
    axis = progress["FISCAL162_formal_axis_current"]
    recovery = index["pairs"][M.PREVIOUS]["recovery"]
    matched = [row for row in events if row.get("task_id") in {M.PREVIOUS, M.SCOPE, M.F.WRONG}
               and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    M.need(projection["status"] == "WAVE28_ACTUAL_FORMAL132_RECEIPT_READ_BACK" and projection["totals"] == list(M.BASELINE)
           and final["status"] == "WAVE28_FISCAL132_READBACK"
           and final["scope"] == native["scope"] == native["wave28_scope"] == wait["scope"] == M.PREVIOUS
           and formal["status"] == "PASS_FISCAL_202010_202011_OFFICIAL" and formal["added"] == [M.PREVIOUS]
           and formal["formal_index"] == books[M.F.W.BOOKS[2]] and formal["repeat_added"] == 0
           and (formal["official_months"], formal["official_keys"]) == (len(axis["accepted_periods"]), axis["accepted_keys"]) == M.BASELINE
           and set(M.F.F.PERIODS) <= set(axis["accepted_periods"]) and set(M.PERIODS).isdisjoint(axis["accepted_periods"])
           and M.SCOPE not in index["pairs"] and matched == [final["formal_event"]]
           and matched[0]["standalone_recovery"] == recovery
           and matched[0]["added_keys"] == native["keys"] == 818262 and native["fixed_samples"] == 5832
           and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
           and zero(wait["native_exit"]) and zero(post["exit"]) and post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
           and post_launch["pid"] == post["pid"]
           and post["stdout"] == M.P.pin(post_path.with_name("post.stdout"))
           and post["stderr"] == M.P.pin(post_path.with_name("post.stderr"))
           and native["parent_actual_wait"] == final["native_wait"] == released["native_parent_wait"]
           and native["release"] == final["same_inode_release"] and original_lease(released, inode),
           "WAVE29_EXACT_ACTUAL_WAVE28_A_B_FORMAL132_CUSTODY_REQUIRED")
    out = FISCAL_NATIVE.parent / "run-001"
    M.need(set(native["native"]) == {"compute", "check"}, "WAVE29_BOTH_WAVE28_PHASES_REQUIRED")
    for mode, proof in native["native"].items():
        ended = bound(M, out / (mode + ".exit.json"), proof["wait"])
        M.need(ended["source"] == "OWN_SUBPROCESS_WAIT" and ended["pid"] == proof["pid"]
               and zero(ended["exit_code"]) and zero(proof["exit_code"]) and proof["ppid"] == wait["pid"],
               "WAVE29_EACH_WAVE28_NATIVE_PHASE_REQUIRED")
    retained_native = formal["actual_native_terminal"]
    accepted_native = M.bound(retained_native)
    M.need(native["production_verification"] == accepted_native["production_verification"] == recovery["verification"],
           "WAVE29_PREDECESSOR_NATIVE_AND_EVENT_VERIFICATION_DRIFT")
    order(M, wait["at"], released["acquired_at"], released["closed_at"], post["at"], final["at"])
    return {"formal": projection["final"], "official": final["formal_receipt"], "formal_native": retained_native,
            "formal_controller": M.P.pin(projected), "native_parent": final["native_wait"],
            "formal_parent": final["post_wait"], "release": final["same_inode_release"],
            "same_inode_release": final["same_inode_release"], "formal_at": final["at"]}


def month(M, inode, prior):
    reader = M.load_source("_wave29_original_month29_consumer", CROSS_PREFLIGHT, CROSS_PREFLIGHT_SHA)
    if not (MONTH_RUN / "RESULT.json").is_file() and not (MONTH_RUN / "FAILURE.json").is_file():
        raise M.readiness.Waiting("WAIT_RESERVED_MONTH29_2012_NATIVE_A_B_AND_SAME_INODE_RELEASE")
    try:
        result = reader.monthly_latest(inode, prior)
    except reader.Pending as wait:
        raise M.readiness.Waiting(str(wait)) from wait
    if result is None:
        raise M.readiness.Waiting("WAIT_RESERVED_MONTH29_2012_NATIVE_A_B_AND_SAME_INODE_RELEASE")
    return result


def cross(M, inode, prior):
    path = CROSS_TERMINAL
    M.need(path.resolve() == path and sha256(path.read_bytes()).hexdigest() == CROSS_TERMINAL_SHA,
           "WAVE29_ORIGINAL_CROSS_TERMINAL_SOURCE_CHANGED")
    run = subprocess.run([sys.executable, "-I", "-B", str(path)], cwd=M.P.ROOT, capture_output=True,
                         text=True, timeout=110, check=False)
    data = json.loads(run.stdout)
    if run.returncode == 75:
        raise M.readiness.Waiting(data["status"])
    M.need(run.returncode == 0 and data["status"] == "CROSS032_040_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
           and data["month29_release"] == prior["same_inode_release"]
           and (data["structure_keys"], data["fixed_HELD_samples"], data["formal_bucket_credit"]) == (16224, 13, 0),
           "WAVE29_EXACT_CROSS032_040_ORIGINAL_READBACK_REQUIRED")
    released = bound(M, CROSS_ATTEMPT / "SAME_INODE_RELEASE.json", data["same_inode_release"])
    M.need(original_lease(released, inode), "WAVE29_CROSS_RELEASE_INODE_MISMATCH")
    order(M, prior["released_at"], released["acquired_at"], released["closed_at"])
    return data | {"closed_at": released["closed_at"]}


def day(M, inode, prior, fiscal_proof, books, progress, events):
    native_path = DAY_NATIVE / "NATIVE_TERMINAL_READBACK.json"
    final_path = DAY_ADOPT / "FINAL_READBACK.json"
    outer_path = DAY_OUTER / "RESULT.json"
    if not native_path.is_file():
        raise M.readiness.Waiting("WAIT_DAILY03_MONTH36_NATIVE_PARENT_A_B_AND_SAME_INODE_RELEASE")
    if not final_path.is_file() or not outer_path.is_file():
        raise M.readiness.Waiting("WAIT_DAILY03_MONTH36_ACTUAL_FORMAL_PAIR_AND_OUTER_READBACK")
    final = bound(M, final_path)
    native = bound(M, native_path, final["native_readback"])
    wait = bound(M, DAY_NATIVE / "WAIT.json", final["native_wait"])
    release = bound(M, DAY_NATIVE / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    outer_ref = M.P.pin(outer_path)
    outer = bound(M, outer_path, outer_ref)
    final_ref = M.P.pin(final_path)
    result = bound(M, DAY_ADOPT / "FORMAL_POST.json", final["formal_post"])
    native_result = bound(M, DAY_NATIVE / "RESULT.json", final["native_result"])
    post_path = Path(final["post_wait"]["path"])
    M.need(post_path.name == "POST_WAIT.json" and post_path.parent in (DAY_ADOPT / "post-001", DAY_ADOPT / "post-002"),
           "WAVE29_WRONG_DAILY_MONTH_FORMAL_PARENT")
    post = bound(M, post_path, final["post_wait"])
    launched = bound(M, post_path.with_name("POST_LAUNCH.json"), post["launch"])
    M.need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
           and final["scope"] == native["pair"] == DAILY_SCOPE
           and native_result["status"] == "PASS_PAIR" and native_result["daily_plan"]["task"] == DAILY_SCOPE[0]
           and result["pair"] == final["native_result"] == native["original_result"] == wait["controller_result"]
           and matches_day_month_handoff(outer, outer_ref, final_ref)
           and final["cross_predecessor"]["terminal"] == prior["terminal"] == outer["cross_terminal"]
           and final["cross_predecessor"]["release"] == prior["same_inode_release"]
           and final["fiscal_final"] == fiscal_proof["formal"] and final["formal_books"] == books
           and final["native_wait"] == native["actual_parent_wait"] == release["parent_actual_wait"] == result["parent_actual_wait"]
           and final["same_inode_release"] == native["same_inode_release"] == result["same_inode_release"]
           and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
           and zero(post["native_exit"]) and zero(wait["native_exit"]) and launched["source"] == "ACTUAL_CHILD_LAUNCH"
           and post["pid"] == launched["pid"] and post["stdout"] == M.P.pin(post_path.with_name("post.stdout"))
           and post["stderr"] == M.P.pin(post_path.with_name("post.stderr"))
           and original_lease(release, inode)
           and (result["key_total_this_pair"], result["sample_total_this_pair"], result["repeat_added"]) == (90855, 1536, 0)
           and result["counts"] == final["counts"] == outer["counts"] == DAY_TOTALS
           and all([progress[key]["accepted_bucket_years"], progress[key]["accepted_keys"]] == counts
                   for key, counts in DAY_TOTALS.items()), "WAVE29_EXACT_DAY03_MONTH36_NATIVE_AND_FORMAL_PAIR_REQUIRED")
    matches = [row for row in events if row.get("task_id") in DAILY_SCOPE
               or (row.get("event") == "MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2"
                   and DAILY_SCOPE[1] in row.get("slots", []))]
    M.need(len(matches) == 2 and matches == final["formal_events"] == result["events"]
           and {row["event"] for row in matches} == {"MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"},
           "WAVE29_TWO_ACTUAL_DAY03_MONTH36_EVENTS_REQUIRED")
    phases = native["original_A_B_phases"]
    M.need(set(phases) == {"daily", "month"}, "WAVE29_BOTH_DAY_MONTH_PHASE_PAIRS_REQUIRED")
    for lane, scope in zip(("daily", "month"), DAILY_SCOPE, strict=True):
        refs = phases[lane]
        original = native_result["business"][lane]
        M.need(set(refs["exits"]) == {"compute", "check"} and refs["receipt"] == original["receipt"]
               and [refs["exits"][role] for role in ("compute", "check")] == original["exits"],
               "WAVE29_EACH_DAY_MONTH_A_B_REQUIRED")
        for role, ref in refs["exits"].items():
            path = Path(ref["path"])
            phase = M.bound(ref)
            M.need(path.name == "exit.json" and path.parent.parent.name == scope and path.parent.name.startswith(role + "-")
                   and phase["phase"] == role and zero(phase["native_exit"]),
                   "WAVE29_ORIGINAL_DAILY_MONTH_NATIVE_PHASE_UNVERIFIED:" + scope + ":" + role)
        M.bound(refs["receipt"])
    order(M, prior["closed_at"], wait["at"], release["acquired_at"], release["closed_at"], post["at"], final["at"], outer["at"])
    return {"terminal": final["native_readback"], "parent": final["native_wait"], "release": final["same_inode_release"],
            "formal": final_ref, "formal_post": final["formal_post"], "formal_parent": final["post_wait"],
            "outer": outer_ref, "minimum_next_slot": outer["at"]}


def ready(M, live):
    ctl = M.F.W
    if (ctl.JOURNAL / "active.json").exists():
        raise M.readiness.Waiting("WAIT_ACTIVE_FORMAL_JOURNAL")
    books = {name: M.P.pin(ctl.CONTROL / name) for name in ctl.BOOKS}
    progress, index = (M.bound(books[ctl.BOOKS[i]]) for i in (0, 2))
    events = [json.loads(line) for line in (ctl.CONTROL / ctl.BOOKS[1]).read_bytes().splitlines()]
    inode = live["shared_lock"]
    stat = M.P.LOCK.stat()
    M.need(live["lock_acquisition_attempted"] is False and inode == {
        "path": str(M.P.LOCK), "device": stat.st_dev, "inode": stat.st_ino}, "WAVE29_EXPECTED_PHYSICAL_INODE_REQUIRED")
    wave28 = fiscal(M, inode, books, progress, index, events)
    month29 = month(M, inode, wave28)
    cross032 = cross(M, inode, month29)
    daily36 = day(M, inode, cross032, wave28, books, progress, events)
    M.need(books == {name: M.P.pin(ctl.CONTROL / name) for name in ctl.BOOKS}
           and not (ctl.JOURNAL / "active.json").exists(), "WAVE29_COHERENT_GATES_AND_BOOKS_REQUIRED")
    if live["open_descriptor_pids"]:
        raise M.readiness.Waiting("WAIT_WAVE29_PRODUCTION_INODE_UNUSED")
    caps = M.bound(M.bound(M.bound({"path": str(M.F.PRIOR_PIN), "bytes": M.F.PRIOR_PIN.stat().st_size,
                                    "sha256": M.F.PRIOR_SHA})["approved_source_anchor"])["frozen_anchor"])["caps"]
    if live["available_memory_bytes"] < caps["rss_bytes"] or live["available_disk_bytes"] < caps["disk_reserve_bytes"] + caps["output_bytes"]:
        raise M.readiness.Waiting("WAIT_WAVE29_ORIGINAL_RESOURCE_FLOOR")
    return {"fiscal132": wave28, "month29": month29, "cross26": cross032, "daily_month": daily36,
            "same_inode": inode, "cross_release_at": daily36["minimum_next_slot"],
            "queue": M.source_contract()["queue"], "current_bookkeeping": {"books": books}}
