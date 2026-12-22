"""Read the exact completed Cross and Tech pair before fiscal staging."""
from datetime import datetime
import json
from pathlib import Path

import managed as M

P, need = M.P, M.need
TECH = P.LANES / "technical/paired_2010_188808_2011_198252_candidate/after_board_recovery_candidate"
ATTEMPT = TECH / "attempt-001"
ROOT10 = P.LANES / "technical/history_throughput_reuse/188808_bucket08_cold_resume_candidate/attempt-001"
ROOT11 = TECH / "lane2011/attempt-001/2011-198252"
CROSS_MODULE = TECH / "cross_proof.py"
CROSS_SHA = "b4ac4aee0caf4595c18d7c1baf13b0054ac4cedbda5a433256d8aa660310b9a0"
SCOPES = {"188808": "tech265.8.2010.188808", "198252": "tech265.44.2011.198252"}
TECH_ORDER = TECH / "lane2011/attempt-001/ORDER.json"
ISSUER = "REF_REDACTED"


def terminal(path):
    if not path.is_file():
        raise M.readiness.Waiting("WAIT_ACTUAL_TECH265_PATH:" + str(path))
    ref = P.pin(path)
    return ref, P.exact(path, ref)


def stamp(value):
    parsed = datetime.fromisoformat(value)
    need(parsed.utcoffset() is not None, "WAVE27_ACTUAL_TIMEZONE_REQUIRED")
    return parsed


def ordered(*values):
    parsed = list(map(stamp, values))
    need(parsed == sorted(parsed), "WAVE27_RECEIPT_CLOCK_ORDER_DRIFT")


def zero(exit_code):
    return type(exit_code) is int and exit_code == 0


def log_refs(report, stdout, stderr):
    need(report["stdout"] == P.pin(stdout) and report["stderr"] == P.pin(stderr),
         "WAVE27_ACTUAL_LOG_OWNER_DRIFT")


def original_lane(run, key, lane, parent, lease, slot_ref, slot):
    home = ROOT10 if key == "188808" else ROOT11
    status = "ACTUAL_188808_ORIGINAL_A_B_PASSED" if key == "188808" else "ACTUAL_ORIGINAL_A_AND_B_PASSED"
    folder = run / key
    wait = P.exact(folder / "WAIT.json", lane["actual_parent_wait"])
    launch = P.exact(folder / "LAUNCH.json", wait["launch"])
    log_refs(wait, folder / "stdout.log", folder / "stderr.log")
    own = launch["argv"]
    expected_script, role, suffix = (
        (TECH / "pair.py", "lane-188808", ["--slot-sha256", slot_ref["sha256"]]) if key == "188808"
        else (TECH / "lane2011/future.py", "attach", ["--order-sha256", slot["lane11_order"]["sha256"]])
    )
    need(type(wait["pid"]) is int and wait["pid"] > 1 and wait["pid"] == launch["pid"] == launch["identity"][0]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["lane"] == launch["lane"] == key and launch["parent"] == parent["pid"]
         and launch["inode"] == [lease["device"], lease["inode"]]
         and own == [str(M.runtime()["A"].PYTHON), "-I", "-B", "-u", str(expected_script), role,
                     "--attempt", "attempt-001", "--lease-fd", own[9], *suffix]
         and own[9].isdigit() and zero(wait["native_exit"])
         and lane["success"] is True and lane["scope"] == SCOPES[key],
         "WAVE27_WRONG_TECH265_LANE_ORIGINAL_PARENT:" + key)
    ordered(launch["at"], wait["at"], parent["at"])
    report = P.exact(home / "LANE_RESULT.json", lane["original_lane_result"])
    dispatch = P.exact(home / "DISPATCH.json", report["dispatch"])
    rows = report["results"] if key == "188808" else report["actual"]
    need(report["status"] == status and report.get("scope", SCOPES[key]) == SCOPES[key]
         and report["keys"] == 79632 and report["frozen_numeric_samples"] == 0 and len(rows) == 2
         and set(lane["original_native_waits"]) == {"compute", "check"}, "WAVE27_WRONG_TECH265_LANE_RESULT:" + key)
    identities = []
    for row, phase, attempt in zip(rows, ("compute", "check"), ("A-001", "B-001"), strict=True):
        native = home / "native" / attempt
        launched = P.exact(native / (phase + ".launch.json"), row["launch"])
        waited = P.exact(native / (phase + ".exit.json"), row["wait"])
        P.exact(home / (attempt + ".json"), row["receipt"])
        need(row["wait"] == lane["original_native_waits"][phase]
             and waited["source"] == "OWN_SUBPROCESS_WAIT" and zero(waited["native_exit"])
             and waited["reason"] is None and waited["effects"] is False
             and launched["pid"] == waited["pid"] == launched["identity"][0]
             and launched["identity"] == waited["identity"] and launched["lock_fd_inherited"] is True
             and launched["shared_lock"] == lease["path"]
             and 0 <= waited["peak_sampled_rss"] <= launched["rss_cap"],
             "WAVE27_WRONG_TECH265_NATIVE_A_B:" + key + ":" + phase)
        identities.append(tuple(launched["identity"]))
    need(identities[0] != identities[1], "WAVE27_TECH265_DISTINCT_NATIVE_A_B_REQUIRED")
    return wait, lane | {"dispatch": report["dispatch"], "native_actions": rows}


def technical_final(state, lock, cross):
    launch_ref, launch = terminal(ATTEMPT / "COORDINATOR_LAUNCH.json")
    parent_ref, parent = terminal(ATTEMPT / "COORDINATOR_NATIVE_WAIT.json")
    log_refs(parent, ATTEMPT / "coordinator.stdout", ATTEMPT / "coordinator.stderr")
    need(type(parent["actual_exit"]) is int and zero(parent["actual_exit"]),
         "WAVE27_FAILED_ACTUAL_TECH265_PARENT_PRESERVE:" + str(parent["actual_exit"]))
    slot_ref = P.pin(ATTEMPT / "SLOT.json")
    slot = P.exact(ATTEMPT / "SLOT.json", launch["slot"])
    earlier = slot["predecessor"]
    pair_script = TECH / "pair.py"
    need(launch["status"] == "ACTUAL_PAIR_PARENT_SPAWNED_ON_SAME_INODE"
         and launch["pid"] == parent["pid"] and type(parent["pid"]) is int and parent["pid"] > 1
         and launch["process"].split()[0] == str(parent["pid"])
         and f"{pair_script} attach --attempt attempt-001 --slot-sha256 {slot_ref['sha256']} --lease-fd " in launch["process"]
         and launch["lock"] == earlier["lease"] == lock and launch["previous_cross_release"] == cross["same_inode_release"]
         and slot["attempt"] == "attempt-001" and slot["issuer"] == ISSUER and slot["scopes"] == SCOPES
         and slot["decision"] == "CONTINUE_2010_188808_AND_2011_198252_ON_ONE_INHERITED_LEASE"
         and launch["lane2011_order"] == slot["lane11_order"] == P.pin(TECH_ORDER)
         and earlier["fiscal128_formal"] == state["actual_fiscal128"]["final"]
         and earlier["paired_formal"] == cross["original_daily_month_formal"]
         and earlier["paired_release"] == cross["original_daily_month_release"]
         and earlier["cross2017"] == cross["authorization_fields"],
         "WAVE27_WRONG_TECH265_OWNER_OR_CROSS_PREDECESSOR")
    ordered(cross["closed_at"], slot["start_at"], launch["at"], slot["end_at"])
    run = ATTEMPT / "RUN"
    result_ref, result = terminal(run / "PAIR_RESULT.json")
    need(json.loads((ATTEMPT / "coordinator.stdout").read_bytes()) == result_ref
         and result["status"] == "BOTH_ORIGINAL_LANES_PASSED"
         and result["slot"] == slot_ref and result["lease"] == lock and result["formal_credit"] == 0
         and set(result["lanes"]) == set(SCOPES), "WAVE27_BOTH_REAL_TECH265_LANES_REQUIRED")
    lanes = {}
    for key in SCOPES:
        wait, lanes[key] = original_lane(run, key, result["lanes"][key], parent, lock, slot_ref, slot)
        ordered(launch["at"], wait["at"])
    release_ref, release = terminal(run / "SAME_INODE_RELEASE.json")
    release_wait_ref, release_wait = terminal(ATTEMPT / "COORDINATOR_RELEASE_WAIT.json")
    log_refs(release_wait, ATTEMPT / "coordinator.release.stdout", ATTEMPT / "coordinator.release.stderr")
    need(zero(release_wait["actual_exit"])
         and json.loads((ATTEMPT / "coordinator.release.stdout").read_bytes()) == release_ref
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["closed"] is True
         and release["pair_result"] == result_ref and release["lease"] == lock,
         "WAVE27_TECH265_TRUE_SAME_INODE_RELEASE_REQUIRED")
    ordered(launch["at"], parent["at"], release["acquired_at"], release["closed_at"], release_wait["at"])
    return {"scope": SCOPES, "launch": launch_ref, "parent": parent_ref, "slot": slot_ref,
            "lane11_order": slot["lane11_order"], "pair": result_ref, "actual_lanes": lanes,
            "release": release_ref, "release_wait": release_wait_ref, "last_predecessor_at": release_wait["at"]}


def ready(state, resources):
    fiscal = state["actual_fiscal128"]
    lock = fiscal["lock"]
    reader = M.load_source("_wave27_actual_cross_predecessor", CROSS_MODULE, CROSS_SHA)
    inode = reader.B.lock_identity(Path(lock["path"]))
    need(resources["lock_acquisition_attempted"] is False and resources["shared_lock"] == inode == lock,
         "WAVE27_EXACT_ORIGINAL_LOCK_METADATA_REQUIRED")
    daily_run = state["priority"]
    daily = M.bound(daily_run["adopted_daily_monthly"])
    try:
        cross = reader.CrossReadback().cross_readback(lock)
    except reader.Pending as issue:
        raise M.readiness.Waiting(str(issue)) from issue
    need(cross["original_daily_month_formal"] == daily["original_formal"]
         and cross["original_daily_month_release"] == daily_run["daily_monthly_release"]
         and cross["phase_exits"] == {"A": 0, "B": 0}
         and (cross["acceptance"]["keys"], cross["acceptance"]["fixed_HELD_samples"]) == (16484, 46),
         "WAVE27_WRONG_CROSS2017_000_008_READBACK")
    cross["authorization_fields"] = reader.authorization_fields(cross)
    # The earlier reader reports observed whole-book hashes. Only retain immutable
    # Cross evidence here so an unrelated posting cannot rewrite a signed witness.
    cross["acceptance"].pop("books")
    tech = technical_final(state, lock, cross)
    if resources["open_descriptor_pids"]:
        raise M.readiness.Waiting("WAIT_WAVE27_PRODUCTION_INODE_UNUSED")
    caps = M.bound(M.bound(state["older_licensed_anchor"])["frozen_anchor"])["caps"]
    if not (resources["available_memory_bytes"] >= caps["rss_bytes"]
            and resources["available_disk_bytes"] >= caps["disk_reserve_bytes"] + caps["output_bytes"]):
        raise M.readiness.Waiting("WAIT_WAVE27_ORIGINAL_RESOURCE_FLOOR")
    return {"fiscal128": fiscal, "daily_month": daily_run["adopted_daily_monthly"], "cross26": cross,
            "tech265": tech, "same_inode": lock, "cross_release_at": tech["last_predecessor_at"],
            "queue": state["queue"], "current_bookkeeping": {"books": state["formal_books"]}}
