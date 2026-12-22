"""Recheck the original pair metadata, current capacity and the exact Wave26 prerequisite."""
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight as P

HERE, LANES, W33 = P.HERE, P.LANES, P.W33
WF = LANES / "fiscal/wave26_next_frozen_candidate"
A26 = WF / "adoption_candidate"
R26 = WF / "attempt-001"
BOARD = R26 / "controller_launch"
LOCK = LANES / "v12-heavy.lock"
PAIR = ("other39-daily6.01.2024", "month61.31.2018")
DAY, MONTH = PAIR
DAXIS, MAXIS = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
OLD_AXES = {DAXIS: [903, 53891400], MAXIS: [661, 19041943]}
NEXT_AXES = {DAXIS: [904, 53960706], MAXIS: [662, 19069210]}
FISCAL = "fiscal162.202006.202007"
BOOK = "阶段进度百分比_当前.json"
EVENTS = "验收记录.jsonl"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def inode(path):
    require(path.is_file() and path.resolve() == path and path.stat().st_nlink == 1, "WRONG_CANONICAL_LEASE_METADATA")
    st = path.stat()
    return {"path": str(path), "device": st.st_dev, "inode": st.st_ino}


def timestamp(*values):
    times = list(map(datetime.fromisoformat, values))
    require(all(t.utcoffset() is not None for t in times) and times == sorted(times), "PREDECESSOR_TIME_ORDER_DRIFT")


def read_exact(ops, path, ref):
    require(Path(ref["path"]) == path, "WRONG_ORIGINAL_RECEIPT_ADDRESS:" + str(path))
    return ops.read(ops.checked(ref))


def zero(n):
    return type(n) is int and n == 0


def fiscal128(ops, current, wave33, lock):
    final_path = A26 / "FINAL_READBACK.json"
    wait_path = BOARD / "WAIT.json"
    wait_ref = ops.pin(wait_path) if wait_path.is_file() else None
    if wait_ref:
        wait = read_exact(ops, wait_path, wait_ref)
        require(wait["scope"] == FISCAL and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
                "WAVE26_NATIVE_PARENT_NONZERO_OR_FOREIGN_PRESERVE")
    if not final_path.is_file():
        return {"status": "WAIT_FOR_WAVE26_ACTUAL_AB_FORMAL128_AND_SAME_INODE_RELEASE",
                "formal_needed": str(final_path), "actual_wait": wait_ref}
    final_ref = ops.pin(final_path)
    final = read_exact(ops, final_path, final_ref)
    formal = read_exact(ops, A26 / "FORMAL_ACCEPTANCE.json", final["formal_receipt"])
    native = read_exact(ops, BOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    released = read_exact(ops, BOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    review = read_exact(ops, A26 / "INDEPENDENT_REVIEW.json", final["independent_review"])
    stage = read_exact(ops, R26 / "STAGING.json", native["staging"])
    publish = read_exact(ops, R26 / "VERIFICATION.json", native["production_verification"])
    price = stage["predecessors"]["price77_64"]
    actual_price_file = LANES / "technical/recursive77_remaining_nine_candidate/adoption_candidate/FINAL_READBACK.json"
    price_formal = read_exact(ops, actual_price_file, price["final"])
    price_ref = price_formal["formal_same_inode_release"]
    price_release_path = Path(price_ref["path"])
    require(price_release_path.parent.parent == actual_price_file.parent and price_release_path.name == "FORMAL_SAME_INODE_RELEASE.json",
            "PRICE77_64_WRONG_SAME_INODE_RELEASE_FILE")
    price_release = read_exact(ops, price_release_path, price_ref)
    for receipt in (released, price_release):
        require({k: receipt[k] for k in lock} == lock and receipt["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
                and receipt["acquired"] is receipt["closed"] is True, "FORMAL_PREDECESSOR_ORIGINAL_INODE_NOT_CLOSED")
    post_ref = final["post_wait"]
    post_path = Path(post_ref["path"])
    require(post_path.parent.parent == A26 and post_path.parent.name in ("post-001", "post-002")
            and post_path.name == "POST_WAIT.json", "WAVE26_WRONG_FORMAL_PROCESS_OWNER")
    post = read_exact(ops, post_path, post_ref)
    launch = read_exact(ops, post_path.with_name("POST_LAUNCH.json"), post["launch"])
    latest = json.loads(current["raw"][BOOK])["FISCAL162_formal_axis_current"]
    events = [row for line in current["raw"][EVENTS].splitlines() if (row := json.loads(line)).get("task_id") == FISCAL
              and row["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    require(final["status"] == "WAVE26_FISCAL128_READBACK" and final["scope"] == formal["scope"] == FISCAL
            and (formal["official_months"], formal["official_keys"]) == (128, 49305672)
            and (len(latest["accepted_periods"]), latest["accepted_keys"]) == (128, 49305672)
            and formal["status"] == "PASS_FISCAL_202006_202007_OFFICIAL" and formal["repeat_added"] == 0
            and formal["original_journal_review"] == final["independent_review"]
            and review["scope"] == FISCAL and review["official_added"] == 0
            and (publish["keys"], publish["prespecified_samples"], publish["prespecified_differences"]) == (784080, 5832, 0)
            and price_formal["status"] == "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
            and price["formal_axis_counts"] == [64, 277130, 2590, 5180]
            and price_ref == price["formal_same_inode_release"]
            and final["native_wait"] == native["parent_actual_wait"] == released["native_parent_wait"] == wait_ref
            and native["release"] == final["same_inode_release"] and native["scope"] == FISCAL
            and post["scope"] == launch["scope"] == FISCAL and post["source"] == "ACTUAL_PARENT_WAIT"
            and launch["source"] == "ACTUAL_CHILD_LAUNCH" and post["pid"] == launch["pid"] and zero(post["exit"])
            and post["stdout"] == ops.pin(post_path.with_name("post.stdout"))
            and post["stderr"] == ops.pin(post_path.with_name("post.stderr"))
            and events == [final["formal_event"]] and events[0]["periods"] == ["202006", "202007"],
            "WAVE26_WRONG_ACTUAL_FORMAL128_OR_PRICE77_LINEAGE")
    for phase in ("compute", "check"):
        phase_wait = read_exact(ops, R26 / "run-001" / (phase + ".exit.json"), native["native"][phase]["wait"])
        require(phase_wait["source"] == "OWN_SUBPROCESS_WAIT" and zero(phase_wait["exit_code"])
                and phase_wait["pid"] == native["native"][phase]["pid"], "WAVE26_WRONG_ACTUAL_NATIVE_PHASE")
    timestamp(wave33["at"], price_release["closed_at"], price["formal_post_wait_at"],
              native["native"]["compute"]["started"], native["native"]["compute"]["exited"],
              native["native"]["check"]["exited"], wait["at"], released["closed_at"], post["at"], final["at"])
    return {"status": "ACTUAL_WAVE26_FORMAL128_AND_RELEASE_OBSERVED", "final": final_ref,
            "actual_native": final["native_readback"], "actual_native_wait": wait_ref, "post_wait": post_ref,
            "same_inode_release": final["same_inode_release"], "price77_final": price["final"],
            "counts": [128, 49305672]}


def resources(day, month):
    total = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.memsize"], text=True, timeout=5))
    pressure = subprocess.check_output(["/usr/bin/memory_pressure", "-Q"], text=True, timeout=5)
    text = re.search(r"System-wide memory free percentage:\s*(\d+)%", pressure)
    require(text is not None, "ACTUAL_OS_MEMORY_PRESSURE_NOT_READ_BACK")
    free = total * int(text.group(1)) // 100
    disk = shutil.disk_usage(HERE).free
    day_caps, month_caps = day["caps"], month["resource"]["work_resource"]
    totals = {k: day_caps[k] + month_caps[k] for k in ("rss_bytes", "threads", "output_bytes")}
    totals["required_disk_bytes"] = day_caps["min_free_disk_bytes"] + totals["output_bytes"]
    totals["observed_memory_bytes"] = free
    totals["observed_disk_bytes"] = disk
    totals["fits"] = free >= totals["rss_bytes"] and disk >= totals["required_disk_bytes"]
    return totals


def openers(lock):
    ps = subprocess.run(["lsof", "-nP", "-Fp", str(lock)], text=True, capture_output=True, check=False, timeout=8)
    require(ps.returncode in (0, 1) and not ps.stderr.strip(), "LOCK_OPENERS_UNAVAILABLE")
    pids = sorted({int(line[1:]) for line in ps.stdout.splitlines() if line.startswith("p")})
    require(bool(pids) == (ps.returncode == 0), "LOCK_OPENERS_AMBIGUOUS")
    return pids


def build(run_root):
    ops = P.origin()
    P.read_guard(set())
    queue_ref = ops.pin(run_root / "QUEUE_SCAN.json")
    scan = read_exact(ops, run_root / "QUEUE_SCAN.json", queue_ref)
    dref, mref = [ops.pin(run_root / name) for name in ("DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json")]
    day = ops.read(ops.checked(dref))
    month = ops.read(ops.checked(mref))
    scope = day["frozen"]
    control = ops.read(ops.checked(month["control"]))
    md = control["month"]
    year = ops.read(ops.checked(md["year_readset"]))
    snapshot = ops.H.raw_formal()
    formal = ops.formal_pins(snapshot)
    require(formal == scan["formal_three_books"], "FORMAL_BOOKS_MOVED_REFRESH_ALL_THREE_READONLY")
    prior_formal, _, _ = ops.verify_pair(snapshot)
    former_final = ops.read(P.FINAL)
    require(former_final["native_wait"] == prior_formal["parent_actual_wait"]
            and former_final["native_result"] == prior_formal["pair"]
            and former_final["same_inode_release"] == prior_formal["same_inode_release"]
            and former_final["counts"] == prior_formal["counts"] == OLD_AXES,
            "EXACT_WAVE33_FINAL_AND_NATIVE_PARENTS_REQUIRED")
    require((day["scope"], month["scope"]) == PAIR and day["queue"] == month["queue"] == queue_ref
            and scan["daily"]["original_first_ordinal"] == 198
            and scan["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
            and scan["monthly"]["unowned_in_frozen_order"][0] == MONTH
            and not scan["monthly"]["retained"]["read_only_adoption_candidates"]
            and (scope["keys"], scope["samples"], scope["frame_count"], md["keys"], md["samples"]) == (69306, 72, 1378, 27267, 1464),
            "PAIR_SCOPE_QUEUE_OR_NUMERIC_SHAPE_DRIFT")
    reads = {k: year[k] for k in ("prepared_payloads", "public_references", "B_payloads")}
    daily_refs = {ref["path"]: ref for ref in scope["input_refs"]}
    monthly_refs = {ref["path"]: ref for rows in reads.values() for ref in rows}
    calendar = scope["calendar"]
    require(daily_refs.keys() & monthly_refs.keys() == {calendar["path"]} and daily_refs[calendar["path"]] == monthly_refs[calendar["path"]]
            and not set(x["path"] for x in scope["cache"]) & monthly_refs.keys(),
            "ONLY_PUBLIC_CALENDAR_MAY_BE_SHARED")
    physical_metadata = {"daily_prepared": [P.check_stat(ref) for ref in scope["cache"]]}
    physical_metadata.update({"month_" + name: [P.check_stat(ref) for ref in members] for name, members in reads.items()})
    require(scope["mask_and_targets"]["verified_prepared_parquet_hashes"] == scope["mask_and_targets"]["raw_archive_reads"] == 0
            and month["admission"]["body_open_count"] == 0 and month["raw_quotes_opened"] is month["payload_rows_decoded"] is False
            and day["original_plan"]["installed_exit"]["exit"] == 0, "METADATA_OR_ORIGINAL_PLAN_EVIDENCE_DRIFT")
    month_no_effect = ops.read(ops.checked(control["native_empty_plan"]))
    require(month_no_effect["inert_child_exit"] == 78, "ORIGINAL_MONTHLY_INERT_CHILD_NOT_REFUSED")
    lock, private = inode(LOCK), inode(Path(md["private_lock"]))
    require((lock["device"], lock["inode"]) != (private["device"], private["inode"]) and not openers(private["path"]),
            "MONTHLY_PRIVATE_LEASE_REQUIRES_OTHER_INODE_AND_NO_OPENERS")
    on_disk = openers(LOCK)
    cap = resources(scope, control)
    prior = fiscal128(ops, snapshot, former_final, lock)
    require(ops.H.raw_formal() == snapshot and inode(LOCK) == lock, "OFFICIAL_BOOK_OR_LOCK_SNAPSHOT_CHANGED")
    day_plan = day["original_plan"]
    node = ops.read(ops.checked(md["node"]))
    return {"status": "EXACT_SOURCE_PLANS_READONLY_PREDECESSOR_" + (
            "READY" if prior["status"].startswith("ACTUAL_") and not on_disk and cap["fits"] else "WAITING"),
        "at": datetime.now(timezone.utc).isoformat(), "pair": list(PAIR), "original_queue": queue_ref,
        "books_observed": formal, "wave33": {"final": ops.pin(P.FINAL), "formal": ops.pin(P.FORMAL),
        "native_pair": prior_formal["pair"], "native_wait": prior_formal["parent_actual_wait"],
        "same_inode_release": prior_formal["same_inode_release"], "actual_formal_wait": former_final["post_wait"]},
        "required_fiscal_after_wave33": prior, "original_production_inode": lock, "open_pids": on_disk,
        "monthly_private_inode": private, "capacity": cap, "if_both_formal": NEXT_AXES,
        "shared_public_calendar": calendar, "disjoint_prepared_payloads": True,
        "licensed_physical_metadata_without_body_hash": physical_metadata,
        "daily": {"proof": dref, "keys": scope["keys"], "samples": scope["samples"], "frames": scope["frame_count"],
                  "parts": len(scope["cache"]), "stored_bytes": scope["cache_encoded_bytes"], "inputs": len(daily_refs),
                  "observed_metadata_opens": scope["observed_approved_payload_opens"], "scope": scope["scope"],
                  "control_plan": day_plan["validated_config"], "control_policy": day_plan["validated_policy"],
                  "original_owned_prepare_only": day["ownership"]["metadata_prepare_only"], "resume_policy": "fresh_only"},
        "month": {"proof": mref, "keys": md["keys"], "samples": md["samples"], "states": year["frozen_B_states"]["states"],
                  "parts": control["year_counts"], "frozen_readset": md["year_readset"], "independent_manifest": month["owner_evidence"]["frozen_B_expectation"],
                  "old_stopped_lane": month["owner_evidence"]["old_lane_terminal"], "old_complete_reuse_count": 0,
                  "control": month["control"], "native_plan": md["node"], "resume_policy": node["task"]["resume_policy"],
                  "pinned_body_counts": {k: len(v) for k, v in reads.items()}, "encoded_payload_bytes": sum(ref["bytes"] for ref in monthly_refs.values())},
        "original_dual_supervisor": {name: ops.pin(W33 / name) for name in ("controller.py", "native.py", "month_adapter.py", "borrow.py")},
        "original_interface": {"engine_release": ops.read(W33 / "PAIR_INPUTS.json")["original_pair_release"],
            "day_scope": {"bucket": 1, "year": 2024, "proposed_owner": str(HERE / "branches" / DAY),
                "original_compute_plan_argv": day_plan["original_compute_argv"], "original_check_plan_argv": day_plan["original_B_argv"]},
            "month_scope": {"bucket": 31, "year": 2018, "proposed_owner": str(HERE / "branches" / MONTH),
                "original_compute_plan_argv": node["task"]["command"], "original_check_plan_argv": node["task"]["check_command"]},
            "joint_engine_callbacks": ["joined", "final_daily_plan", "month_preflight", "collect_real"],
            "production_registration_created": False},
        "production_lock_opened": False, "production_started": False, "authorization_issued": False, "formal_written": False}


if __name__ == "__main__":
    assert len(sys.argv) <= 2
    run = HERE if len(sys.argv) == 1 else HERE / sys.argv[1]
    assert run.resolve() == run and (run == HERE or run.parent == HERE)
    print(json.dumps(build(run), ensure_ascii=False, indent=2))
