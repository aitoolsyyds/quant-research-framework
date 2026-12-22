"""Attach only the exact 2011/44/198252 lane to the coordinator's inherited lease."""
import argparse
from datetime import datetime, timedelta
import importlib.util
import json
import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
SUPPORT = HERE.parent / "next_legacy_reuse_after_198060_candidate/preflight.py"
support = importlib.util.spec_from_file_location("_sealed_price265_helpers", SUPPORT)
R = importlib.util.module_from_spec(support)
support.loader.exec_module(R)
READONLY = HERE / "ACTUAL_PREVIEW.json"
SOURCE = SUPPORT.with_name("future.py")
SOURCE_SHA = "50a2c19d8dc925bef6007b3484fd14f02dc302f0493b2724b2947d5991aaac8a"
READONLY_SHA = "a84124059ee5dc72335b2c73e89c6768e70713c2d01984b3ddb1a76aae6cbc46"
YEAR, NATIVE, SCOPE = "2011", 198252, "tech265.44.2011.198252"
OWNER = R.GOAL / "technical2011_bucket44_v1"
OUT = OWNER / "runs" / str(NATIVE)
PAIR_ROOT = HERE.parent.parent / "monthly/daily_month_next_after_wave26_candidate"
PAIR_JOB = PAIR_ROOT / "managed_pair_candidate/controller_runs/day01-month31-after-fiscal128"
PAIR_FINAL = PAIR_ROOT / "adoption_candidate/FINAL_READBACK.json"
PAIR_FORMAL = PAIR_FINAL.with_name("FORMAL_POST.json")
WAVE26 = HERE.parent.parent / "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"
CONFIRM = "CONTINUE_TECH265_44_2011_198252_FROM_56_BLOCKS_ONLY"
ORDER_ENV = "PRICE265_2011_198252_ORDER_SHA"
JOB = "2011-198252"


class Pending(ValueError):
    pass


def inherit():
    R.need(R.pin(SOURCE)["sha256"] == SOURCE_SHA, "ORIGINAL_LANE_SOURCE_DRIFT")
    saved = sys.modules.get("preflight")
    sys.modules["preflight"] = R
    try:
        return R.module(SOURCE, "_original_2011_reused_supervisor")
    finally:
        if saved is None:
            sys.modules.pop("preflight")
        else:
            sys.modules["preflight"] = saved


original = inherit()


def contract(year):
    R.need(year == YEAR, "EXACT_ORIGINAL_YEAR_REQUIRED")
    ref, raw = R.exact(READONLY)
    R.need(ref["sha256"] == READONLY_SHA, "READ_ONLY_CHECKPOINT_RECEIPT_DRIFT")
    old = json.loads(raw)
    R.need(old["scope"] == SCOPE and old["native"] == NATIVE, "EXACT_NATIVE_ONLY")
    targets = reference(old["frozen_targets"], OWNER / "TARGETS.json")
    scope = reference(old["scope_metadata"], OWNER / "SCOPE_READY.json")
    inputs = [old[k] for k in ("scope_metadata", "frozen_targets", "frozen_queue", "old_queue_launch", "old_queue_stderr",
                               "authorized_basis_historical_ledger", "original_B_sample_set", "input_completion",
                               "native_index", "support_sha", "a_b_adapter")] + old["old_releases"]
    plan = {
        "scope": SCOPE, "native": NATIVE, "old_output": str(OUT), "frozen_days": targets["targets"][str(NATIVE)],
        "date_catalogue": old["frozen_catalogue"], "frame": old["retained_frame_controls"],
        "a_b_source": {"annual": old["annual_entry"], "entry": old["original_B_entry"], "adapter_and_control": inputs},
        "old_actual_a": [{"launch": p["launch"], "wait": p["actual_wait"], "run": p["producer_run"],
                          **({"result": p["original_segment_receipt"]} if "original_segment_receipt" in p
                             else {"error": p["stderr"]})} for p in old["old_actual_a"]],
        "old_body_identity_without_read": old["historical_owned_bodies_stat_only"],
        "old_commit_metadata": old["old_commit_metadata"], "old_offsets": old["old_offsets"],
        "missing_offsets": old["missing_offsets"], "retained_binding": old["retained_binding"],
        "frozen_observation_keys": old["complete_keys"], "prepared_parts_prohibited": old["authoritative_parts_no_reopen"],
        "calendar_metadata": scope["calendar"],
        "recovery": {"operator": old["recovery"]["canonical_operator"], "source": old["recovery"]["c39"],
                     "registry": old["recovery"]["registry"], "old": old["recovery"]["old_alias"],
                     "same_device_inode": old["recovery"]["same_device_inode"]},
    }
    R.need(plan["missing_offsets"] == [24, 20, 16, 12, 8, 4, 0]
           and plan["frozen_observation_keys"] == 79632 and len(plan["old_offsets"]) == 56,
           "FROZEN_BLOCK_AND_CASE_CONTRACT")
    binding = {"scope": SCOPE, "issuer": original.ISSUER, "preflight": ref,
               "supervisor": R.pin(original.SUPERVISOR), "lease_path": str(original.LOCK), "max_minutes": 50,
               "candidate_code": [R.pin(p) for p in (Path(__file__).resolve(), SOURCE, HERE / "preflight.py")]}
    return binding, plan


original.HERE = HERE
original.expected_contract = contract


def reference(ref, path):
    actual, raw = R.exact(path)
    R.need(ref == actual and path.resolve() == path, "CHANGED_EXACT_RECEIPT:" + path.name)
    return json.loads(raw)


def stamp(value):
    result = datetime.fromisoformat(value)
    R.need(result.utcoffset() is not None, "TIMESTAMP_REQUIRES_TIMEZONE")
    return result


def predecessor():
    if not PAIR_FINAL.is_file():
        raise Pending("WAIT_FOR_DAILY01_MONTH31_FORMAL_READBACK_AFTER_FISCAL128")
    final_ref = R.pin(PAIR_FINAL)
    final = reference(final_ref, PAIR_FINAL)
    formal = reference(final["formal_post"], PAIR_FORMAL)
    native = reference(final["native_wait"], PAIR_JOB / "WAIT.json")
    release = reference(final["same_inode_release"], PAIR_JOB / "SAME_INODE_RELEASE.json")
    fiscal = reference(final["fiscal_final"], WAVE26)
    post_path = Path(final["post_wait"]["path"])
    R.need(post_path.parent in (PAIR_FINAL.parent / "post-001", PAIR_FINAL.parent / "post-002")
           and post_path.name == "POST_WAIT.json", "EXACT_PAIR_POST_WAIT_PATH")
    post = reference(final["post_wait"], post_path)
    R.need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
           and final["scope"] == formal["scope"] == ["other39-daily6.01.2024", "month61.31.2018"]
           and final["counts"] == formal["counts"] == {"MONTH61_formal_axis_current": [662, 19069210],
                                                       "OTHER39_daily6_formal_axis_current": [904, 53960706]}
           and final["key_total_this_pair"] == 96573 and final["sample_total_this_pair"] == 1536
           and final["repeat_added"] == 0 and formal["formal_write"] is True
           and native["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
           and all(type(w["native_exit"]) is int and w["native_exit"] == 0 for w in (native, post))
           and final["native_wait"] == release["parent_actual_wait"] == formal["parent_actual_wait"]
           and final["native_result"] == release["pair_result"] == R.pin(PAIR_JOB / "RESULT.json")
           and final["same_inode_release"] == formal["same_inode_release"]
           and fiscal["scope"] == "fiscal162.202006.202007" and fiscal["status"] == "WAVE26_FISCAL128_READBACK"
           and formal["wave26_formal128"]["final"] == final["fiscal_final"]
           and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is True
           and release["closed"] is True and release["path"] == str(original.LOCK)
           and stamp(native["at"]) <= stamp(release["acquired_at"]) <= stamp(release["closed_at"]) <= stamp(post["at"]),
           "EXACT_FORMAL_PAIR_AND_SAME_INODE_PREDECESSOR_REQUIRED")
    return {"paired_formal": final_ref, "paired_parent": final["native_wait"], "paired_release": final["same_inode_release"],
            "fiscal128_formal": final["fiscal_final"], "closed_at": release["closed_at"], "formal_at": post["at"],
            "lease": {k: release[k] for k in ("path", "device", "inode")}}


def order_contract(attempt):
    R.need(re.fullmatch(r"attempt-[0-9]{3}", attempt) is not None and attempt != "attempt-000", "EXACT_NEW_ATTEMPT")
    return {"binding": contract(YEAR)[0], "decision": CONFIRM, "attempt": attempt, "predecessor": predecessor()}


def check_unaccepted():
    status = R.read(R.FACTOR / "技术265进度统计/技术265进度_当前.json")
    R.need(all(not any(str(r["year"]) == YEAR and r["native"] == NATIVE for r in status[field])
               for field in ("computed_rows", "accepted_rows", "zero_sample_rows")), "NATIVE_ALREADY_RECORDED")


def issued(path, digest, fd):
    R.need(os.environ.get("CODEX_THREAD_ID") == original.ISSUER and __debug__, "ORIGINAL_COORDINATOR_ONLY")
    R.need(path.resolve() == path and path.parent.parent == HERE and path.name == "ORDER.json",
           "EXACT_CANDIDATE_ORDER_PATH")
    ref, raw = R.exact(path)
    order = json.loads(raw)
    expected = order_contract(path.parent.name)
    R.need(ref["sha256"] == digest and order == expected | {k: order[k] for k in ("start_at", "end_at")},
           "EXACT_ISSUED_UNALTERED_ORDER")
    start, end = (stamp(order[k]) for k in ("start_at", "end_at"))
    evidence = order["predecessor"]
    R.need(stamp(evidence["formal_at"]) <= start <= original.now() < end
           and end - start <= timedelta(minutes=expected["binding"]["max_minutes"]), "ACTIVE_POST_PREDECESSOR_SLOT")
    st = os.fstat(fd)
    R.need(evidence["lease"] == {"path": str(original.LOCK), "device": st.st_dev, "inode": st.st_ino},
           "INHERITED_FD_MUST_MATCH_PREDECESSOR_INODE")
    return start, end


def worker(home, year, role, task):
    home = Path(home)
    fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    start, end = issued(home.parent / "ORDER.json", os.environ[ORDER_ENV], fd)
    dispatched = R.read(home / "DISPATCH.json")
    R.need((stamp(dispatched["start_at"]), stamp(dispatched["end_at"])) == (start, end)
           and not (OWNER / f"CHECK_{NATIVE}.json").exists(), "DISPATCH_WINDOW_OR_OLD_B_CHANGED")
    plan = original.authorize_worker(home, role, task, year)
    receipt = home / f"{task}.json"
    R.need(not receipt.exists(), "PRESERVE_PRIOR_PHASE_RESULT")
    if role == "check":
        original.validate_wait(home, "compute", "A-001", plan, expected_parent=os.getppid())
    original.read_guard(plan, home, role)
    adapter = OWNER / "adapter.py"
    result = (original.run_a(plan, R.module(adapter, "_original_2011_adapter_a")) if role == "compute"
              else original.run_b(plan, original.bind_original_b(adapter)))
    original.write(receipt, {"scope": SCOPE, "role": role, "task": task, "pid": os.getpid(),
                             "parent": os.getppid(), "result": result, "formal_credit": 0})


def attach(attempt, digest, fd):
    check_unaccepted()
    order = HERE / attempt / "ORDER.json"
    start, end = issued(order, digest, fd)
    home = order.parent / JOB
    R.need(not home.exists(), "PRESERVE_EXISTING_ATTEMPT_NO_RESTART")
    saved = {key: os.environ.get(key) for key in (ORDER_ENV, "PRICE265_YEAR_LANE_DISPATCH_SHA")}
    os.environ[ORDER_ENV] = digest
    try:
        with os.fdopen(os.dup(fd), "rb") as lease:
            return original.supervise_lane(home, YEAR, lease, start, end)
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preview", "order-fields", "attach"))
    parser.add_argument("--attempt", default="attempt-001")
    parser.add_argument("--order-sha256")
    parser.add_argument("--lease-fd", type=int)
    args = parser.parse_args()
    if args.mode == "attach":
        R.need(args.order_sha256 and args.lease_fd is not None, "ISSUED_ORDER_SHA_AND_INHERITED_FD_REQUIRED")
        result = attach(args.attempt, args.order_sha256, args.lease_fd)
    else:
        R.protected_reads()
        check_unaccepted()
        original.check_state(contract(YEAR)[1], complete=False)
        original.bind_original_b(OWNER / "adapter.py")
        result = order_contract(args.attempt)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Pending as error:
        print(json.dumps({"status": "PENDING_NO_COMPUTE", "reason": str(error), "production_lock_opened": False}))
        raise SystemExit(75)
    except (AssertionError, KeyError, IndexError, OSError, ValueError) as error:
        print(json.dumps({"status": "FAILED_PRESERVE", "reason": str(error)}), file=sys.stderr)
        raise SystemExit(1)
