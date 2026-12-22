"""Read the exact frozen queue, Wave30 adoption and Wave14 handoff without a lease."""

from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
MONTHLY = WAVE.parent
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
FACTOR = ROOT / "因子研究与量化选股"
BOOKS = FACTOR / "中控/新中控接手_2026-12-01"
PREVIOUS = MONTHLY / "wave30"
FISCAL = LANES / "fiscal/wave20"
CROSS = LANES / "cross26/wave14"
FISCAL_SCOPE = "fiscal162.201906.201907"
CROSS_SCOPE = "cross26.00.2016.segment.144_152"
DAY, MONTH = "other39-daily6.62.2023", "month61.33.2017"
DAY_OWNER = FACTOR / "V1.2全量验收/daily6_wave20_62_2023_run_001"
MONTH_OWNER = HERE / "branches" / MONTH
CROSS_OWNER = FACTOR / "V1.2全量验收/cross26_wave14_2016_00_offsets144_152_run_001"
PARENT = CROSS / "continuation_wait"
CLOSE = PARENT / "SAME_INODE_RELEASE.json"
ISSUER = "REF_REDACTED"
sys.path.insert(0, str(MONTHLY / "wave17"))
from pair_parent import checked, load, need, pin, read


class Pending(RuntimeError):
    """An original prerequisite does not yet have complete receipts."""


def exact(ref, path):
    need(Path(ref["path"]) == path, "WRONG_ORIGINAL_RECEIPT " + str(path))
    return read(checked(ref))


def timestamp(value):
    value = datetime.fromisoformat(value)
    need(value.utcoffset() is not None, "TIMESTAMP_ZONE_REQUIRED")
    return value


def lock_identity(row):
    return {k: row[k] for k in ("path", "device", "inode")}


def cross_identity(row):
    need(row["task"] == CROSS_SCOPE and Path(row["owner"]) == CROSS_OWNER, "OLD_OR_WRONG_CROSS_SEGMENT")
    need(row["keys"] == 16640 and row["states"] == {"HELD": 16640} and row["fixed_state_samples"] == 16 and
         row["finite_numeric_samples"] == row["formal_credit"] == row["formal_writes"] == 0 and
         row["whole_year_complete"] is False and row["isolated_combined_keys"] == 161226 and
         row["isolated_combined_state_samples"] == 190, "WRONG_CROSS_FROZEN_GRID_OR_B_COUNTS")


def fiscal_receipt():
    file = FISCAL / "adoption_candidate/FORMAL_ACCEPTANCE.json"
    if not file.is_file():
        raise Pending("WAITING_FOR_FISCAL116_ORIGINAL_FORMAL_ACCEPTANCE")
    ref = pin(file)
    result = exact(ref, file)
    need(result["status"] == "PASS_FISCAL_201906_201907_OFFICIAL" and result["scope"] == FISCAL_SCOPE and
         (result["keys_this_pair"], result["samples_this_pair"]) == (778086, 5832) and
         (result["official_months"], result["official_keys"]) == (116, 44623548) and result["repeat_added"] == 0,
         "WRONG_FISCAL116_FORMAL_PREREQUISITE")
    return ref, result


def cross_gate(lock, formal):
    fiscal_ref, fiscal = fiscal_receipt()
    need(formal == fiscal_ref, "EXACT_FISCAL116_RECEIPT_REQUIRED_BY_CROSS")
    paths = [CROSS / "NATIVE_RESULT.json", PARENT / "WAIT.json", CLOSE]
    absent = [path.name for path in paths if not path.is_file()]
    if absent:
        if (CROSS / "ATTEMPT_FAILURE.json").exists():
            raise ValueError("WAVE14_CROSS_FAILED_ORIGINAL_ATTEMPT")
        raise Pending("WAITING_FOR_CROSS26_WAVE14_144_152: " + ", ".join(absent))
    result_ref, wait_ref, release_ref = map(pin, paths)
    result, wait, release = (exact(ref, path) for ref, path in zip(
        (result_ref, wait_ref, release_ref), paths, strict=True))
    cross_identity(result)
    launch = exact(wait["launch"], PARENT / "LAUNCH.json")
    for key in ("stdout", "stderr"):
        need(checked(wait[key]) == PARENT / f"native.{key}", "WRONG_CROSS_PARENT_LOG")
    slot_ref = launch["slot"]
    slot = exact(slot_ref, CROSS / "COORDINATOR_SLOT.json")
    continuation = exact(slot["continuation_contract"], CROSS / "CONTINUATION.json")
    expected_order = [FISCAL_SCOPE, ["price265_std5_v3_2010_03_195587", "price265_std5_v3_2010_03_195971"]]
    need(slot["task"] == continuation["task"] == CROSS_SCOPE and
         slot["issuer_chat"] == ISSUER and Path(slot["output_owner"]) == CROSS_OWNER and
         slot["queue_order"] == continuation["queue_order"] == expected_order and
         slot["prerequisites"] == continuation["prerequisites"] and
         slot["prerequisites"]["fiscal"]["formal"] == fiscal_ref and
         slot["prerequisites"]["technical"]["same_inode"] == lock and
         slot["prerequisites"]["fiscal"]["same_inode"] == lock and
         slot["prepared_plan"] == continuation["prepared_plan"] == pin(CROSS / "PREPARED_PLAN.json") and
         checked(slot["launcher"]) == CROSS / "board144.py", "CROSS_HANDOFF_SLOT_SCOPE_OR_ORDER_DRIFT")
    need(launch["argv"][-4:] == [str(CROSS / "board144.py"), "run", "--slot-sha256", slot_ref["sha256"]] and
         wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0,
         "CROSS_ACTUAL_PARENT_WAIT_REQUIRED")
    acquisition = exact(result["acquisition"], CROSS / "LOCK_ACQUIRED.json")
    leaving = exact(result["leaving"], CROSS / "LEAVING_LOCK.json")
    need(acquisition["slot"] == slot_ref and acquisition["task"] == CROSS_SCOPE and
         acquisition["pid"] == leaving["pid"] == wait["pid"] == launch["pid"] and
         leaving["acquisition"] == result["acquisition"] and
         all(acquisition[k] == leaving[k] == lock[k] for k in ("device", "inode")) and
         lock_identity(result["lock_after"]) == lock_identity(release) == lock and
         wait["pid"] not in result["lock_after"]["observed_open_pids"] and
         release["native_parent_wait"] == wait_ref and release["verification"] == result_ref and
         release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is True and
         release["closed"] is True, "CROSS_EXACT_SAME_INODE_ACTUAL_PARENT_RELEASE_REQUIRED")
    need(result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and
         set(result["native_terminals"]) == {"compute", "check"}, "CROSS_ORIGINAL_AB_REQUIRED")
    clocks = [fiscal["at"], slot["prerequisites"]["coordinator_start_after"], slot["start_at"], launch["at"], acquisition["at"]]
    child_pids = set()
    child_launches = {}
    for phase in ("compute", "check"):
        refs = result["native_terminals"][phase]
        ref, = refs
        folder = CROSS / "native" / CROSS_SCOPE
        terminal = exact(ref, folder / f"{phase}.exit.json")
        child_launches[phase] = pin(folder / f"{phase}.launch.json")
        started = read(checked(child_launches[phase]))
        argv_suffix = ([str(CROSS_OWNER / "PLAN_REF.json"), str(CROSS_OWNER / "output")] if phase == "compute" else
                       [str(CROSS_OWNER / "VALIDATION_PLAN_REF.json"), str(CROSS_OWNER / "validation_output")])
        need(terminal["source"] == "OWN_SUBPROCESS_WAIT" and type(terminal["native_exit"]) is int and
             terminal["native_exit"] == 0 and terminal["reason"] is None and
             terminal["pid"] == started["pid"] == terminal["identity"][0] and
             terminal["identity"] == started["identity"] and terminal["pid"] not in child_pids and
             started["argv"][-2:] == argv_suffix and started["effects"] is terminal["effects"] is False and
             0 < terminal["peak_sampled_rss"] <= started["rss_cap"] == 1 << 30 and
             terminal["pid"] not in result["lock_after"]["observed_open_pids"],
             "CROSS_ORIGINAL_CHILD_WAIT_IDENTITY_DRIFT " + phase)
        child_pids.add(terminal["pid"])
        if "at" in terminal:
            need(timestamp(acquisition["at"]) <= timestamp(terminal["at"]) <= timestamp(leaving["at"]),
                 "CROSS_ORIGINAL_CHILD_WAIT_OUTSIDE_LEASE")
    clocks.extend([leaving["at"], wait["at"], release["acquired_at"], release["closed_at"]])
    ordered = list(map(timestamp, clocks))
    need(ordered == sorted(ordered) and timestamp(acquisition["at"]) < timestamp(slot["end_at"]),
         "CROSS_CUSTODY_AND_CLOSE_TIME_ORDER")
    complete = exact(result["completion"], CROSS_OWNER / "COMPLETED.json")
    group = complete["validated_group"]
    queue = exact(result["queue"], CROSS_OWNER / "CONTINUATION_QUEUE.json")
    final_segment = queue["jobs"][-1]
    report = exact(result["comparison"], CROSS_OWNER / "validation_output/PARTIAL_CHECK.json")
    need(complete["status"] == "SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE" and
         final_segment["id"] == "144_152" and final_segment["offsets"] == [144, 152] and len(queue["jobs"]) == 10 and
         group["check_exit"] == result["native_terminals"]["check"][0] and group["check_launch"] == child_launches["check"] and
         report["independent_samples"] == 16 and report["states"] == {"HELD": 16640} and report["differences"] == 0,
         "CROSS_ORIGINAL_B_FIXED_STATE_RESULT_DRIFT")
    need({Path(ref["path"]).name for ref in result["files"]} ==
         {"part144.jsonl.gz", "ranks144.json.gz", "part152.jsonl.gz", "ranks152.json.gz"} and
         len(result["files"]) == 4, "CROSS_NATIVE_OUTPUT_GRID_DRIFT")
    for ref in result["files"]:
        need(checked(ref).parent == CROSS_OWNER / "output", "CROSS_NATIVE_OUTPUT_OWNER_DRIFT")
    return {"scope": CROSS_SCOPE, "native_result": result_ref, "parent_actual_wait": wait_ref,
            "same_inode_release": release_ref, "cross_closed_at": release["closed_at"], "fiscal": fiscal_ref}


def fresh_owners():
    controls = (HERE / "PAIR_ISSUED.json", DAY_OWNER, HERE / "branches", HERE / "NATIVE_RESULT.json")
    need(not any(os.path.lexists(path) for path in controls), "DUPLICATE_CURRENT_PAIR_OWNER_OR_CLAIM")
    monthly_original = load("_wave31_original_historic_month_owners", MONTHLY / "wave2/resume_monthly.py")
    monthly_candidates = [*monthly_original.historical_paths(MONTH), *MONTHLY.glob(f"wave*/{MONTH}"),
                          *MONTHLY.glob(f"wave*/pair_controller*/branches/{MONTH}")]
    any_day = FACTOR / "V1.2全量验收"
    need(not any(os.path.lexists(p) for p in monthly_candidates) and
         not list(any_day.glob("daily6_wave*_62_2023_run_*")), "DUPLICATE_HISTORICAL_SCOPE_OWNER")


def no_shared_access():
    def audit(event, args):
        if event in ("fcntl.flock", "fcntl.lockf"):
            raise ValueError("NO_LOCK_OPERATION_DURING_READ_ONLY_PREFLIGHT")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if path.suffix == ".lock":
            raise ValueError("NO_LOCK_FILE_OPEN_DURING_READ_ONLY_PREFLIGHT")
        if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need(path.is_relative_to(HERE), "NO_SHARED_WRITE_DURING_READ_ONLY_PREFLIGHT")
    sys.addaudithook(audit)
