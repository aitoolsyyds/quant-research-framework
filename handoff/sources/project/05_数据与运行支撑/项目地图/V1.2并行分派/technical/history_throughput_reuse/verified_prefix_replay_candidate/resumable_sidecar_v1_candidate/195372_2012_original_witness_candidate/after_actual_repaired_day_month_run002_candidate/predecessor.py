"""Require the actual repaired day/month formal result in the sealed V3 chain."""
from hashlib import sha256
import json
from pathlib import Path
from types import ModuleType

HERE = Path(__file__).resolve().parent
V3 = HERE.parent / "after_actual_fiscal_cross_recovery_candidate"
SOURCE = V3 / "predecessor.py"
SOURCE_SHA = "0ae829100f4e59633446828259ddf145967bf13619bd18ce082d8d097c8618e0"
DAY_REPAIR = "daily_month_next_after_wave27_import_recovery_candidate"
JOB_NAME = "day02-month33-after-cross016-024"

raw = SOURCE.read_bytes()
if SOURCE.resolve() != SOURCE or sha256(raw).hexdigest() != SOURCE_SHA:
    raise ValueError("EXACT_195372_V3_PREDECESSOR_SOURCE_DRIFT")
v3 = ModuleType("_195372_v3_day_month_predecessor")
v3.__file__ = str(SOURCE)
exec(compile(raw, str(SOURCE), "exec"), vars(v3))

v2 = v3.v2
PROJECT, LANES, LOCK = v2.PROJECT, v2.LANES, v2.LOCK
Pending, need, pin, read, exact, timestamp = v2.Pending, v2.need, v2.pin, v2.read, v2.exact, v2.timestamp
inode, order, zero, stream_refs, preview_idle = v2.inode, v2.order, v2.zero, v2.stream_refs, v2.preview_idle
DAY = LANES / "monthly" / DAY_REPAIR
MANAGED = DAY / "managed_pair_candidate"
ADOPT = DAY / "adoption_candidate"
JOB = MANAGED / "controller_runs" / JOB_NAME
FINAL = ADOPT / "FINAL_READBACK.json"
OUTER = DAY / "controller_after_cross_run_002"
FAILED_REPAIRED_OUTER = DAY / "controller_after_cross_run_001"
FAILED_REPAIRED_OUTER_SHA = "ab05d06ef9e808af03dfa807cca435fb143d6c133401b9c7d7b59bd4f4039404"
FAILED_REPAIRED_STAGE_SHA = "7be8427452c5c80efed10da34d280c5648004a9a189923da9fd719d32146953e"
OLD_FAILED = (v2.DAY_ROOT / "controller_after_cross_recovered_run_003/FAILURE.json")
OLD_FAILED_SHA = "baa0f1251375632b248a172c517ae908e4530b306d9ef7c17f2f0e464f7f9d1b"

v2.DAY_ROOT = DAY
v2.DAY_RUNS = JOB.parent
v2.DAY_CLAIM = MANAGED / "PAIR_ISSUED.json"
v2.DAY_HELPER = HERE / "day_native.py"
v2.DAY_HELPER_SHA = "128fb79a03aa848d9c907f63adfa82c685c31d4a92096ca93195c0d4eeb5939c"


def formal_day_custody(proof):
    need(proof["latest_required_owner"] == "DAY02_MONTH33" and proof["day02_month33"] is not None
         and proof["day02_month33_formal_if_present"] is not None, "DAY02_MONTH33_NATIVE_AND_FORMAL_FIELDS_REQUIRED")
    day = proof["day02_month33"]
    cross = proof["cross016_024"]
    got = proof["day02_month33_formal_if_present"]["ref"]
    final = exact(got, FINAL)
    need(Path(day["parent"]["path"]) == JOB / "WAIT.json" and Path(day["release"]["path"]) == JOB / "SAME_INODE_RELEASE.json"
         and Path(day["terminal"]["path"]) == JOB / "NATIVE_TERMINAL_READBACK.json"
         and final["native_wait"] == day["parent"] and final["native_readback"] == day["terminal"]
         and final["same_inode_release"] == day["release"] == proof["latest_required_same_inode_release"]
         and final["fiscal_final"] == proof["wave27"]["formal"]
         and final["cross_predecessor"]["terminal"] == cross["terminal"] and final["cross_predecessor"]["release"] == cross["release"],
         "EXACT_REPAIRED_DAY_FINAL_NATIVE_FISCAL_AND_CROSS_REQUIRED")
    post_path = Path(final["post_wait"]["path"])
    need(post_path.name == "POST_WAIT.json" and post_path.parent in (ADOPT / "post-001", ADOPT / "post-002"),
         "EXACT_REPAIRED_DAY_FORMAL_PARENT_PATH_REQUIRED")
    post = exact(final["post_wait"], post_path)
    launched = exact(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    intent = exact(launched["intent"], post_path.with_name("POST_INTENT.json"))
    stream_refs(post, post_path.with_name("post.stdout"), post_path.with_name("post.stderr"))
    grant = final["formal_grant"]
    grant_path = Path(grant["path"])
    need(grant_path.parent == ADOPT, "EXACT_REPAIRED_DAY_FORMAL_GRANT_PATH_REQUIRED")
    grant_body = exact(grant, grant_path)
    body = exact(final["formal_post"], ADOPT / "FORMAL_POST.json")
    args = ["post-for-coordinator", "--job", JOB_NAME, "--grant", str(grant_path), "--grant-sha256",
            grant["sha256"], "--attempt", str(int(post_path.parent.name[-3:]))]
    stdout = Path(post["stdout"]["path"]).read_text()
    reply = json.loads(stdout.strip().splitlines()[-1])
    need(post["source"] == "ACTUAL_PARENT_WAIT" and launched["source"] == "ACTUAL_CHILD_LAUNCH"
         and type(post["pid"]) is int and post["pid"] == launched["pid"] == launched["identity"][0] and zero(post["native_exit"])
         and intent["job"] == JOB_NAME and intent["grant"] == grant
         and intent["argv"] == [str(v2.PY), "-I", "-B", str(ADOPT / "adopt.py"), *args]
         and grant_body["pair"] == final["scope"] == v2.DAY_SCOPE and body["counts"] == final["counts"] == v2.DAY_COUNTS
         and body["parent_actual_wait"] == day["parent"] and body["same_inode_release"] == day["release"]
         and body["events"] == final["formal_events"] and final["formal_books"] == proof["current_books"]
         and reply["formal_post"] == final["formal_post"] and reply["status"] == final["status"]
         and zero(reply["repeat_added"]) and final["at"] == post["at"],
         "EXACT_REPAIRED_DAY_FORMAL_COORDINATOR_PARENT_AND_BOOKS_REQUIRED")
    order(cross["closed_at"], day["closed_at"], intent["at"], launched["at"], post["at"])
    failure = pin(OLD_FAILED)
    need(failure["sha256"] == OLD_FAILED_SHA and read(OLD_FAILED)["status"] == "PRESERVE_ACTUAL_RECOVERED_DAY_MONTH_ATTEMPT",
         "PRESERVE_ORIGINAL_DAY_IMPORT_FAILURE")
    previous_failure = pin(FAILED_REPAIRED_OUTER / "FAILURE.json")
    previous_stage = pin(FAILED_REPAIRED_OUTER / "01-stage.WAIT.json")
    previous = exact(previous_stage, FAILED_REPAIRED_OUTER / "01-stage.WAIT.json")
    refused = json.loads(previous["stdout"])
    need(previous_failure["sha256"] == FAILED_REPAIRED_OUTER_SHA and previous_stage["sha256"] == FAILED_REPAIRED_STAGE_SHA
         and previous["exit"] == 2 and refused["reason"] == "PRESERVE_EXISTING_DIFFERENT_RECEIPT:BOUND_QUEUE.json"
         and refused["production_started"] is refused["production_lock_opened"] is refused["issued"] is False,
         "EXACT_REPAIRED_RUN001_PRESTAGE_FAILURE_REQUIRED")
    outer_path = OUTER / "RESULT.json"
    outer_ref = pin(outer_path)
    outer, start = exact(outer_ref, outer_path), read(OUTER / "START.json")
    need(outer["status"] == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK" and outer["job"] == JOB_NAME
         and outer["pair"] == start["pair"] == v2.DAY_SCOPE and outer["formal"] == got
         and outer["cross_terminal"] == cross["terminal"] and outer["counts"] == final["counts"]
         and type(start["pid"]) is int and start["pid"] > 1, "EXACT_REPAIRED_DAY_OUTER_CONTROLLER_RESULT_REQUIRED")
    order(previous["at"], start["at"], post["at"], outer["at"])
    return {"formal": got, "actual_formal_parent": final["post_wait"], "physical_terminal": day["terminal"],
            "same_inode_release": day["release"], "preserved_prestage_failure": failure,
            "preserved_repaired_run_001": previous_failure, "preserved_repaired_stage_wait": previous_stage,
            "actual_outer_controller_result": outer_ref, "actual_outer_controller_started": pin(OUTER / "START.json"),
            "minimum_new_slot_start": outer["at"]}


def predecessor():
    # Require real repaired day adoption before the unchanged native lane can offer its slot.
    if (OUTER / "FAILURE.json").is_file():
        raise Pending("WAIT_REPAIRED_DAY02_MONTH33_ORIGINAL_CONTROLLER_FAILURE_REVIEW")
    if not FINAL.is_file() or not (OUTER / "RESULT.json").is_file():
        raise Pending("WAIT_REPAIRED_DAY02_MONTH33_ACTUAL_FORMAL_PARENT_AND_SAME_INODE_RELEASE")
    proof = v3.predecessor()
    day = formal_day_custody(proof)
    return proof | {"repaired_day_controller_adoption": day,
                    "minimum_new_slot_start": max(proof["minimum_new_slot_start"], day["minimum_new_slot_start"], key=timestamp)}
