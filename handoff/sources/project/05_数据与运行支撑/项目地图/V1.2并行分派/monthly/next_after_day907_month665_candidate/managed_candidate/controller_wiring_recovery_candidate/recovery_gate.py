"""Bind a fresh attempt to the original failed native custody and exact unchanged books."""
import os
from pathlib import Path

from contract import DAY, DAY_OWNER, HERE, ISSUER, MONTH_OWNER, PAIR, ROOT, need, pin, read_pin
from fiscal_gate import exact, timestamp

PRIOR = HERE.with_name("controller_wiring")
FAILED_JOB = PRIOR / "controller_runs/day05-month29-after-cross064-072"
FAILED_OWNER = PRIOR / "branches" / DAY
WITNESS = FAILED_JOB / "FAILED_ATTEMPT_RELEASE_READBACK.json"
WITNESS_SHA = "93b51685e18cae7192b11439d934958486e31cd2a0930b2267340f3307dd0f5f"
BOARD = ROOT / "因子研究与量化选股"
JOB_NAME = "day05-month29-after-cross064-072-retry002"
FRONTIER = ("outputs", "state", "native/production_plan.launch.json", "native/scheduler.launch.json")
FAILED_SEALS = {
    "old_admission": ("ADMISSION.json", "62b2d565babbcfba01b4b9bd3c40f0bfb0391bb8cc0c2ee53ff18cd11a8aa46f"),
    "old_request": ("REQUEST.json", "11113900e00aa37246cdb870e0516aed40840d645dc9354d1fbd9aec961ba489"),
    "old_entry": ("entry.py", "7e335065c5137f46158609901c82d5958fe470f7be2db62fa430d0bdd2e795ca"),
}


def failed_release(books, lock, cross, *, historical=False):
    witness_ref = pin(WITNESS)
    need(witness_ref["sha256"] == WITNESS_SHA, "EXACT_CONTROLLER_FAILED_RELEASE_DIGEST_REQUIRED")
    readback = exact(WITNESS, witness_ref)
    wait = exact(FAILED_JOB / "WAIT.json", readback["failed_parent"])
    result = exact(FAILED_JOB / "RESULT.json", readback["failed_result"])
    daily = exact(FAILED_JOB / "daily.exit.json", readback["failed_daily_exit"])
    claim = exact(PRIOR / "PAIR_ISSUED.json", readback["claim"])
    locked = exact(FAILED_JOB / "LOCK_ACQUIRED.json", readback["acquired"])
    slot = exact(FAILED_JOB / "JOINT_SLOT.json", claim["slot"])
    launch = exact(FAILED_JOB / "LAUNCH.json", wait["launch"])
    day_launch = exact(FAILED_JOB / "daily.launch.json", daily["launch"])
    producer = read_pin(pin(FAILED_OWNER / "native/producer_preflight.exit.json"))
    prelaunch = exact(FAILED_OWNER / "native/producer_preflight.launch.json", producer["launch"])
    log = Path(readback["daily_error"]["path"])
    need(log == FAILED_OWNER / "native/producer_preflight.log" and pin(log) == readback["daily_error"] == producer["log"]
         and "('pin_path_or_budget'" in log.read_text() and str(FAILED_OWNER / "REQUEST.json") in log.read_text(),
         "EXACT_FAILED_DAILY_PRODUCER_REASON_REQUIRED")
    need(readback["status"] == "FAILED_PAIR_ORIGINAL_PARENT_TERMINAL_SAME_INODE_CUSTODY_RELEASED"
         and readback["signed_by_original_coordinator"] == slot["issuer_chat"] == ISSUER
         and readback["month_launched"] is readback["production_business_completed"] is False
         and readback["formal_credit"] == 0 and readback["lock"] == lock
         and claim["pair"] == slot["pair"] == PAIR
         and claim["actual_acquisition"] == readback["acquired"] == result["acquisition"]
         and (locked["lock"], locked["device"], locked["inode"]) == (lock["path"], lock["device"], lock["inode"])
         and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["controller_result"] == readback["failed_result"]
         and (wait["native_exit"], daily["native_exit"], producer["native_exit"], readback["failed_parent_exit"]) == (1, 1, 1, 1)
         and (wait["pid"], daily["pid"]) == (launch["pid"], day_launch["pid"]) == tuple(readback["original_wait_pids_absent"])
         and wait["pid"] == locked["pid"] == slot["controller_pid"] and producer["pid"] == prelaunch["pid"]
         and slot["wave30_handoff"]["cross_if_preceded"] == cross
         and result["status"] == "ISSUES" and result["shared_fd_closed"] is True
         and result["formal_write"] is False and result["business"] == {} and set(result["waits"]) == {"daily"}
         and result["waits"]["daily"] == daily and result["drain"]["all_other_openers_gone"] is True
         and readback["remaining_visible_openers"] == []
         and not (FAILED_JOB / "month.launch.json").exists() and not (FAILED_JOB / "MONTH_DISPATCH.json").exists()
         and not any((FAILED_OWNER / marker).exists() for marker in FRONTIER),
         "FAILED_PAIR_ORIGINAL_SLOT_WAIT_RELEASE_OR_NO_EFFECT_CUSTODY_DRIFT")
    preserved = {}
    for label, (name, digest) in FAILED_SEALS.items():
        actual = pin(FAILED_OWNER / name)
        need(actual["sha256"] == digest, "FAILED_OWNER_FILE_MOVED:" + name)
        preserved[label] = actual
    need(readback["formal_books_verified"] == books or historical,
         "THREE_BOOKS_MOVED_SINCE_FAILED_ATTEMPT_RELEASE")
    need(timestamp(cross["closed_at"]) <= timestamp(launch["at"]) <= timestamp(wait["at"])
         <= timestamp(readback["exclusive_nonblocking_reacquire_at"]) <= timestamp(readback["released_at"]),
         "FAILED_ATTEMPT_RELEASE_SEQUENCE_DRIFT")
    need(DAY_OWNER.parent == BOARD / "V1.2全量验收" and DAY_OWNER.resolve() == DAY_OWNER
         and DAY_OWNER != FAILED_OWNER and MONTH_OWNER.is_relative_to(HERE),
         "RETRY_OWNER_MUST_USE_ORIGINAL_BOARD_AND_FRESH_MONTH_NAMESPACE")
    return {"receipt": witness_ref, "released_at": readback["released_at"], "old_parent": readback["failed_parent"],
            "old_claim": readback["claim"], "old_slot": claim["slot"], "old_day_owner": str(FAILED_OWNER),
            "preserved": preserved, "retry_job": JOB_NAME, "new_day_owner": str(DAY_OWNER),
            "new_month_owner": str(MONTH_OWNER), "recovery_has_formal_credit": False}
