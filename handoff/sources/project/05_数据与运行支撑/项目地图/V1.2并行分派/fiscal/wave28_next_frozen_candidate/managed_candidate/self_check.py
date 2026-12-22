"""Exercise inherited Wave28 CLI bindings and the real source matrix without taking the lease."""
from pathlib import Path
import json
import os
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed as M


def protect(event, args):
    if event == "socket.connect":
        raise AssertionError("NO_NETWORK")
    if event == "open":
        target, _, flags = args
        if isinstance(target, str) and Path(target).resolve() == M.P.LOCK:
            raise AssertionError("NO_PRODUCTION_LOCK_OPEN")
        if flags & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_RDWR | os.O_WRONLY):
            raise AssertionError("READ_ONLY_CHECK")


def main():
    sys.addaudithook(protect)
    live, original = M.live_preflight()
    ns = M.runtime()
    owner = M.original_owner()
    near = M.bound(live["previous_actual_formal"])
    formal = M.bound(near["formal_receipt"])
    lock = ns["resources"]()
    stat = Path(lock["shared_lock"]["path"]).stat()
    need = M.need
    need(lock["lock_acquisition_attempted"] is False and lock["shared_lock"]["inode"] == stat.st_ino
         and all(ns[key] == getattr(M, key) for key in ("CODE", "HOME", "RUN", "BOARD", "OUT", "STAGING", "ORDER",
                                                         "SCOPE", "PERIODS", "KEYS", "SAMPLES", "BASELINE", "ORDER_SCHEMA")),
         "NATIVE_OWNER_SCOPE_NOT_BOUND")
    proof = {"same_inode": lock["shared_lock"], "queue": live["queue"],
             "current_bookkeeping": {"books": live["formal_books"]},
             "fiscal130": {"official": near["formal_receipt"], "formal_native": formal["actual_native_terminal"],
                           "release": near["same_inode_release"]}}
    stage = M.stage_value(live, original, proof, owner)
    need(len(stage["prepared_manifest"]) == 709 and len(stage["calendar"]) == 2
         and sum(m["keys"] for m in stage["calendar"].values()) == 818262
         and all(len(m["keys_by_bucket"]) == 64 for m in stage["calendar"].values())
         and sum(m["frozen_sample_count"] for m in stage["expected"].values()) == 5832
         and stage["baseline"]["task_identity"] == M.OWNER
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == (130, 50102712),
         "ORIGINAL_STAGE_MATRIX_DIFFERS")
    # Exercise CLI terminal construction in memory. No stage, lease or receipt exists.
    fake = {"scope": M.SCOPE, "keys": M.KEYS, "fixed_samples": M.SAMPLES}
    M.real_terminal = lambda runtime: (fake, {"stage": "in-memory"}, {"order": "in-memory"})
    M.observed_release = lambda path, terminal: {"release": "in-memory"}
    terminal = M.collect(ns, False)
    need(terminal["wave28_scope"] == M.SCOPE and "wave24_scope" not in terminal and "wave27_scope" not in terminal,
         "WRONG_LEGACY_NATIVE_TERMINAL_SCOPE_FIELD")
    try:
        M.custody.tech_terminal(M, {}, M.HERE / "absent_private_tech")
    except M.readiness.Waiting as exc:
        pending = str(exc)
    else:
        raise AssertionError("ABSENT_TECH_REQUIRED")
    print(json.dumps({"status": "WAVE28_ORIGINAL_STAGE_MATRIX_AND_PRIVATE_TERMINAL_PASSED",
        "native_preflight_sha256": original["sha256"], "current_three_books": live["formal_books"],
        "production_lock_opened": False, "written_to_official": False, "production_started": False,
        "book_baseline": [130, 50102712], "per_month": M.EXPECTED, "samples": 5832, "allowed_A_frames": 709,
        "native_terminal_scope_field": "wave28_scope", "missing_technical": pending,
        "phase_entry": str(M.CODE), "original_order_schema": M.ORDER_SCHEMA}, ensure_ascii=False))


if __name__ == "__main__":
    main()
