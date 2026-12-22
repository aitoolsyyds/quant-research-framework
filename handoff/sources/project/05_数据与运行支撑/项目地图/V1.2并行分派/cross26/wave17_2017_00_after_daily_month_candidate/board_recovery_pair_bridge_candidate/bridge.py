"""Read the exact board-recovery day/month pair using the original Cross26 preflight."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import ModuleType

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = CROSS.parents[1]
NEW = LANES / "monthly/daily_month_next_after_wave26_board_recovery"
OLD = LANES / "monthly/daily_month_next_after_wave26_candidate"
MANAGED = CROSS / "managed_first_segment_candidate"
SOURCE = CROSS / "preflight.py"
RELEASE = CROSS / "CANDIDATE_RELEASE.json"
RETRY = NEW / "RETRY_RELEASE.json"
JOB = "day01-month31-after-fiscal128"
SCOPE = "cross26.00.2017"
SEGMENT = "000_008"
WAIT = "WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE"
READY = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
SOURCE_SHA = "8cd46f0bd5dafed555026d37fe4330677edd1328fc04b4d2c4cb3daa38b8b18c"
RELEASE_SHA = "21abed5b07db0ecc672582bac35f0a5ddabe47778a81f77b9b3df610a856755b"
RETRY_SHA = "d864453a072ec6447df21a4f326dda52d2d05959cd59808f0d1f79a6f60145a1"
OLD_RUN = OLD / "managed_pair_candidate/controller_runs" / JOB
NEW_RUN = NEW / "managed_pair_candidate/controller_runs" / JOB
DAY_OWNER = "因子研究与量化选股/V1.2全量验收/daily6_after_fiscal128_01_2024_run_002"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin_bytes(path, digest=None):
    need(path.resolve() == path and path.is_file(), "EXACT_METADATA_PATH_REQUIRED:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(digest is None or ref["sha256"] == digest, "FROZEN_SOURCE_DRIFT:" + str(path))
    return ref, raw


def exact(path, reference):
    ref, raw = pin_bytes(path)
    need(ref == reference, "SEALED_REFERENCE_DRIFT:" + str(path))
    return json.loads(raw)


def load_original(source=SOURCE):
    source_ref, raw = pin_bytes(source, SOURCE_SHA)
    release_ref, release = pin_bytes(RELEASE, RELEASE_SHA)
    contract = json.loads(release)
    need(contract["scope"] == SCOPE and contract["segment"] == SEGMENT and contract["entry"] == source_ref,
         "ORIGINAL_CROSS26_FROZEN_RELEASE_DRIFT")
    original = ModuleType("_cross26_2017_immutable_original")
    original.__file__ = str(source)
    exec(compile(raw, str(source), "exec"), vars(original))
    return original, {"original_preflight": source_ref, "original_release": release_ref}


def pair_paths(home):
    need(home.resolve() == home, "DAY_MONTH_ROOT_MUST_BE_CANONICAL")
    return {"PAIR_HOME": home, "PAIR_RUN": home / "managed_pair_candidate/controller_runs" / JOB,
            "PAIR_ADOPT": home / "adoption_candidate",
            "PAIR_FOLLOW": home / "follow_candidate/moderator_follow/FINAL_READBACK.json"}


def retry_contract(original):
    ref, raw = pin_bytes(RETRY, RETRY_SHA)
    retry = json.loads(raw)
    need(retry["status"] == "EXACT_NEW_DAY_MONTH_OWNER_BOUND_PRIOR_FAILURE_PRESERVED"
         and retry["new_daily_owner_relative_to_project"] == DAY_OWNER
         and retry["production_started"] is retry["formal_written"] is False, "NOT_EXACT_SEALED_RETRY_SCOPE")
    old_wait = exact(OLD_RUN / "WAIT.json", retry["original_failed_native_parent"])
    exact(OLD_RUN / "RESULT.json", retry["original_failed_native_result"])
    need(old_wait["source"] == "ACTUAL_PARENT_WAIT" and type(old_wait["native_exit"]) is int
         and old_wait["native_exit"] != 0, "ORIGINAL_FAILED_PAIR_PARENT_REQUIRED")
    old_daily = original.read(OLD_RUN / "daily.exit.json")
    need(old_daily["source"] == "OWN_SUBPROCESS_WAIT" and old_daily["native_exit"] == 1,
         "ORIGINAL_FAILED_DAILY_BRANCH_REQUIRED")
    probe_path = OLD / "daily01_producer_board_diagnostic/RESULT.json"
    producer = exact(probe_path, retry["producer_preflight_readback"])
    need(producer["old_native_producer_wait"]["native_exit"] == 1
         and producer["private_inside_board"]["actual_exit"] == 0 and producer["private_outside_board"]["actual_exit"] == 1
         and producer["private_inside_board"]["in_exact_producer_board"] is True
         and producer["private_outside_board"]["in_exact_producer_board"] is False,
         "EXACT_BOARD_CONTROL_PROBE_REQUIRED")
    for path in ("managed_pair_candidate/controller.py", "managed_pair_candidate/release.py",
                 "managed_pair_candidate/native.py", "adoption_candidate/adopt.py",
                 "adoption_candidate/proof.py", "adoption_candidate/transaction.py"):
        observed = pin_bytes(NEW / path)[0]
        need(observed == retry["sources"][path]["retry"], "RETRY_LIVE_SOURCE_DRIFT:" + path)
    for key, path in (("new_handoff", NEW / "HANDOFF.json"), ("retry_follower", NEW / "follow_candidate/follow.py")):
        need(pin_bytes(path)[0] == retry[key], "RETRY_BOUND_SOURCE_DRIFT:" + key)
    for path, expected in retry["release_bindings"].items():
        need(pin_bytes(NEW / path)[0] == expected, "RETRY_BOUND_RELEASE_DRIFT:" + path)
    return {"retry_release": ref, "old_pair_wait": retry["original_failed_native_parent"],
            "old_pair_result": retry["original_failed_native_result"], "old_daily_child_exit": old_daily["native_exit"],
            "old_pair_parent_exit": old_wait["native_exit"], "producer_probe": retry["producer_preflight_readback"]}


def inventory(original):
    run, adopt = original.PAIR_RUN, original.PAIR_ADOPT
    paths = {
        "pair_follower_final": original.PAIR_FOLLOW, "formal_final": adopt / "FINAL_READBACK.json",
        "native_terminal": run / "NATIVE_TERMINAL_READBACK.json", "native_parent_wait": run / "WAIT.json",
        "native_result": run / "RESULT.json", "original_same_inode_release": run / "SAME_INODE_RELEASE.json",
        "fiscal128_final": original.FISCAL_FINAL, "native_parent_launch": run / "LAUNCH.json",
        "formal_post": adopt / "FORMAL_POST.json",
    }

    def observed(path):
        return {"expected": str(path), "observed": original.pin(path) if path.is_file() else None}

    out = {key: observed(path) for key, path in paths.items()}
    final = out["formal_final"]["observed"]
    post_paths = (adopt / "post-001", adopt / "post-002")
    if final is not None:
        adoption = exact(paths["formal_final"], final)
        wait_path = Path(adoption["post_wait"]["path"])
        need(wait_path.parent in post_paths and wait_path.name == "POST_WAIT.json", "EXACT_RETRY_FORMAL_POST_OWNER_REQUIRED")
        selected = wait_path.parent
        out["formal_parent_wait"] = observed(wait_path)
        out["formal_parent_launch"] = observed(selected / "POST_LAUNCH.json")
    else:
        for name, basename in (("formal_parent_wait", "POST_WAIT.json"), ("formal_parent_launch", "POST_LAUNCH.json")):
            out[name] = {"expected_candidates": [str(p / basename) for p in post_paths], "observed": None}
    out["formal_books"] = {"progress": observed(original.BOOK), "events": observed(original.EVENTS)}
    return out


def confirm_inventory(original, report, paths, *, day_owner):
    need(len(paths) == 12 and all(row["observed"] for k, row in paths.items() if k != "formal_books"),
         "ALL_TWELVE_RETRY_EVIDENCE_ROLES_REQUIRED")
    pair = report["actual_daily_month_predecessor"]
    names = {
        "follower": "pair_follower_final", "adoption": "formal_final", "managed_release": "native_terminal",
        "managed_parent": "native_parent_wait", "managed_result": "native_result",
        "same_inode_release": "original_same_inode_release", "fiscal128": "fiscal128_final",
    }
    need(pair["refs"] == {k: paths[v]["observed"] for k, v in names.items()}
         and pair["actual_formal_wait"] == paths["formal_parent_wait"]["observed"]
         and report["current_bookkeeping"] == {k: v["observed"] for k, v in paths["formal_books"].items()},
         "RETRY_RECEIPTS_CHANGED_DURING_ORIGINAL_PREFLIGHT")
    phases = pair["original_AB"]
    need(set(phases) == {"daily", "month"}, "BOTH_ORIGINAL_BRANCHES_REQUIRED")
    day_state = day_owner / "state/attempts/other39-daily6.01.2024"
    daily = phases["daily"]
    need(daily["receipt"]["path"] == str(day_state / "check-001/receipt.json")
         and daily["exits"] == {name: original.pin(day_state / f"{name}-001/exit.json") for name in ("compute", "check")},
         "ORIGINAL_DAILY_PHASES_MUST_BELONG_TO_RECOVERY_OWNER")


def preview(original, pins):
    predecessor = retry_contract(original)
    coords = pair_paths(NEW)
    vars(original).update(coords)
    before = inventory(original)
    report = original.preflight()
    after = inventory(original)
    if before != after:
        return {"status": "WAIT_RETRY_EVIDENCE_STABLE_DURING_PREVIEW", "evidence": after} | pins | predecessor, 75
    status = report["status"]
    if status in {READY, "WAIT_OTHER_PRODUCTION_INODE_OPENERS", "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE", "WAIT_ORIGINAL_DISK_FLOOR"}:
        confirm_inventory(original, report, after, day_owner=original.PROJECT / DAY_OWNER)
    need(report["scope"] == SCOPE and report["segment"] == SEGMENT and
         (report["exact_segment"]["keys"], report["exact_segment"]["fixed_HELD_samples"]) == (16484, 46)
         and all(report[k] is False for k in ("issued", "production_started", "production_lock_opened", "formal_write")),
         "ORIGINAL_2017_FIRST_SEGMENT_CONTRACT_DRIFT")
    return {"status": status, "predecessor": predecessor, "evidence": after, "evidence_roles": len(after),
            "pair_path_binding": {k: str(v) for k, v in coords.items()}, "original_report": report} | pins, 0 if status == READY else 75


def observe(seconds):
    stop = time.monotonic() + seconds
    try:
        original, pins = load_original()
        sys.addaudithook(original.audit)
        while True:
            answer, status = preview(original, pins)
            left = stop - time.monotonic()
            if status != 75 or left <= 0 or answer["status"] == "REVIEW_EXISTING_SAME_SCOPE_OWNERS_PRESERVE":
                return answer, status
            time.sleep(min(10, left))
    except (AssertionError, AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        return {"status": "CROSS2017_BOARD_RECOVERY_REFUSAL_PRESERVED", "reason": str(error)}, 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preview", "watch"))
    parser.add_argument("--wait-seconds", type=int, default=0)
    args = parser.parse_args()
    if not 0 <= args.wait_seconds <= 14400 or (args.mode == "preview" and args.wait_seconds):
        parser.error("bounded watch only, at most 14400 seconds")
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_PYTHON_REQUIRED")
    answer, status = observe(args.wait_seconds)
    print(json.dumps(answer | {"signed": False, "production_started": False, "production_lock_opened": False,
                               "formal_write": False}, ensure_ascii=False, indent=2))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
