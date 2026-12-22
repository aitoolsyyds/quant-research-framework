"""Observe real predecessor and host capacity before the existing joint-stage entry."""
import json
import os
from pathlib import Path
import shutil
import sys

from contract import HERE, ISSUER, PAIR, contract, lock_stat, need, pin, read_pin
from fiscal_gate import CROSS, CROSS_BOARD, FISCAL_FINAL, Pending, custody, exact, no_shared_access, zero
from pair_parent import observed_openers, runtime
from prepare_pair import CAPS, fresh_owners, staged, validate_preview
from scope_preview import frozen


def live_cross():
    paths = {name: CROSS_BOARD / filename for name, filename in (
        ("launch", "LAUNCH.json"), ("acquisition", "LOCK_ACQUIRED.json"),
        ("parent", "WAIT.json"), ("release", "SAME_INODE_RELEASE.json"),
        ("terminal", "NATIVE_TERMINAL_READBACK.json"))}
    refs = {name: pin(path) if path.is_file() else None for name, path in paths.items()}
    info = {"refs": refs}
    if not refs["launch"]:
        return info
    launch = exact(paths["launch"], refs["launch"])
    slot = exact(CROSS / "SLOT-attempt-001.json", launch["slot"])
    final = read_pin(pin(FISCAL_FINAL))
    fiscal_release = final["same_inode_release"]
    lock = frozen()["shared_lock"]
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == slot["scope"] == "cross26.00.2017"
         and launch["segment"] == slot["segment"] == "064_072"
         and launch["pid"] == launch["identity"][0] and slot["shared_lock"] == lock
         and slot["predecessors"]["refs"]["same_inode_release"] == fiscal_release
         and slot["predecessors"]["refs"]["fiscal136"]["formal"] == pin(FISCAL_FINAL),
         "CROSS064_LIVE_SLOT_FOREIGN_OR_WRONG_WAVE30_BINDING")
    if refs["acquisition"]:
        got = exact(paths["acquisition"], refs["acquisition"])
        need(all(got[key] == value for key, value in lock.items()) and got["pid"] == launch["pid"]
             and got["latest_real_predecessor_release"] == fiscal_release,
             "CROSS064_ACTUAL_ACQUISITION_NOT_THE_WAVE30_INODE")
    if refs["parent"]:
        wait = exact(paths["parent"], refs["parent"])
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["pid"] == launch["pid"]
             and wait["launch"] == refs["launch"] and zero(wait["native_exit"]),
             "CROSS064_ACTUAL_PARENT_FAILED_OR_LAUNCH_CHANGED_PRESERVE")
    holders = observed_openers(Path(lock["path"]))
    compute_path = CROSS_BOARD / "native/cross26.00.2017.segment.064_072/compute.launch.json"
    compute_ref = pin(compute_path) if compute_path.is_file() else None
    compute = exact(compute_path, compute_ref) if compute_ref else None
    return info | {"parent_pid": launch["pid"], "compute_pid": compute["pid"] if compute else None,
                   "actual_compute_launch": compute_ref, "shared_inode": lock["inode"],
                   "observed_current_openers": holders, "parent_currently_holds_inode": launch["pid"] in holders}


def preflight_main(stage=False):
    no_shared_access()
    flags = {"production_started": False, "production_lock_opened": False, "formal_write": False, "issued": False}
    try:
        if stage:
            need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE")
        metadata, engine = validate_preview()
        actual = custody()
        need(actual["shared_lock"] == metadata["shared_lock"] and actual["previous_pair"] == metadata["prior_formal"],
             "ACTUAL_PREDECESSOR_OR_INODE_MOVED_FROM_FROZEN_CONTRACT")
        if observed_openers(Path(actual["shared_lock"]["path"])):
            raise Pending("SHARED_PRODUCTION_INODE_NOT_IDLE")
        fresh_owners()
        if not stage and not (HERE / "PAIR_INPUTS.json").is_file():
            installed = read_pin(read_pin(metadata["plans"]["monthly"])["control"])["installed"]
            _, _, available = runtime(installed)
            memory, disk = available(), shutil.disk_usage(HERE).free
            need(memory >= CAPS["rss"] and disk >= CAPS["disk_reserve"] + CAPS["output_bytes"],
                 "PAIR_ORIGINAL_RESOURCE_FLOOR_NOT_MET")
            result = {"status": "READY_FOR_ORIGINAL_COORDINATOR_READONLY_STAGE", "pair": PAIR,
                      "fiscal": actual["fiscal"]["final"], "cross": actual["cross_if_preceded"],
                      "failed_attempt": actual["failed_attempt"],
                      "formal_book_pins": actual["books"], "shared_lock_metadata": actual["shared_lock"],
                      "original_pair_engine": engine, "resources": CAPS,
                      "observed_memory_available": memory, "observed_disk_available": disk}
            code = 0
        else:
            prepared = staged(write=stage)
            assembled, binding, *_ = contract()
            _, _, available = runtime(assembled["installed"])
            cap = assembled["resource_group"]
            need(available() >= cap["rss"] and shutil.disk_usage(HERE).free >= cap["disk_reserve"] + cap["output_bytes"],
                 "PAIR_ORIGINAL_RESOURCE_FLOOR_NOT_MET")
            result, code = {"status": "READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE", "pair": prepared["pair"],
                            "contract_sha256": binding, "fiscal": prepared["fiscal"]["formal"],
                            "stage": stage, "cross": actual["cross_if_preceded"], "failed_attempt": actual["failed_attempt"]}, 0
    except Pending as error:
        try:
            observation = live_cross() if str(error).startswith("WAIT_ACTUAL_CROSS064") else None
            result, code = {"status": "PENDING_NO_COMPUTE", "reason": str(error), "cross_observation": observation}, 75
        except (ValueError, KeyError, OSError, TypeError, AssertionError) as issue:
            result, code = {"status": "REFUSED_NO_COMPUTE", "reason": str(issue)}, 2
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        result, code = {"status": "REFUSED_NO_COMPUTE", "reason": str(error)}, 2
    print(json.dumps(result | flags, ensure_ascii=False, indent=2))
    return code
