"""Assemble exact source pins and current formal predecessors for coordinator review."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile

from contract import (BRANCHES, CLAIM, DAY, DAY_OWNER, DAY_RESULT, FHOME, HERE, ISSUER, LANES,
                      MONTH, MONTHLY, MONTH_OWNER, PAIR, checked, need, pin, read_pin)
from fiscal_gate import Pending, custody
from pair_parent import observed_openers

PREVIEW = HERE.parent / "HANDOFF.json"
PREVIEW_SHA = "dc2c0fb64cb6fe268ea8b344bea2abbcf8127c8c3390693b7b9ed0ed861a44d1"
QUEUE = HERE / "QUEUE_SCAN.json"
INPUTS = HERE / "PAIR_INPUTS.json"
CUSTODY = HERE / "PREDECESSORS.json"
WAVE26 = LANES / "fiscal/wave26_next_frozen_candidate/managed.py"
CAPS = {"rss": 3 << 30, "threads": 4, "output_bytes": 128 << 20, "disk_reserve": 8 << 30}


def publish(path, value):
    body = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    if not path.is_file():
        with NamedTemporaryFile("wb", dir=path.parent) as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(stream.name, path)
            except FileExistsError:
                pass
    need(path.resolve() == path and path.read_bytes() == body, "PRESERVE_EXISTING_DIFFERENT_RECEIPT:" + path.name)
    return pin(path)


def fresh_owners():
    need(not any(os.path.lexists(p) for p in (CLAIM, DAY_OWNER, MONTH_OWNER, BRANCHES, DAY_RESULT)),
         "PRESERVE_EXISTING_SIGNED_OR_NATIVE_PAIR_OWNER")


def ready_queue(live, *, write):
    path = HERE / "LIVE_UNBOUND_QUEUE.json"
    if write and not path.is_file():
        # The original queue scans only JSONs and output names under its read audit.
        pending = HERE / "QUEUE_SCAN.json"
        if not pending.is_file():
            command = [sys.executable, "-I", "-B", str(HERE / "live_queue.py")]
            result = subprocess.run(command, cwd=HERE, capture_output=True, text=True, timeout=120, check=False)
            need(result.returncode == 0, "ORIGINAL_CURRENT_QUEUE_SCAN_REFUSED:" + result.stderr[-2400:])
        original = read_pin(pin(pending))
        publish(path, original)
    if not path.is_file():
        raise Pending("WAIT_FOR_COORDINATOR_STAGE_WITH_CURRENT_ORIGINAL_QUEUE")
    queue = read_pin(pin(path))
    need(queue["formal_three_books"] == live["books"] and queue["daily"]["first_unposted"] == DAY
         and queue["daily"]["original_first_ordinal"] == 198 and queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
         and queue["monthly"]["unowned_in_frozen_order"][0] == MONTH and not queue["monthly"]["retained"]["read_only_adoption_candidates"],
         "EXACT_FRESH_DAILY01_MONTH31_UNOWNED_QUEUE_OR_BOOKS_CHANGED")
    return queue | {"fiscal128": live["fiscal"]["final"]}


def validate_preview(metadata):
    need(metadata["pair"] == PAIR
         and metadata["disjoint_prepared_payloads"] is True
         and (metadata["daily"]["keys"], metadata["daily"]["samples"], metadata["daily"]["frames"]) == (69306, 72, 1378)
         and (metadata["month"]["keys"], metadata["month"]["samples"]) == (27267, 1464)
         and metadata["shared_public_calendar"]["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14",
         "APPROVED_FIXED_PAIR_FROZEN_METADATA_DRIFT")
    daily, month = (read_pin(metadata[k]["proof"]) for k in ("daily", "month"))
    control = read_pin(month["control"])
    need((daily["scope"], month["scope"]) == tuple(PAIR)
         and not os.path.lexists(daily["ownership"]["absent_historical_owner"])
         and not month["owner_evidence"]["old_paths"] and not month["owner_evidence"]["wave_scope_directories"]
         and daily["frozen"]["mask_and_targets"]["raw_archive_reads"] == month["admission"]["body_open_count"] == 0
         and not observed_openers(Path(control["month"]["private_lock"])), "ORIGINAL_INPUT_PERMISSION_OR_PRIVATE_MONTH_LOCK_DRIFT")
    return daily, month


def staged(*, write=False):
    if write:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE")
    live = custody()
    need(not observed_openers(Path(live["shared_lock"]["path"])), "SHARED_PRODUCTION_INODE_NOT_IDLE")
    fresh_owners()
    ref = pin(PREVIEW)
    need(ref["sha256"] == PREVIEW_SHA, "SEALED_DAY01_AND_MONTH31_READONLY_HANDOFF_CHANGED")
    meta = read_pin(ref)
    validate_preview(meta)
    queue = ready_queue(live, write=write)
    if write:
        publish(CUSTODY, live)
        publish(HERE / "BOUND_QUEUE.json", queue)
    if not CUSTODY.is_file() or not (HERE / "BOUND_QUEUE.json").is_file():
        raise Pending("WAIT_FOR_ORIGINAL_COORDINATOR_SCOPED_STAGE")
    qref = pin(HERE / "BOUND_QUEUE.json")
    need(read_pin(pin(CUSTODY)) == live and read_pin(qref) == queue, "EXISTING_PREDECESSOR_OR_CURRENT_BOOKS_CHANGED_PRESERVE")
    native = read_pin(live["fiscal"]["actual_native"])
    wait = read_pin(live["fiscal"]["actual_native_wait"])
    outline = {
        "status": "EXACT_DAY01_MONTH31_PAIR_INPUTS", "pair": PAIR, "source_controller": ISSUER,
        "daily": meta["daily"]["proof"], "monthly": meta["month"]["proof"], "queue_scan": qref,
        "original_pair_release": meta["original_interface"]["engine_release"], "previous_pair_formal": meta["wave33"]["formal"],
        "daily_owner": str(DAY_OWNER), "monthly_owner": str(MONTH_OWNER), "resources": CAPS,
        "wave26_launcher": pin(WAVE26), "custody": pin(CUSTODY),
        "fiscal": {"formal": live["fiscal"]["final"], "shared_lock": live["shared_lock"],
                   "refs": {"staging": native["staging"], "parent": wait["launch"],
                            "admission": pin(FHOME / "run-001/admission.json"), "compute": native["native"]["compute"]["launch"]}},
    }
    if write:
        publish(INPUTS, outline)
    if not INPUTS.is_file():
        raise Pending("WAIT_FOR_MANAGED_PAIR_INPUTS")
    need(read_pin(pin(INPUTS)) == outline, "EXISTING_PAIR_INPUTS_DIFFER_PRESERVE")
    return outline
