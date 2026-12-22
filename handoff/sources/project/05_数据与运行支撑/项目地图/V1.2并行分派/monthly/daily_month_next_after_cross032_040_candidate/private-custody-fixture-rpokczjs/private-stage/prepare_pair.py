"""Assemble the exact user-approved plan and current real upstream receipts."""
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from tempfile import NamedTemporaryFile

from contract import (BRANCHES, CLAIM, DAY, DAY_OWNER, DAY_RESULT, FHOME, HERE, ISSUER, LANES,
                      MONTH, MONTHLY, MONTH_OWNER, PAIR, need, pin, read_pin)
from fiscal_gate import Pending, custody
from pair_parent import observed_openers

PREVIEW = MONTHLY / "after_day905_month663_original_queue_readback/HANDOFF.json"
PREVIEW_SHA = "6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea"
ENGINE = MONTHLY / "wave28/RELEASE.json"
ENGINE_SHA = "3c8b34018537272ba1c88f2d8b57dffa344f648cf853752cd54857955f43cd9c"
INPUTS = HERE / "PAIR_INPUTS.json"
CUSTODY = HERE / "PREDECESSORS.json"
WAVE27 = FHOME.parent / "managed.py"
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


def queue_shape(queue, books):
    need(queue["formal_three_books"] == books and queue["daily"]["first_unposted"] == DAY
         and queue["daily"]["original_first_ordinal"] == 200 and queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
         and queue["monthly"]["unowned_in_frozen_order"][0] == MONTH and not queue["monthly"]["retained"]["read_only_adoption_candidates"],
         "EXACT_FRESH_DAILY02_MONTH33_UNOWNED_QUEUE_OR_BOOKS_CHANGED")


def ready_queue(live, *, write):
    path = HERE / "QUEUE_SCAN.json"
    if write and not path.is_file():
        command = [sys.executable, "-I", "-B", str(HERE / "live_queue.py")]
        result = subprocess.run(command, cwd=HERE, capture_output=True, text=True, timeout=120, check=False)
        need(result.returncode == 0, "ORIGINAL_CURRENT_QUEUE_SCAN_REFUSED:" + result.stderr[-2400:])
    if not path.is_file():
        raise Pending("WAIT_FOR_COORDINATOR_STAGE_WITH_CURRENT_ORIGINAL_QUEUE")
    queue = read_pin(pin(path))
    queue_shape(queue, live["books"])
    return queue | {"fiscal132": live["fiscal"]["final"]}


def validate_preview():
    from scope_preview import frozen
    scope = frozen()
    engine = pin(ENGINE)
    need(engine["sha256"] == ENGINE_SHA, "PINNED_ORIGINAL_JOINT_ENGINE_CHANGED")
    return {"shared_lock":scope["shared_lock"],"prior_formal":scope["prior_pair"],"plans":scope["plans"]},engine


def staged(*, write=False):
    if write:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "MAIN_CONTROLLER_CHAT_ONLY_TO_STAGE")
    meta, engine = validate_preview()
    live = custody()
    if observed_openers(Path(live["shared_lock"]["path"])):
        raise Pending("SHARED_PRODUCTION_INODE_NOT_IDLE")
    need(live["shared_lock"] == meta["shared_lock"] and live["previous_pair"] == meta["prior_formal"],
         "PAIR_APPROVED_REAL_INODE_OR_FORMAL_PAIR_CHANGED")
    fresh_owners()
    queue = ready_queue(live, write=write)
    bound_path = HERE / "BOUND_QUEUE.json"
    if write:
        publish(CUSTODY, live)
        publish(bound_path, queue)
    if not CUSTODY.is_file() or not bound_path.is_file():
        raise Pending("WAIT_FOR_ORIGINAL_COORDINATOR_SCOPED_STAGE")
    qref = pin(bound_path)
    need(read_pin(pin(CUSTODY)) == live and read_pin(qref) == queue, "EXISTING_PREDECESSOR_OR_CURRENT_BOOKS_CHANGED_PRESERVE")
    wave = live["fiscal"]
    native = read_pin(wave["actual_native"])
    wait = read_pin(wave["actual_native_wait"])
    outline = {
        "status": "EXACT_DAY03_MONTH36_PAIR_INPUTS", "pair": PAIR, "source_controller": ISSUER,
        "daily": meta["plans"]["daily"], "monthly": meta["plans"]["monthly"], "queue_scan": qref,
        "original_pair_release": engine, "previous_pair_formal": meta["prior_formal"],
        "daily_owner": str(DAY_OWNER), "monthly_owner": str(MONTH_OWNER), "resources": CAPS,
        "wave27_launcher": pin(WAVE27), "custody": pin(CUSTODY),
        "fiscal": {"formal": wave["final"], "shared_lock": live["shared_lock"],
                   "refs": {"staging": native["staging"], "parent": wait["launch"],
                            "admission": pin(FHOME / "run-001/admission.json"), "compute": native["native"]["compute"]["launch"]}},
    }
    if write:
        publish(INPUTS, outline)
    if not INPUTS.is_file():
        raise Pending("WAIT_FOR_MANAGED_PAIR_INPUTS")
    need(read_pin(pin(INPUTS)) == outline, "EXISTING_PAIR_INPUTS_DIFFER_PRESERVE")
    return outline
