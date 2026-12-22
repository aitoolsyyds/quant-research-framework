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

PREVIEW = MONTHLY / "daily_month_next_after_wave27_preview/HANDOFF.json"
PREVIEW_SHA = "7812cc74b380410a68c87d460b225321a4a016ee944040809cb73270e649657d"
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
         and queue["daily"]["original_first_ordinal"] == 199 and queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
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
    return queue | {"fiscal130": live["fiscal"]["final"]}


def validate_preview():
    ref = pin(PREVIEW)
    need(ref["sha256"] == PREVIEW_SHA, "SEALED_DAY02_MONTH33_HANDOFF_CHANGED")
    meta = read_pin(ref)
    need(meta["status"] == "EXACT_NEXT_DAILY_MONTH_ORIGINAL_PLANS_VERIFIED_READ_ONLY"
         and (meta["daily"]["scope"], meta["monthly"]["scope"]) == (DAY, MONTH)
         and (meta["daily"]["keys"], meta["daily"]["fixed_samples"], meta["daily"]["frames"]) == (69360, 72, 1072)
         and (meta["monthly"]["keys"], meta["monthly"]["fixed_samples"]) == (24705, 1464)
         and meta["shared_public_calendar"]["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"
         and meta["production_admission_pending"] is True
         and meta["production_started"] is meta["formal_written"] is False,
         "APPROVED_FIXED_DAY02_MONTH33_FROZEN_METADATA_DRIFT")
    queue_shape(read_pin(meta["queue"]), meta["books_observed"])
    daily, month = (read_pin(meta["plans"][role]) for role in ("daily", "monthly"))
    control = read_pin(month["control"])
    day = daily["frozen"]
    year = read_pin(control["month"]["year_readset"])
    day_refs = {r["path"]: r for r in day["input_refs"]}
    monthly_refs = {r["path"]: r for name in ("prepared_payloads", "public_references", "B_payloads") for r in year[name]}
    calendar = meta["shared_public_calendar"]
    need(day_refs.keys() & monthly_refs.keys() == {calendar["path"]}
         and day_refs[calendar["path"]] == monthly_refs[calendar["path"]] == calendar,
         "WAVE27_PLAN_INPUT_INTERSECTION_MUST_BE_EXACT_PUBLIC_CALENDAR")
    for rows in meta["licensed_payload_metadata"].values():
        for row in rows:
            path = Path(row["path"])
            st = path.lstat()
            need(path.resolve() == path and stat.S_ISREG(st.st_mode) and
                 (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns) ==
                 (row["device"], row["inode"], row["bytes"], row["mtime_ns"]),
                 "APPROVED_FROZEN_INPUT_METADATA_DRIFT:" + str(path))
    need((daily["scope"], month["scope"]) == (DAY, MONTH)
         and not os.path.lexists(daily["ownership"]["absent_historical_owner"])
         and not month["owner_evidence"]["old_paths"] and not month["owner_evidence"]["wave_scope_directories"]
         and day["mask_and_targets"]["raw_archive_reads"] == month["admission"]["body_open_count"] == 0
         and not observed_openers(Path(control["month"]["private_lock"])), "ORIGINAL_INPUT_PERMISSION_OR_PRIVATE_MONTH_LOCK_DRIFT")
    engine = pin(ENGINE)
    need(engine["sha256"] == ENGINE_SHA, "PINNED_ORIGINAL_JOINT_ENGINE_CHANGED")
    return meta, engine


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
        "status": "EXACT_DAY02_MONTH33_PAIR_INPUTS", "pair": PAIR, "source_controller": ISSUER,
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
