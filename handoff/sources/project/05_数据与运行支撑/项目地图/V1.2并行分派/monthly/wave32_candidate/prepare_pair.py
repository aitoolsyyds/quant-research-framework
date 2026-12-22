"""Reseal the original previews against just the verified fiscal118 book append."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile

from contract import (BRANCHES, CLAIM, DAY, DAY_OWNER, DAY_RESULT, FHOME, HERE, ISSUER, LANES, MONTH,
                      MONTHLY, MONTH_OWNER, PAIR, checked, need, pin, read, read_pin)
from fiscal_gate import AFTER, Pending, custody


PREVIEW = LANES / "technical/after_wave21_next_pair_preview/HANDOFF.json"
PREVIEW_SHA = "95a26bbeb511e36a6a1c14f00ab881515aa791e3947df447a37b77afb42239cc"
PREVIOUS = MONTHLY / "wave31/pair_controller_candidate/PAIR_INPUTS.json"
QUEUE = HERE / "QUEUE_SCAN.json"
INPUTS = HERE / "PAIR_INPUTS.json"
CUSTODY = HERE / "PREDECESSORS.json"
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def publish_bytes(path, data):
    if not path.is_file():
        with tempfile.NamedTemporaryFile("wb", dir=HERE) as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(stream.name, path)
            except FileExistsError:
                pass
    need(path.resolve() == path and path.read_bytes() == data, f"PRESERVE_EXISTING_DIFFERENT:{path.name}")
    return pin(path)


def publish(path, value):
    return publish_bytes(path, (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode())


def fresh_owners():
    need(not any(os.path.lexists(p) for p in (CLAIM, DAY_OWNER, BRANCHES, DAY_RESULT)),
         "WAVE32_PRESERVE_EXISTING_OWNER_OR_CLAIM")


def reconcile(preview, fiscal):
    frozen = read_pin(preview["queue"])
    before = frozen["formal_three_books"]
    current = {Path(fiscal["books"][name]["path"]).name: fiscal["books"][name]
               for name in ("index", "progress", "event_book")}
    stage = read_pin(read_pin(fiscal["original"]["launch"])["staged"])
    need(before == stage["baseline"]["fiscal_transaction_files"] and set(current) == set(before),
         "FISCAL118_ORIGINAL_THREE_BOOK_BASELINE_DRIFT")
    events_ref = fiscal["books"]["event_book"]
    events = checked(events_ref).read_bytes()
    last = before[Path(events_ref["path"]).name]
    prefix = events[:last["bytes"]]
    need(len(prefix) == last["bytes"] and sha256(prefix).hexdigest() == last["sha256"],
         "WAVE31_FORMAL_EVENT_PREFIX_DRIFT")
    suffix = [json.loads(line) for line in events[last["bytes"]:].splitlines()]
    need(len(suffix) == 1, "WAVE32_ONLY_FISCAL118_APPEND_EXPECTED")
    event = suffix[0]
    need(event["event"] == EVENT and event["task_id"] == fiscal["scope"] and event["added_keys"] == 778248
         and event["prespecified_numeric_cases"] == 5832, "WAVE32_EXACT_FISCAL118_APPEND")
    progress = read_pin(fiscal["books"]["progress"])
    rows = [json.loads(line) for line in events.splitlines()]
    daily, monthly = frozen["daily"], frozen["monthly"]
    for branch, axis in ((daily, "OTHER39_daily6_formal_axis_current"),
                         (monthly, "MONTH61_formal_axis_current")):
        old = branch["previous_event"]
        seen = [row for row in rows if row.get("event") == old["event"]]
        need(seen and seen[-1] == old and progress[axis] == branch["axis"], "DAILY_OR_MONTHLY_AXIS_ADVANCED")
    daily_events = [row["task_id"] for row in rows if row.get("event") == daily["previous_event"]["event"]]
    booked = set(daily_events)
    queue = read_pin(daily["original_queue"])["tasks"]
    need(len(booked) == len(daily_events) and next((scope for scope in queue if scope not in booked), None) == DAY
         and queue[daily["original_first_ordinal"] - 1] == DAY and daily["first_unposted"] == DAY,
         "WAVE32_ORIGINAL_DAILY_QUEUE_ADVANCED")
    need(monthly["unowned_in_frozen_order"][0] == MONTH and not monthly["retained"]["read_only_adoption_candidates"],
         "WAVE32_FROZEN_RELEASE_ORDER_OR_OLD_GAPS_CHANGED")
    for name in ("inventory", "frozen_release_audit", "original_native_registry"):
        checked(monthly[name])
    return frozen | {"formal_three_books": current, "fiscal118": fiscal["official"], "previous_queue": preview["queue"]}


def staged(write=False):
    preview_ref = pin(PREVIEW)
    need(preview_ref["sha256"] == PREVIEW_SHA, "WAVE32_ORIGINAL_PREVIEW_SOURCE_DRIFT")
    preview = read_pin(preview_ref)
    fiscal, technical = custody()
    queue = reconcile(preview, fiscal)
    daily = read_pin(preview["daily"]["preview"])
    monthly = read_pin(preview["monthly"]["preview"])
    fresh_owners()
    historical_day = Path(daily["ownership"]["absent_historical_owner"])
    need(not os.path.lexists(historical_day), "OLD_DAILY_OWNER_APPEARED")
    import sys
    sys.path.insert(0, str(MONTHLY / "wave2"))
    from resume_monthly import historical_paths
    need(not any(os.path.lexists(path) for path in historical_paths(MONTH))
         and not list(MONTHLY.glob(f"wave*/{MONTH}")), "OLD_MONTHLY_OWNER_APPEARED")
    processes = subprocess.check_output(["/bin/ps", "-ww", "-axo", "command="], text=True).splitlines()
    need(not any((DAY in row.split() or MONTH in row.split()) and "python" in row.split()[0].lower()
                 for row in processes if row.split()), "ANOTHER_CURRENT_PAIR_OWNER_RUNNING")

    month_control = read_pin(monthly["control"])
    month = month_control["month"]
    annual = read_pin(month["year_readset"])
    day = daily["frozen"]
    need((day["keys"], day["samples"], day["frame_count"]) == (65790, 72, 1306)
         and (month["keys"], month["samples"]) == (27084, 1464)
         and daily["input_permission_passed"] and daily["original_plan"]["installed_exit"]["exit"] == 0
         and daily["queue"] == monthly["queue"] == preview["queue"]
         and not any(x["production_lock_opened"] or x["production_started"] for x in (daily, monthly)),
         "WAVE32_EXACT_BOTH_ORIGINAL_PLAN_RESULTS")
    readset = annual["prepared_payloads"] + annual["public_references"] + annual["B_payloads"]
    need({p["path"] for p in day["cache"]}.isdisjoint(p["path"] for p in readset), "WAVE32_NATIVE_CACHE_OVERLAP")
    for ref in day["input_refs"] + readset:
        checked(ref)
    lock = Path(month["private_lock"])
    info = lock.lstat()
    need((info.st_dev, info.st_ino) != (fiscal["same_inode"]["device"], fiscal["same_inode"]["inode"]),
         "WAVE32_DISTINCT_MONTHLY_LEASE_REQUIRED")
    previous = read(PREVIOUS)
    links = {"fiscal": fiscal, "technical": technical}
    for ref in queue["formal_three_books"].values():
        checked(ref)
    if write:
        publish(CUSTODY, links)
        publish(QUEUE, queue)
    if not write and not all(path.is_file() for path in (CUSTODY, QUEUE, INPUTS)):
        raise Pending("WAITING_FOR_PRIVATE_WAVE32_STAGE")
    need(CUSTODY.is_file() and QUEUE.is_file() and read(CUSTODY) == links and read(QUEUE) == queue,
         "WAVE32_STAGE_CUSTODY_AND_QUEUE_REQUIRED")
    outline = {
        "status": "EXACT_WAVE32_PAIRED_INPUTS",
        "pair": PAIR, "source_controller": ISSUER,
        "daily": preview["daily"]["preview"], "monthly": preview["monthly"]["preview"], "queue_scan": pin(QUEUE),
        "original_queue_scan": preview["queue"], "original_pair_release": previous["original_pair_release"],
        "previous_pair_formal": preview["captured_after"], "daily_owner": str(DAY_OWNER), "monthly_owner": str(MONTH_OWNER),
        "resources": previous["resources"], "technical_launcher": pin(AFTER / "follow_fiscal.py"), "custody": pin(CUSTODY),
        "fiscal": {"formal": fiscal["official"], "shared_lock": fiscal["same_inode"],
                   "refs": {"staging": pin(FHOME / "STAGING.json"), "parent": fiscal["original"]["launch"],
                            "admission": pin(FHOME / "run-001/admission.json"),
                            "compute": fiscal["original"]["phases"]["compute"]["launch"]}},
    }
    if write:
        publish(INPUTS, outline)
    need(INPUTS.is_file() and read(INPUTS) == outline, "WAVE32_PAIR_STAGE_REQUIRED_OR_CHANGED")
    return outline
