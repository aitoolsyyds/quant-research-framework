"""Stage the two frozen plans against the exact append from Wave32 to Fiscal124."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile

from contract import (BRANCHES, CLAIM, DAY, DAY_OWNER, DAY_RESULT, FHOME, HERE, ISSUER, LANES, MONTH, MONTHLY,
                      MONTH_OWNER, PAIR, checked, need, pin, read, read_pin)
from fiscal_gate import Pending, custody, timestamp


PREVIEW = HERE.with_name("wave33_next_pair_preview") / "HANDOFF.json"
PREVIEW_SHA = "72a7d7d07423bc4bdfb79f2fe7ac324ad857d715e6230c9e35f3611827f6ace0"
PREVIOUS = MONTHLY / "wave32_candidate/PAIR_INPUTS.json"
CROSS = LANES / "cross26/wave16_frozen_176_184_candidate/managed.py"
QUEUE = HERE / "QUEUE_SCAN.json"
INPUTS = HERE / "PAIR_INPUTS.json"
CUSTODY = HERE / "PREDECESSORS.json"
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def publish_bytes(path, data):
    if not path.is_file():
        with NamedTemporaryFile("wb", dir=path.parent) as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(stream.name, path)
            except FileExistsError:
                pass
    need(path.resolve() == path and path.read_bytes() == data, f"EXISTING_DIFFERENT_WAVE33_RECEIPT:{path.name}")
    return pin(path)


def publish(path, value):
    return publish_bytes(path, (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode())


def fresh_owners():
    need(not any(os.path.lexists(p) for p in (CLAIM, DAY_OWNER, BRANCHES, DAY_RESULT)),
         "WAVE33_PRESERVE_EXISTING_OWNER_OR_CLAIM")


def reconcile(preview, fiscal, cross):
    frozen = read_pin(preview["queue"])
    old = frozen["formal_three_books"]
    books = {Path(ref["path"]).name: ref for ref in fiscal["books"].values()}
    need(set(books) == set(old) and old == preview["formal_three_books_before_new_fiscal_appends"],
         "WAVE33_FROZEN_WAVE32_BASELINE_DRIFT")
    eventbook = checked(fiscal["books"]["event_book"])
    known = old[eventbook.name]
    events = eventbook.read_bytes()
    before, added = events[:known["bytes"]], events[known["bytes"]:]
    need(sha256(before).hexdigest() == known["sha256"], "WAVE33_FROZEN_WAVE32_EVENT_PREFIX_DRIFT")
    rows = [json.loads(line) for line in added.splitlines()]
    need(len(rows) == 2 and [row["event"] for row in rows] == [EVENT, EVENT]
         and [row["task_id"] for row in rows] == ["fiscal162.201912.202001", "fiscal162.202002.202003"]
         and [(row["added_keys"], row["prespecified_numeric_cases"]) for row in rows] == [(779868, 5832), (781164, 5832)]
         and [row["accepted_keys"] for row in rows] == [46961532, 47742696]
         and rows[1] == fiscal["event"] and timestamp(rows[0]["at"]) <= timestamp(cross["closed_at"])
         <= timestamp(rows[1]["at"]), "WAVE33_REQUIRES_ONLY_ORDERED_FISCAL122_AND_124_APPEND")
    after = read_pin(fiscal["books"]["progress"])
    old_events = [json.loads(line) for line in before.splitlines()]
    day_axis, month_axis = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
    for branch, axis in ((frozen["daily"], day_axis), (frozen["monthly"], month_axis)):
        event = branch["previous_event"]
        axis_events = [row for row in old_events if row.get("event") == event["event"]]
        need(axis_events and axis_events[-1] == event and after[axis] == branch["axis"], "WAVE33_DAILY_OR_MONTHLY_AXIS_DRIFT")
    day = frozen["daily"]
    accepted = {row["task_id"] for row in old_events if row.get("event") == day["previous_event"]["event"]}
    queue = read_pin(day["original_queue"])["tasks"]
    need(queue[day["original_first_ordinal"] - 1] == DAY == day["first_unposted"]
         and next((task for task in queue if task not in accepted), None) == DAY,
         "WAVE33_ORIGINAL_DAILY_QUEUE_ORDER_DRIFT")
    month = frozen["monthly"]
    need(month["unowned_in_frozen_order"][0] == MONTH and not month["retained"]["read_only_adoption_candidates"],
         "WAVE33_ORIGINAL_MONTHLY_PLAN_OR_OLD_GAP_DRIFT")
    for name in ("inventory", "frozen_release_audit", "original_native_registry"):
        checked(month[name])
    return frozen | {"formal_three_books": books, "fiscal124": fiscal["official"], "previous_queue": preview["queue"]}


def validate_plans(preview, fiscal):
    daily = read_pin(preview["daily"]["preflight"])
    monthly = read_pin(preview["monthly"]["preflight"])
    fresh_owners()
    day_owner = Path(daily["ownership"]["absent_historical_owner"])
    need(not os.path.lexists(day_owner), "OLD_DAILY_OWNER_APPEARED")
    import sys
    sys.path.insert(0, str(MONTHLY / "wave2"))
    from resume_monthly import historical_paths
    need(not any(os.path.lexists(path) for path in historical_paths(MONTH))
         and not list(MONTHLY.glob(f"wave*/{MONTH}")), "OLD_MONTHLY_OWNER_APPEARED")
    commands = subprocess.check_output(["/bin/ps", "-ww", "-axo", "command="], text=True).splitlines()
    need(not any((DAY in row.split() or MONTH in row.split()) and "python" in row.split()[0].lower()
                 for row in commands if row.split()), "ANOTHER_CURRENT_PAIR_OWNER_RUNNING")
    month = read_pin(monthly["control"])["month"]
    annual, day = read_pin(month["year_readset"]), daily["frozen"]
    need((day["keys"], day["samples"], day["frame_count"]) == (59502, 72, 1327)
         and (month["keys"], month["samples"]) == (24400, 1464)
         and daily["input_permission_passed"] and daily["original_plan"]["installed_exit"]["exit"] == 0
         and daily["queue"] == monthly["queue"] == preview["queue"]
         and not any(source["production_lock_opened"] or source["production_started"] for source in (daily, monthly)),
         "WAVE33_BOTH_ORIGINAL_PLAN_RESULTS_DRIFT")
    reads = annual["prepared_payloads"] + annual["public_references"] + annual["B_payloads"]
    day_refs = {ref["path"]: ref for ref in day["input_refs"]}
    month_refs = {ref["path"]: ref for ref in reads}
    common = preview["shared_read_only_calendar"]
    need({ref["path"] for ref in day["cache"]}.isdisjoint(month_refs)
         and set(day_refs) & set(month_refs) == {common["path"]}
         and day_refs[common["path"]] == month_refs[common["path"]] == common,
         "WAVE33_ONLY_EXACT_DAILY_MONTHLY_SHARED_READ_ONLY_CALENDAR")
    for ref in day["input_refs"] + reads:
        checked(ref)
    lease = Path(month["private_lock"]).lstat()
    need((lease.st_dev, lease.st_ino) != (fiscal["same_inode"]["device"], fiscal["same_inode"]["inode"]),
         "WAVE33_PRIVATE_MONTHLY_LEASE_MUST_BE_DISTINCT")


def staged(write=False):
    preview_ref = pin(PREVIEW)
    need(preview_ref["sha256"] == PREVIEW_SHA, "PINNED_WAVE33_PREVIEWS_DRIFT")
    preview = read_pin(preview_ref)
    fiscal, cross = custody()
    cross = cross | {"cross_closed_at": cross["closed_at"]}
    queue = reconcile(preview, fiscal, cross)
    validate_plans(preview, fiscal)
    previous = read(PREVIOUS)
    links = {"fiscal": fiscal, "cross": cross}
    if write:
        publish(CUSTODY, links)
        publish(QUEUE, queue)
    if not all(path.is_file() for path in (CUSTODY, QUEUE)):
        raise Pending("WAITING_FOR_PRIVATE_WAVE33_STAGE")
    need(read(CUSTODY) == links and read(QUEUE) == queue, "WAVE33_STAGE_CUSTODY_OR_FORMAL_QUEUE_DRIFT")
    outline = {
        "status": "EXACT_WAVE33_PAIRED_INPUTS", "pair": PAIR, "source_controller": ISSUER,
        "daily": preview["daily"]["preflight"], "monthly": preview["monthly"]["preflight"], "queue_scan": pin(QUEUE),
        "original_queue_scan": preview["queue"], "original_pair_release": previous["original_pair_release"],
        "previous_pair_formal": preview["prior_wave32"]["formal"], "daily_owner": str(DAY_OWNER),
        "monthly_owner": str(MONTH_OWNER), "resources": previous["resources"],
        "cross16_launcher": pin(CROSS), "custody": pin(CUSTODY),
        "fiscal": {"formal": fiscal["official"], "shared_lock": fiscal["same_inode"],
                   "refs": {"staging": pin(FHOME / "STAGING.json"), "parent": fiscal["original"]["launch"],
                            "admission": pin(FHOME / "run-001/admission.json"),
                            "compute": fiscal["original"]["native"]["compute"]["launch"]}},
    }
    if write:
        publish(INPUTS, outline)
    if not INPUTS.is_file():
        raise Pending("WAITING_FOR_WAVE33_COMPOSITE_PLAN")
    need(read(INPUTS) == outline, "WAVE33_EXACT_PAIR_STAGE_CHANGED")
    return outline
