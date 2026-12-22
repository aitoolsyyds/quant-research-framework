"""Bind the two actual frozen metadata plans without opening licensed bodies."""
import json
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from contract import PAIR, REAL_LOCK, lock_stat, need, pin, read_pin
from fiscal_gate import PREVIOUS, PREVIOUS_SHA, Pending, custody, no_shared_access

BASE = HERE.parent
INPUT_PINS = {
    "HANDOFF.json": "d1292d2d76c7cd78ee7ad88fefee7de925dc735c4afb70a1797479e78282f8f1",
    "DAILY_PREFLIGHT.json": "a2808f8bf43f5bc35d4e1879773357c1795e4e41c56fad4b3d165a7d8c594f63",
    "MONTH_PREFLIGHT.json": "27d85823efb885070ededd181453630d869aa04675bbd6e86082575961e71219",
    "QUEUE_SCAN.json": "306510267c307dba875fccb6894d4cf85a4000c43863d8d318d5ed7dfea90ff5",
}
CALENDAR_SHA = "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"


def checked_input(name):
    ref = pin(BASE / name)
    need(ref["sha256"] == INPUT_PINS[name], "DAY04_MONTH43_FROZEN_SOURCE_CHANGED:" + name)
    return ref, read_pin(ref)


def frozen():
    handoff, meta = checked_input("HANDOFF.json")
    daily_ref, day = checked_input("DAILY_PREFLIGHT.json")
    monthly_ref, month = checked_input("MONTH_PREFLIGHT.json")
    queue_ref, queue = checked_input("QUEUE_SCAN.json")
    control = read_pin(month["control"])["month"]
    annual = read_pin(control["year_readset"])
    day_keys = day["frozen"]
    need(meta["status"] == "PASS_NATIVE_QUEUE_AND_METADATA_WAIT_PRODUCTION_PREDECESSORS"
         and meta["daily"]["native_receipt"] == daily_ref and meta["monthly"]["native_receipt"] == monthly_ref
         and meta["queue"] == day["queue"] == month["queue"] == queue_ref
         and (day["scope"], month["scope"]) == tuple(PAIR)
         and (day_keys["keys"], day_keys["samples"], day_keys["frame_count"]) == (61818, 72, 1298)
         and (control["scope"], control["keys"], control["samples"]) == (PAIR[1], 25010, 1464)
         and annual["frozen_B_states"] == month["frozen_B"]
         and queue["daily"]["first_unposted"] == PAIR[0] and queue["daily"]["original_first_ordinal"] == 201
         and queue["monthly"]["unowned_in_frozen_order"][0] == PAIR[1]
         and not queue["monthly"]["retained"]["read_only_adoption_candidates"]
         and month["admission"]["body_open_count"] == 0 and day["input_permission_passed"] is True
         and not month["owner_evidence"]["old_paths"] and not Path(day["ownership"]["absent_historical_owner"]).exists(),
         "DAY04_MONTH43_WRONG_FROZEN_SCOPE_OR_RETAINED_OWNER")
    day_inputs = {ref["path"]: ref for ref in day_keys["input_refs"]}
    month_inputs = {ref["path"]: ref for group in ("prepared_payloads", "public_references", "B_payloads")
                    for ref in annual[group]}
    calendar = day_keys["calendar"]
    intersection = day_inputs.keys() & month_inputs.keys()
    need((len(day_inputs), len(month_inputs)) == (31, 21)
         and intersection == {calendar["path"]}
         and day_inputs[calendar["path"]] == month_inputs[calendar["path"]] == calendar
         and calendar["sha256"] == CALENDAR_SHA, "DAY04_MONTH43_ONLY_IDENTICAL_PUBLIC_CALENDAR_MAY_BE_SHARED")
    for ref in (day_inputs | month_inputs).values():
        path = Path(ref["path"])
        identity = path.lstat()
        need(path.resolve() == path and stat.S_ISREG(identity.st_mode) and identity.st_size == ref["bytes"],
             "DAY04_MONTH43_LICENSED_PATH_OR_SIZE_DRIFT:" + str(path))
    previous = pin(PREVIOUS)
    need(previous["sha256"] == PREVIOUS_SHA and meta["last_pair_final"] == previous, "DAY04_MONTH43_PRIOR_PAIR_CHANGED")
    return {"handoff": handoff, "plans": {"daily": daily_ref, "monthly": monthly_ref},
            "prior_pair": previous, "shared_lock": lock_stat(REAL_LOCK), "pair": PAIR,
            "daily_unposted_ordinal": 201, "keys": [61818, 25010], "samples": [72, 1464],
            "disjoint_input_counts": [31, 21], "public_shared_input": calendar}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_PREFLIGHT")
    no_shared_access()
    try:
        result = frozen()
        try:
            ready = custody()
        except Pending as reason:
            result |= {"status": "FROZEN_DAY04_MONTH43_WAITING_FOR_ACTUAL_PREDECESSORS", "reason": str(reason)}
            code = 75
        else:
            result |= {"status": "FROZEN_DAY04_MONTH43_ACTUAL_PREDECESSORS_READ_BACK", "custody": ready}
            code = 0
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        result, code = {"status": "DAY04_MONTH43_REFUSED_READONLY", "reason": str(error)}, 2
    print(json.dumps(result | {"production_lock_opened": False, "production_started": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
