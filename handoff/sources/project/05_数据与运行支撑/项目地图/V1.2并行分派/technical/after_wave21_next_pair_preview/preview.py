"""Run the already accepted plan-only entry points against the Wave31 formal readback."""

import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
WAVE31 = HERE.parents[1] / "monthly/wave31"
ENTRY = WAVE31 / "preflight.py"
ENTRY_SHA = "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950"
FORMAL = WAVE31 / "accepted_native_pair/FORMAL_POST.json"
PAST = ("other39-daily6.62.2023", "month61.33.2017")
NEXT = ("other39-daily6.63.2023", "month61.36.2017")


def verify_previous(original, snapshot):
    def checked(ref):
        path = Path(ref["path"])
        assert path.resolve() == path and original.pin(path) == ref
        return original.read(path)

    report = checked(original.pin(FORMAL))
    assert report["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
    assert report["repeat_added"] == 0 and report["formal_write"] is True
    events = [json.loads(line) for line in snapshot["raw"][original.H.L.EVENTS].splitlines()]
    progress = json.loads(snapshot["raw"][original.H.L.PROGRESS])
    assert [event["slots"] for event in report["events"]] == [[scope] for scope in reversed(PAST)]
    assert all(events.count(event) == 1 for event in report["events"])
    assert all(counts == [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]]
               for axis, counts in report["counts"].items())

    pair, wait, release, day, month = (
        checked(report[field]) for field in ("pair", "parent_actual_wait", "same_inode_release",
                                             "daily_candidate", "month_candidate"))
    assert (day["task_id"], month["scope"]) == PAST
    assert report["events"][0]["evidence"] == month and report["events"][1]["evidence"] == report["daily_candidate"]
    assert day["pair"] == report["pair"] and day["lock_release"] == report["same_inode_release"]
    assert wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
    assert release["pair_result"] == wait["controller_result"] == report["pair"]
    assert release["parent_actual_wait"] == report["parent_actual_wait"]
    assert release["acquired"] is release["closed"] is True
    assert release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
    assert pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
    assert set(pair["waits"]) == {"daily", "month"}
    assert all(row["source"] == "OWN_SUBPROCESS_WAIT" and row["native_exit"] == 0 for row in pair["waits"].values())
    acquired = checked(pair["acquisition"])
    assert wait["pid"] == acquired["pid"] and all(acquired[k] == release[k] for k in ("device", "inode"))
    assert acquired["lock"] == release["path"]
    for candidate in (day, month):
        for phase, native in candidate["native"].items():
            terminal = checked(native["exit"])
            assert terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
    return report, day, month


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly"))
    args = parser.parse_args()
    assert __debug__ and sha256(ENTRY.read_bytes()).hexdigest() == ENTRY_SHA
    spec = spec_from_file_location("_accepted_wave31_plan_entry", ENTRY)
    wave31 = module_from_spec(spec)
    spec.loader.exec_module(wave31)
    original = wave31.load_original()
    original.HERE = HERE
    original.PAIR_POST = FORMAL
    original.verify_pair = lambda snapshot: verify_previous(original, snapshot)
    if args.action == "scan":
        original.queue_scan()
    else:
        queue = original.baseline()
        assert (queue["daily"]["first_unposted"], queue["monthly"]["unowned_in_frozen_order"][0]) == NEXT
        {"daily": original.daily_preflight, "monthly": original.monthly_preflight}[args.action]()


if __name__ == "__main__":
    main()
