"""Read the approved previous pair and the next exact frozen queue metadata."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
PRIOR = MONTHLY / "daily_month_next_after_cross032_040_candidate"
ADOPTION = PRIOR / "adoption_candidate"
FINAL = ADOPTION / "FINAL_READBACK.json"
OUTER = PRIOR / "controller_after_cross_run_001/RESULT.json"
JOB = "day03-month36-after-cross032-040"
PAIR = ["other39-daily6.03.2024", "month61.36.2018"]
COUNTS = {"OTHER39_daily6_formal_axis_current": [906, 54092922],
          "MONTH61_formal_axis_current": [664, 19121914]}


def load(path, name, expected):
    if sha256(path.read_bytes()).hexdigest() != expected:
        raise ValueError("Original queue program has changed: " + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def validate_prior(original, snapshot):
    pin, need, checked = original.pin, original.need, original.W.checked
    outer_ref, final_ref = pin(OUTER), pin(FINAL)
    outer, final = checked(outer_ref), checked(final_ref)
    need(outer_ref["sha256"] == "8e57abb836e626076d83e2138cf160964e2e8138e0b6b2b77342282c91db829a"
         and final_ref["sha256"] == "519f9febb3f95ff86a46acab1acd7d3e6e428788f819e622ac4156f0f51f92ea"
         and outer["status"] == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK"
         and outer["job"] == JOB and outer["formal"] == final_ref
         and outer["pair"] == final["scope"] == PAIR and outer["counts"] == final["counts"] == COUNTS
         and final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["repeat_added"] == 0,
         "Previous pair hash, actual job, or formal receipt drift")
    post, parent, child, release = (checked(final[key]) for key in
                                   ("post_wait", "native_wait", "native_result", "same_inode_release"))
    terminal = checked(final["native_readback"])
    identity = original.R.LOCK.stat()
    need(post["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
         and type(post["native_exit"]) is type(parent["native_exit"]) is int
         and post["native_exit"] == parent["native_exit"] == 0
         and terminal["status"] == "ACTUAL_PAIR_DAY03_MONTH36_RELEASED"
         and terminal["original_result"] == final["native_result"]
         and terminal["actual_parent_wait"] == release["parent_actual_wait"] == final["native_wait"]
         and terminal["same_inode_release"] == final["same_inode_release"]
         and child["status"] == "PASS_PAIR" and child["shared_fd_closed"] is True
         and child["drain"]["all_other_openers_gone"] is True
         and set(child["waits"]) == {"daily", "month"}
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["pair_result"] == final["native_result"] == parent["controller_result"]
         and release["acquired"] is release["closed"] is True
         and (release["device"], release["inode"]) == (identity.st_dev, identity.st_ino),
         "Previous pair original process and inode receipt drift")
    for waited in child["waits"].values():
        need(waited["source"] == "OWN_SUBPROCESS_WAIT" and waited["native_exit"] == 0,
             "Previous pair native subprocess did not close")
    events = [json.loads(line) for line in snapshot["raw"][original.H.L.EVENTS].splitlines()]
    expected_events = final["formal_events"]
    official = json.loads(snapshot["raw"][original.H.L.PROGRESS])
    formal = checked(final["formal_post"])
    need(formal["events"] == expected_events and formal["counts"] == COUNTS
         and formal["pair"] == final["native_result"] and formal["same_inode_release"] == final["same_inode_release"]
         and [event["slots"] for event in expected_events] == [[task] for task in PAIR[::-1]]
         and all(events.count(event) == 1 for event in expected_events)
         and all(counts == [official[axis]["accepted_bucket_years"], official[axis]["accepted_keys"]]
                 for axis, counts in COUNTS.items()), "Official previous pair projection drift")
    day_ref, month_ref = (formal[key] for key in ("daily_candidate", "month_candidate"))
    day, month = checked(day_ref), checked(month_ref)
    need(day_ref == expected_events[1]["evidence"] and day["pair"] == final["native_result"]
         and day["lock_release"] == final["same_inode_release"]
         and (day["task_id"], day["keys"], day["samples"]) == (PAIR[0], 62856, 72)
         and (month["scope"], month["formal_keys"], month["independent_samples"]) == (PAIR[1], 27999, 1464)
         and expected_events[0]["evidence"]["acceptance"] == month["acceptance"],
         "Previous pair original products do not bind")
    for branch in (day, month):
        need(set(branch["native"]) == {"compute", "check"}, "Previous pair original A/B missing")
        for phase, value in branch["native"].items():
            waited = checked(value["exit"])
            need(waited["phase"] == phase and waited["native_exit"] == waited["supervisor_exit"] == 0,
                 "Previous pair original A/B not accepted")
    return {"events": expected_events}, day, month


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    action, *label = sys.argv[1:]
    assert action in {"scan", "daily", "monthly"} and len(label) <= 1
    output = HERE / label[0] if label else HERE
    assert output == HERE or (output.parent == HERE and output.name.startswith("readback-"))
    output.mkdir(exist_ok=True)
    loader = load(MONTHLY / "wave31/preflight.py", "_after_906_original_queue",
                  "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950")
    guard = load(MONTHLY / "daily_month_next_after_wave26_board_recovery/preflight.py", "_after_906_metadata_guard",
                 "efd0bbee5819ae3b9414bd06ab1f646908f0b76abbcd89b45d77dabbf602d403")
    original = loader.load_original()
    original.HERE, original.PAIR_POST = output, FINAL
    original.verify_pair = lambda snapshot: validate_prior(original, snapshot)
    guard.HERE = output
    if action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    queue = original.baseline()
    if action == "daily":
        task = queue["daily"]["first_unposted"]
        frozen = original.S.FROZEN / task / "execution_v1/READY.json"
        plan = original.read(original.checked(original.read(frozen)["first_bucket_plan"]))
        allowed = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        assert {path.name for path in allowed} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"}
        guard.read_guard(allowed)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    main()
