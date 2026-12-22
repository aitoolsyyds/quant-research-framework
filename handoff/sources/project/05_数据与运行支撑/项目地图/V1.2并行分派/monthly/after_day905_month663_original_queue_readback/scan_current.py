"""Run the original queue scan with the latest actually accepted pair."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
PRIOR = MONTHLY / "daily_month_next_after_wave27_import_recovery_candidate"
ADOPTION = PRIOR / "adoption_candidate"
FINAL = ADOPTION / "FINAL_READBACK.json"
PAIR = ["other39-daily6.02.2024", "month61.33.2018"]
COUNTS = {"OTHER39_daily6_formal_axis_current": [905, 54030066],
          "MONTH61_formal_axis_current": [663, 19093915]}


def load(artifact, label, checksum):
    if sha256(artifact.read_bytes()).hexdigest() != checksum:
        raise ValueError("Original queue scanner source changed")
    spec = spec_from_file_location(label, artifact)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prior_snapshot(original, snapshot):
    final_ref = original.pin(FINAL)
    final = original.W.checked(final_ref)
    projection = original.read(PRIOR / "controller_after_cross_run_002/RESULT.json")
    original.need(final_ref["sha256"] == "de3f06ecd8d8ebdbd65c6dc4e618bc6c344dd9e1c7e3c150fc0332fc10411dc3"
                  and projection["status"] == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK"
                  and projection["formal"] == final_ref and final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
                  and final["scope"] == PAIR and final["counts"] == COUNTS and final["repeat_added"] == 0,
                  "Actual previous pair custody changed")
    post = original.W.checked(final["post_wait"])
    parent = original.W.checked(final["native_wait"])
    release = original.W.checked(final["same_inode_release"])
    pair = original.W.checked(final["native_result"])
    inode = original.R.LOCK.stat()
    original.need(post["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
                  and post["native_exit"] == parent["native_exit"] == 0
                  and pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
                  and release["parent_actual_wait"] == final["native_wait"] == pair.get("parent_actual_wait", final["native_wait"])
                  and release["pair_result"] == final["native_result"] == parent["controller_result"]
                  and release["acquired"] is release["closed"] is True
                  and (release["device"], release["inode"]) == (inode.st_dev, inode.st_ino),
                  "Original previous pair is missing real exits or inode release")
    for phase in pair["waits"].values():
        original.need(phase["source"] == "OWN_SUBPROCESS_WAIT" and phase["native_exit"] == 0,
                      "Original pair branch did not complete")
    events = [json.loads(line) for line in snapshot["raw"][original.H.L.EVENTS].splitlines()]
    expected_events = final["formal_events"]
    official = json.loads(snapshot["raw"][original.H.L.PROGRESS])
    original.need(len(expected_events) == 2 and [event["slots"] for event in expected_events] == [[task] for task in PAIR[::-1]]
                  and all(events.count(event) == 1 for event in expected_events)
                  and all(counts == [official[axis]["accepted_bucket_years"], official[axis]["accepted_keys"]]
                          for axis, counts in COUNTS.items()), "Current pair book projection changed")
    branch = ADOPTION / "accepted_native_pair/day02-month33-after-cross016-024"
    day_pin, month_pin = (original.pin(branch / name) for name in ("DAILY_CANDIDATE.json", "MONTH_CANDIDATE.json"))
    day, month = original.W.checked(day_pin), original.W.checked(month_pin)
    original.need(day_pin == expected_events[1]["evidence"] and day["pair"] == final["native_result"]
                  and day["lock_release"] == final["same_inode_release"]
                  and (day["task_id"], day["keys"], day["samples"]) == (PAIR[0], 69360, 72)
                  and (month["scope"], month["formal_keys"], month["independent_samples"]) == (PAIR[1], 24705, 1464)
                  and expected_events[0]["evidence"]["acceptance"] == month["acceptance"],
                  "Exact previous pair outputs changed")
    for branch_result in (day, month):
        for tag, value in branch_result["native"].items():
            waited = original.W.checked(value["exit"])
            original.need(waited["phase"] == tag and waited["native_exit"] == waited["supervisor_exit"] == 0,
                          "Previous original A/B result not accepted")
    return {"events": expected_events}, day, month


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    loader = load(MONTHLY / "wave31/preflight.py", "_next_pair_queue",
                  "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950")
    guard = load(MONTHLY / "daily_month_next_after_wave26_board_recovery/preflight.py", "_original_pair_read_guard",
                 "efd0bbee5819ae3b9414bd06ab1f646908f0b76abbcd89b45d77dabbf602d403")
    if sys.argv[1:] == ["scan"]:
        action = "scan"
    elif sys.argv[1:] in (["daily"], ["monthly"]):
        action = sys.argv[1]
    else:
        raise ValueError("Use scan, daily, or monthly")
    original = loader.load_original()
    original.HERE, original.PAIR_POST = HERE, ADOPTION / "FORMAL_POST.json"
    original.verify_pair = lambda snapshot: prior_snapshot(original, snapshot)
    guard.HERE = HERE
    if action == "scan":
        guard.read_guard(set())
        original.queue_scan()
        return
    queue = original.baseline()
    if action == "daily":
        task = queue["daily"]["first_unposted"]
        ready = original.S.FROZEN / task / "execution_v1/READY.json"
        frozen = original.read(original.checked(original.read(ready)["first_bucket_plan"]))
        limited = {Path(frozen[key]["path"]) for key in ("calendar", "qual_npz")}
        guard.read_guard(limited)
        guard.metadata_day(original, HERE)
        original.daily_preflight()
    else:
        guard.read_guard({original.monthly.ELIGIBILITY})
        guard.metadata_month(original)
        original.monthly_preflight()


if __name__ == "__main__":
    main()
