"""Scan the original two frozen queues from actual Day910/Month668."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PRIOR = MONTHLY / "next_after_day909_month667_candidate"
FINAL = PRIOR / "formal_after_07_33_candidate/FINAL_READBACK.json"
FINAL_SHA = "63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3"
SYNC = LANES.parent / "同步记录/2026-12-09_V1.2_日910月668正式中控与索引读回.json"
SYNC_SHA = "4c05da794c81fb705d29a90bd42b62630da90ec3866374c5796f336ddb03ec3c"


def load(path, sha, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != sha:
        raise ValueError("EXACT_PRIOR_SOURCE_REQUIRED:" + path.name)
    spec = spec_from_file_location(name, path)
    loaded = module_from_spec(spec)
    sys.modules[name] = loaded
    spec.loader.exec_module(loaded)
    return loaded


P = load(PRIOR / "preflight.py", "0aa7ef472e3890a5c9e13cab30035e271e0a92a090996e6dfd68b3fece896558",
         "_previous_exact_day07_month33_queue")
V = P.P.V


def original_entries(output):
    original, guard = P.original_entries(output, None)
    guard.HERE = output
    original.PAIR_POST = FINAL
    prior_ref = V.Q.sealed(FINAL, FINAL_SHA)
    sync_ref = V.Q.sealed(SYNC, SYNC_SHA)
    formal, sync = V.exact(prior_ref), V.exact(sync_ref)
    receive = V.exact(formal["formal_post"])
    day, month = [V.exact(receive[role + "_candidate"]) for role in ("daily", "month")]
    wait = V.exact(formal["post_wait"])
    original.need(formal["status"] == receive["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
                  and formal["scope"] == [day["task_id"], month["scope"]] == ["other39-daily6.07.2024", "month61.33.2019"]
                  and (day["keys"], day["samples"], month["formal_keys"], month["independent_samples"]) == (61110, 72, 24034, 1464)
                  and formal["formal_books"] == sync["formal_books"] and prior_ref == sync["formal_readback"]
                  and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int
                  and wait["native_exit"] == 0 and wait["at"] == formal["at"],
                  "EXACT_FORMAL_DAY910_MONTH668_AND_PUBLISHER_WAIT_REQUIRED")

    def verify(snapshot):
        original.need(original.formal_pins(snapshot) == formal["formal_books"],
                      "FORMAL_140_910_668_MOVED_REVIEW_ACTUAL_NEXT_APPEND")
        return {"events": formal["formal_events"]}, day, month

    original.verify_pair = verify
    return original, guard


def selected(queue, need):
    return P.selected(queue, need)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly"))
    parser.add_argument("label")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("USE_ORIGINAL_ISOLATED_METADATA_RUNTIME")
    output = HERE / args.label
    if output.parent != HERE or output.resolve() != output or not args.label.startswith("readback-"):
        raise ValueError("EXACT_PRIVATE_READBACK_ROOT_REQUIRED")
    if args.action == "scan":
        output.mkdir()
    original, guard = original_entries(output)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    q = original.baseline()
    day, _ = selected(q, original.need)
    if args.action == "daily":
        ready = original.read(original.S.FROZEN / day / "execution_v1/READY.json")
        plan = original.read(original.checked(ready["first_bucket_plan"]))
        controls = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        original.need({p.name for p in controls} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"},
                      "ONLY_ORIGINAL_CALENDAR_AND_ROSTER_METADATA")
        guard.read_guard(controls)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    raise SystemExit(main())
