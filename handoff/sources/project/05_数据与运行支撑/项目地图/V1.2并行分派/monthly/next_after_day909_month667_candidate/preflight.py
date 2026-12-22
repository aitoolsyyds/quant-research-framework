"""Reopen the original unowned day/month queue after actual Day909/Month667."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PREVIOUS = MONTHLY / "next_after_day908_month666_candidate"
FINAL = PREVIOUS / "managed_day06_month31_candidate/adoption_candidate/FINAL_READBACK.json"
SYNC = LANES.parent / "同步记录/2026-12-09_V1.2_日909月667联合正式三账与索引读回.json"


def load(path, sha, name):
    data = path.read_bytes()
    if path.resolve() != path or sha256(data).hexdigest() != sha:
        raise ValueError("EXACT_ORIGINAL_SOURCE_REQUIRED:" + path.name)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


P = load(PREVIOUS / "preflight.py", "4dfd661d13a9bdc5039ed25bcaebd37416fc036debd72cac74d3ebc681cee0e8",
         "_previous_exact_board_and_queue")


def original_entries(output, fiscal140_gate_sha):
    original, guard = P.original_entries(output)
    guard.HERE = output
    original.PAIR_POST = FINAL
    need = original.need
    sync = P.V.Q.sealed(SYNC, "5ce682c327791036c37d72c23d29848d129eaf18e6ea92028f404bd5e21fc937")
    final_ref = P.V.Q.sealed(FINAL, "0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2")
    prior = P.V.exact(final_ref)
    receiver = P.V.exact(prior["formal_post"])
    day, month = [P.V.exact(receiver[role + "_candidate"]) for role in ("daily", "month")]
    report = P.V.exact(sync)
    need(prior["status"] == receiver["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and prior["scope"] == [day["task_id"], month["scope"]] == ["other39-daily6.06.2024", "month61.31.2019"]
         and (day["keys"], day["samples"], month["formal_keys"], month["independent_samples"]) == (57936, 72, 27206, 1464)
         and prior["formal_books"] == report["three_books"] and final_ref == report["formal_readback"],
         "EXACT_CURRENT_DAY909_MONTH667_FORMAL_SOURCES_REQUIRED")

    def verify(snapshot):
        books = original.formal_pins(snapshot)
        if fiscal140_gate_sha is None:
            need(books == prior["formal_books"], "LIVE_FORMAL_138_909_667_CHANGED_REVIEW_NEW_PREDECESSOR")
        else:
            need(books != prior["formal_books"], "WAIT_ACTUAL_FORMAL140_BEFORE_FRESH_QUEUE")
            sys.path.insert(0, str(HERE))
            from custody import CROSS, fiscal_receipts
            gate = load(CROSS / "gate.py", fiscal140_gate_sha, "_actual_fiscal140_for_fresh_queue")
            accepted, _, current, _ = fiscal_receipts(gate, books)
            need(accepted is not None and current["baseline_books"] == prior["formal_books"],
                 "WAIT_EXACT_FORMAL140_ON_PRIOR_138_909_667_BEFORE_FRESH_QUEUE")
        return {"events": prior["formal_events"]}, day, month

    original.verify_pair = verify
    return original, guard


def selected(queue, need):
    day = queue["daily"]
    month = queue["monthly"]
    current = day["pending"][0]
    need(current["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
         and not month["retained"]["read_only_adoption_candidates"]
         and bool(month["unowned_in_frozen_order"]), "EARLIER_EXISTING_OR_RECEIVABLE_OWNER_REQUIRES_ORIGINAL_REVIEW")
    return day["first_unposted"], month["unowned_in_frozen_order"][0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly"))
    parser.add_argument("label")
    parser.add_argument("--fiscal140-gate-sha", help="require the actual accepted Fiscal140 transition for a new queue scan")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("USE_ORIGINAL_ISOLATED_METADATA_RUNTIME")
    output = HERE / args.label
    if output.parent != HERE or output.resolve() != output or not args.label.startswith("readback-"):
        raise ValueError("EXACT_CANDIDATE_READBACK_ROOT_REQUIRED")
    if args.action == "scan":
        output.mkdir()
    original, guard = original_entries(output, args.fiscal140_gate_sha)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    q = original.baseline()
    day, month = selected(q, original.need)
    if args.action == "daily":
        ready = original.read(original.S.FROZEN / day / "execution_v1/READY.json")
        plan = original.read(original.checked(ready["first_bucket_plan"]))
        controls = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        original.need({path.name for path in controls} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"},
                      "ONLY_ORIGINAL_CALENDAR_AND_ROSTER_METADATA")
        guard.read_guard(controls)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    raise SystemExit(main())
