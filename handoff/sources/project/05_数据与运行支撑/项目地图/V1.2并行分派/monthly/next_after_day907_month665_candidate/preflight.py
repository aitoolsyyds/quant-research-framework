"""Replay the original native plan-only commands after the actual day04/month43 pair."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PRIOR = MONTHLY / "after_day906_month664_original_queue_candidate/managed_wiring"
FINAL = PRIOR / "adoption_candidate/FINAL_READBACK.json"
FINAL_SHA = "84b2a83bb462546cea123bea7105039f9e86626b7a6873427387d08b17a50b96"
JOB = "day04-month43-after-cross048-056"
BOARD = PRIOR / "controller_runs" / JOB
OUTER = PRIOR / "controller_after_cross_run_001/RESULT.json"
OUTER_SHA = "4aef10f846720271ef64172a98f22077346f77083696613347de1398e4aa49eb"
OLD_PAIR = ["other39-daily6.04.2024", "month61.43.2018"]
COUNTS = {"OTHER39_daily6_formal_axis_current": [907, 54_154_740],
          "MONTH61_formal_axis_current": [665, 19_146_924]}
FISCAL_ADOPT = LANES / "fiscal/wave30_202103_202104_readonly_candidate/adoption_candidate"
CROSS = LANES / "cross26/wave21_2017_00_064_072_readonly_candidate/managed_candidate"


def load(path, name, expected):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != expected:
        raise ValueError("Original queue program has changed: " + str(path))
    module = module_from_spec(spec_from_file_location(name, path))
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def zero(value):
    return type(value) is int and value == 0


def validate_prior(original, snapshot):
    pin, need, checked = original.pin, original.need, original.W.checked

    def exact(path, ref):
        need(ref == pin(path), "Prior-pair custody path or digest changed: " + str(path))
        return checked(ref)

    final_ref, outer_ref = pin(FINAL), pin(OUTER)
    need(final_ref["sha256"] == FINAL_SHA and outer_ref["sha256"] == OUTER_SHA, "Actual 907/665 receipt changed")
    final, outer = checked(final_ref), checked(outer_ref)
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and outer["job"] == JOB
         and outer["status"] == "DAY04_MONTH43_NATIVE_A_B_AND_SAME_INODE_READ_BACK"
         and outer["pair"] == final["scope"] == OLD_PAIR and final["counts"] == COUNTS and zero(final["repeat_added"])
         and outer["native"] == final["native_readback"] and outer["release"] == final["same_inode_release"]
         and outer["cross_terminal"] == final["cross_predecessor"]["terminal"],
         "DAY04_MONTH43_WRONG_ACTUAL_FORMAL_RECEIPT")
    result = exact(BOARD / "RESULT.json", final["native_result"])
    parent = exact(BOARD / "WAIT.json", final["native_wait"])
    terminal = exact(BOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    released = exact(BOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    prior_cross_release = checked(final["cross_predecessor"]["release"])
    prior_post = exact(PRIOR / "adoption_candidate/post-001/POST_WAIT.json", final["post_wait"])
    need(prior_post["source"] == parent["source"] == "ACTUAL_PARENT_WAIT"
         and zero(prior_post["native_exit"]) and zero(parent["native_exit"])
         and terminal["status"] == "ACTUAL_PAIR_DAY04_MONTH43_RELEASED" and terminal["pair"] == OLD_PAIR
         and terminal["original_result"] == parent["controller_result"] == released["pair_result"] == final["native_result"]
         and terminal["actual_parent_wait"] == released["parent_actual_wait"] == final["native_wait"]
         and terminal["same_inode_release"] == final["same_inode_release"]
         and result["status"] == "PASS_PAIR" and result["shared_fd_closed"] is True
         and result["drain"]["all_other_openers_gone"] is True and set(result["waits"]) == {"daily", "month"}
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and released["acquired"] is released["closed"] is True
         and all(released[key] == prior_cross_release[key] for key in ("path", "inode", "device"))
         and released["path"] == str(original.R.LOCK),
         "DAY04_MONTH43_WRONG_NATIVE_PARENT_OR_SAME_INODE_RELEASE")
    for wait in result["waits"].values():
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and zero(wait["native_exit"]), "DAY04_MONTH43_BRANCH_WAIT_FAILED")

    formal = exact(PRIOR / "adoption_candidate/FORMAL_POST.json", final["formal_post"])
    expected_events = final["formal_events"]
    event_bytes = snapshot["raw"][original.H.L.EVENTS]
    events = [json.loads(line) for line in event_bytes.splitlines()]
    progress = json.loads(snapshot["raw"][original.H.L.PROGRESS])
    need(formal["scope"] == OLD_PAIR and formal["events"] == expected_events and formal["counts"] == COUNTS
         and formal["pair"] == final["native_result"] and formal["same_inode_release"] == final["same_inode_release"]
         and [event["slots"] for event in expected_events] == [[task] for task in reversed(OLD_PAIR)]
         and all(events.count(event) == 1 for event in expected_events)
         and all(counts == [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]]
                 for axis, counts in COUNTS.items()),
         "LIVE_DAILY_MONTHLY_PROJECTION_DIFFERS_FROM_907_665")

    current = original.formal_pins(snapshot)
    fiscal_axis = progress["FISCAL162_formal_axis_current"]
    fiscal_counts = [len(fiscal_axis["accepted_periods"]), fiscal_axis["accepted_keys"]]
    fiscal_ref = FISCAL_ADOPT / "FINAL_READBACK.json"
    if current == final["formal_books"]:
        need(fiscal_counts == [134, 51_782_490], "DAY907_MONTH665_FISCAL134_BASELINE_DRIFT")
    else:
        # Accept the only scheduled append once its own actual formal readback exists.
        need(fiscal_ref.is_file(), "THREE_BOOKS_CHANGED_BEFORE_WAVE30_ACTUAL_FORMAL_READBACK")
        next_final = checked(pin(fiscal_ref))
        event = next_final["formal_event"]
        prefix_size = final["formal_books"][original.H.L.EVENTS]["bytes"]
        prefix, added = event_bytes[:prefix_size], event_bytes[prefix_size:]
        need(next_final["status"] == "WAVE30_FISCAL136_READBACK"
             and next_final["scope"] == event["task_id"] == "fiscal162.202103.202104"
             and current == next_final["formal_books"] and fiscal_counts == [136, 52_692_606]
             and sha256(prefix).hexdigest() == final["formal_books"][original.H.L.EVENTS]["sha256"]
             and [json.loads(line) for line in added.splitlines()] == [event],
             "LIVE_THREE_BOOKS_ARE_NEITHER_PRIOR_PAIR_NOR_EXACT_WAVE30_APPEND")

    day_ref, month_ref = (formal[key] for key in ("daily_candidate", "month_candidate"))
    day, month = checked(day_ref), checked(month_ref)
    need(day_ref == expected_events[1]["evidence"] and day["pair"] == final["native_result"]
         and day["lock_release"] == final["same_inode_release"]
         and (day["task_id"], day["keys"], day["samples"]) == (OLD_PAIR[0], 61818, 72)
         and (month["scope"], month["formal_keys"], month["independent_samples"]) == (OLD_PAIR[1], 25010, 1464)
         and expected_events[0]["evidence"]["acceptance"] == month["acceptance"],
         "DAY04_MONTH43_ACTUAL_PRODUCTS_DRIFT")
    for branch in (day, month):
        need(set(branch["native"]) == {"compute", "check"}, "DAY04_MONTH43_ORIGINAL_A_B_MISSING")
        for phase, value in branch["native"].items():
            exited = checked(value["exit"])
            need(exited["phase"] == phase and zero(exited["native_exit"]) and zero(exited["supervisor_exit"]),
                 "DAY04_MONTH43_ORIGINAL_A_B_NOT_CLOSED")
    return {"events": expected_events}, day, month


def original_entries(output):
    wrapper = load(MONTHLY / "wave31/preflight.py", "_native_post907_queue",
                   "16e250920449f51cc674c009046521347c8899700cce0dfca9bc830d263ac950")
    guard = load(MONTHLY / "daily_month_next_after_wave26_board_recovery/preflight.py", "_native_post907_metadata_guard",
                 "efd0bbee5819ae3b9414bd06ab1f646908f0b76abbcd89b45d77dabbf602d403")
    original = wrapper.load_original()
    original.HERE, original.PAIR_POST = output, FINAL
    original.verify_pair = lambda snapshot: validate_prior(original, snapshot)
    guard.HERE = output
    return original, guard



def handoff(original, output):
    queue = original.baseline()
    snapshot = original.H.raw_formal()
    validate_prior(original, snapshot)
    pin, need, checked = original.pin, original.need, original.W.checked

    queue_ref, day_ref, month_ref = (pin(output / name)
                                     for name in ("QUEUE_SCAN.json", "DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json"))
    day, month = checked(day_ref), checked(month_ref)
    control = checked(month["control"])
    annual = checked(control["month"]["year_readset"])
    preview = checked(control["native_empty_plan"])
    plan = day["frozen"]
    daily_scope, monthly_scope = ("other39-daily6.05.2024", "month61.29.2019")
    need(day["scope"] == queue["daily"]["first_unposted"] == daily_scope
         and month["scope"] == control["month"]["scope"] == queue["monthly"]["unowned_in_frozen_order"][0] == monthly_scope
         and day["queue"] == month["queue"] == queue_ref and queue["daily"]["original_first_ordinal"] == 202
         and (plan["keys"], plan["samples"], plan["frame_count"]) == (59868, 72, 1233)
         and (control["month"]["keys"], control["month"]["samples"]) == (26169, 1464)
         and control["year_counts"] == {"parts": 15, "frames": 407, "native_caps": 37}
         and (month["admission"]["body_open_count"], preview["inert_child_exit"]) == (0, 78)
         and annual["frozen_B_states"] == month["frozen_B"] and plan["quote_payload_decoded"] is False
         and not (day["production_started"] or month["production_started"] or month["original_month_private_lease_holders"]),
         "Original selected scope, native metadata result, or owner drift")
    day_files = {ref["path"]: ref for ref in plan["input_refs"]}
    month_files = {ref["path"]: ref for group in ("prepared_payloads", "public_references", "B_payloads")
                   for ref in annual[group]}
    overlap = day_files.keys() & month_files.keys()
    calendar = plan["calendar"]
    need(overlap == {calendar["path"]} and day_files[calendar["path"]] == month_files[calendar["path"]] == calendar,
         "Unexpected shared input between exact pair scopes")

    fiscal_board = FISCAL_ADOPT.parent / "managed_candidate/attempt-001/controller_launch"
    cross_board = CROSS / "attempt-001"
    expected = {
        "fiscal_formal": FISCAL_ADOPT / "FINAL_READBACK.json",
        "fiscal_native_terminal": fiscal_board / "NATIVE_TERMINAL_READBACK.json",
        "fiscal_same_inode_release": fiscal_board / "SAME_INODE_RELEASE.json",
        "cross_slot": CROSS / "SLOT-attempt-001.json",
        "cross_native_parent": cross_board / "WAIT.json",
        "cross_result": cross_board / "RESULT.json",
        "cross_same_inode_release": cross_board / "SAME_INODE_RELEASE.json",
        "cross_native_terminal": cross_board / "NATIVE_TERMINAL_READBACK.json",
    }
    refs = {name: pin(path) if path.is_file() else None for name, path in expected.items()}
    if refs["cross_native_parent"]:
        parent = checked(refs["cross_native_parent"])
        need(parent["scope"] == "cross26.00.2017" and parent["segment"] == "064_072"
             and parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"]),
             "Foreign or failed Cross064 parent must be preserved")
    axis = json.loads(snapshot["raw"][original.H.L.PROGRESS])["FISCAL162_formal_axis_current"]
    fiscal_counts = [len(axis["accepted_periods"]), axis["accepted_keys"]]
    fiscal_roles = ("fiscal_formal", "fiscal_native_terminal", "fiscal_same_inode_release")
    fiscal_custody = fiscal_counts == [136, 52_692_606] and all(refs[role] for role in fiscal_roles)
    if fiscal_custody:
        final, terminal, release = (checked(refs[role]) for role in fiscal_roles)
        prior_lock = checked(checked(pin(FINAL))["same_inode_release"])
        need(final["native_readback"] == refs["fiscal_native_terminal"]
             and final["same_inode_release"] == terminal["release"] == refs["fiscal_same_inode_release"]
             and final["native_wait"] == terminal["parent_actual_wait"] == release["native_parent_wait"]
             and terminal["scope"] == final["scope"] == "fiscal162.202103.202104"
             and all(release[key] == prior_lock[key] for key in ("path", "inode", "device"))
             and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
             and release["acquired"] is release["closed"] is True,
             "Native Wave30 formal handoff no longer matches the same-inode custody")
    status = ("WAIT_FOR_ACTUAL_WAVE30_FORMAL_AND_CROSS064_TERMINAL" if not fiscal_custody else
              "WAIT_FOR_ACTUAL_CROSS064_TERMINAL" if not refs["cross_native_terminal"] else
              "ACTUAL_CONTROL_FILES_PRESENT_AWAIT_INDEPENDENT_LIVE_CUSTODY_AND_NEW_PAIR_ISSUE")
    native_codes = {name: pin(PRIOR / name) for name in (
        "native_sequence.py", "controller.py", "fiscal_gate.py", "prepare_pair.py", "release.py",
        "native.py", "month_adapter.py", "adoption_candidate/adopt.py")}
    value = {
        "status": status,
        "formal_at_observation": COUNTS | {"fiscal": fiscal_counts},
        "formal_three_books": queue["formal_three_books"],
        "prior_day04_month43_actual": pin(FINAL),
        "day": {"scope": daily_scope, "original_queue_ordinal": 202, "keys": 59868, "samples": 72,
                "frames": 1233, "planned_input_bytes": plan["planned_input_bytes"],
                "plan": day["original_version_plan"], "sample_plan": day["sample_plan"], "preflight": day_ref},
        "month": {"scope": monthly_scope, "keys": 26169, "samples": 1464, "frames": 407,
                  "licensed_encoded_bytes": month["admission"]["licensed_encoded_bytes"],
                  "frozen_B": month["frozen_B"], "original_registry": month["owner_evidence"]["native_registry_node"],
                  "native_entry": control["installed"]["entry"], "native_plan": control["native_empty_plan"],
                  "annual_gate": month["admission"]["checked_native_gate"], "preflight": month_ref},
        "next_if_formally_accepted": {"daily": [908, 54214608], "month": [666, 19173093],
                                      "delta_keys": 86037, "samples": 1536},
        "input_intersection": {"distinct_input_files": [len(day_files), len(month_files)], "only_shared_public_calendar": calendar},
        "queue_scan": queue_ref,
        "predecessor_paths": {name: str(path) for name, path in expected.items()},
        "observed_predecessor_refs": refs,
        "cross064_staged_rehearsal_only": pin(CROSS / "RELEASE.json"),
        "carry_forward_old_managed_source_for_review_only": native_codes,
        "new_pair_managed_entry_status": "EXACT_NATIVE_PLANS_VERIFIED_NEW_JOINT_WIRING_AND_SLOT_REQUIRED",
        "formal_credit": 0,
        "production_lock_opened": False,
        "production_started": False,
        "raw_price_or_factor_body_open_count": 0,
    }
    need(original.formal_pins(original.H.raw_formal()) == queue["formal_three_books"],
         "Formal snapshot changed while recording custody, rescan using a fresh label")
    print(json.dumps(value, ensure_ascii=False, indent=2))
    return 75

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly", "handoff"))
    parser.add_argument("label")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("Require -I -B with assertions enabled")
    output = HERE / args.label
    if output.resolve() != output or output.parent != HERE or not output.name.startswith("readback-"):
        raise ValueError("Use a local unused readback- label")
    if args.action == "scan":
        output.mkdir()
    original, guard = original_entries(output)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    if args.action == "handoff":
        guard.read_guard(set())
        return handoff(original, output)
    queue = original.baseline()
    if args.action == "daily":
        task = queue["daily"]["first_unposted"]
        frozen = original.S.FROZEN / task / "execution_v1/READY.json"
        plan = original.read(original.checked(original.read(frozen)["first_bucket_plan"]))
        controls = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        original.need({path.name for path in controls} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"},
                      "Only the original public calendar and qualification roster are expected")
        guard.read_guard(controls)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    raise SystemExit(main())
