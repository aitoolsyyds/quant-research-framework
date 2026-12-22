"""Validate the archived Cross26 064_072 inputs without the live lock, books or output owner."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("wave20_2017_00_048_056_readonly_candidate")
PRIOR_PREFLIGHT = "66753f642f41ff6d2c8d80d9746d0b46d0bca688d122c61cff9ced6941e38b99"
PRIOR_RELEASE = "a54a52a5e05316f734e90f09392fdf202bafcd3bb448aa2e1ba50cf462e8d29c"
PLAN_SHA = "d494fd622e4c495c35edc6b8a0d5c9aaf12aab33345cd89f3783c57b0f04205f"
SEGMENT, PREVIOUS = "064_072", "048_056"
WAIT = "WAIT_ACTUAL_CROSS048_056_PARENT_A_B_AND_SAME_INODE_RELEASE"
BOARD = PRIOR / "attempt-001"


def load():
    path = PRIOR / "preflight.py"
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != PRIOR_PREFLIGHT:
        raise ValueError("WAVE21_FROZEN_READONLY_SOURCE_DRIFT")
    spec = spec_from_file_location("_wave21_reused_frozen_plans", path)
    mod = module_from_spec(spec)
    sys.modules[spec.name] = mod
    exec(compile(raw, str(path), "exec"), vars(mod))
    return mod


R = load()
O = R.O
need, pin, exact, at_path, zero = O.need, O.pin, O.exact, O.at_path, O.zero


def fence(event, args):
    if event == "subprocess.Popen":
        raise PermissionError("WAVE21_NO_SUBPROCESS")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        need(not path.is_relative_to(O.CONTROL) and not path.is_relative_to(R.OWNER_ROOT),
             "WAVE21_NO_LIVE_BOOK_OR_PRODUCTION_OWNER_OPEN")
    O.audit(event, args)


def sealed_prior():
    ref = pin(PRIOR / "MANAGED_RELEASE.json")
    need(ref["sha256"] == PRIOR_RELEASE, "WAVE21_ORIGINAL_048_SEAL_CHANGED")
    release = exact(ref)
    need(release["scope"] == O.SCOPE and release["segment"] == PREVIOUS and release["formal_credit"] == 0
         and release["files"]["terminal_readback.py"] == pin(PRIOR / "terminal_readback.py")
         and release["files"]["managed.py"] == pin(PRIOR / "managed.py"), "WAVE21_WRONG_048_NATIVE_SOURCE")
    base = at_path(release["files"]["ACTUAL_PREFLIGHT.json"], PRIOR / "ACTUAL_PREFLIGHT.json")
    return ref, release, base


def capsule_window(request, capsule, selected_dates):
    calendar = exact(request["input"]["calendar"])["calendar"]
    dates = [row["period_id"] for row in calendar]
    need(dates == sorted(set(dates)) and len(dates) == capsule["shape"][1]
         and len(capsule["native_columns"]) == capsule["shape"][0], "WAVE21_EXACT_ORIGINAL_CALENDAR_AXIS_REQUIRED")
    slots = {source["source_id"]: source["full_slots"] for source in request["sources"]}
    warmup = max(slots.values())
    first, last = dates.index(selected_dates[0]), dates.index(selected_dates[-1])
    need(warmup == 251 and first + 1 >= warmup and dates[first:last + 1] == selected_dates,
         "WAVE21_CONTIGUOUS_EXCHANGE_DATES_AND_DECLARED_WARMUP_REQUIRED")
    return {"prepared_first": dates[0], "prepared_last": dates[-1], "prepared_sessions": len(dates),
            "prepared_shape": capsule["shape"], "full_slots_by_source": slots,
            "max_declared_slots_including_endpoint": warmup,
            "earliest_declared_window_at_first_endpoint": dates[first - warmup + 1],
            "earliest_declared_window_at_last_endpoint": dates[last - warmup + 1],
            "selected_first_schedule": calendar[first], "selected_last_schedule": calendar[last],
            "declared_clock_only": True}


def manifest():
    prior_release_ref, prior_release, prior = sealed_prior()
    queue, queue_ref, release_ref, plans, grid, authority, receipts, caps = R.frozen()
    actual_ids = [row["id"] for row in grid]
    index = actual_ids.index(PREVIOUS) + 1
    prefix, target, original = grid[:index], grid[index], plans[index]
    row = queue["jobs"][index]
    need(queue_ref == prior["original_queue"] and release_ref == prior["original_release"]
         and authority == prior["original_frozen_input_authority"] and grid[3:] == prior["remaining_segments"]
         and actual_ids[:5] == ["000_008", "016_024", "032_040", PREVIOUS, SEGMENT]
         and "056_064" not in actual_ids and row["plan"]["sha256"] == PLAN_SHA
         and (target["offsets"], target["dates"], target["keys"], target["fixed_HELD_samples"]) == ([64, 72], 16, 15808, 15),
         "WAVE21_EXACT_ARCHIVED_NEXT_QUEUE_MEMBER_CHANGED")
    dates = original["selected_endpoint_dates"]
    samples = list(map(tuple, original["prespecified_sample_keys"]))
    sample_set = set(samples)
    prior_dates = {day for plan in plans[:index] for day in plan["selected_endpoint_dates"]}
    prior_samples = {tuple(key) for plan in plans[:index] for key in plan["prespecified_sample_keys"]}
    need(not prior_dates.intersection(dates) and not prior_samples.intersection(sample_set) and len(sample_set) == 15,
         "WAVE21_FROZEN_END_POINT_OR_FIXED_SAMPLE_OVERLAP")
    request = exact(queue["request"])
    gold = exact(queue["gold"])
    capsule = exact(original["shared_manifest"])
    binding_path = Path(queue["request"]["path"]).with_name("INPUT_BINDING.json")
    binding_ref = pin(binding_path)
    binding = exact(binding_ref)
    readset = binding["readset"]
    parts = [part for bucket in readset for part in bucket["parts"]]
    ledger = {ref["path"]: ref for ref in capsule["read_ledger"]}
    need(len(readset) == 64 and len(parts) == len(ledger) == 731
         and all(ledger[ref["path"]] == ref for ref in parts) and authority["raw_price_body_opens"] == 0
         and authority["prepared_carrier_body_opens"] == 0, "WAVE21_SOURCE_ACCESS_OR_APPROVED_READSET_CHANGED")
    selected = {tuple(item["key"]): item for item in gold["values"] if tuple(item["key"]) in sample_set}
    need(len(selected) == 15 and all(item["state"] == "HELD" and item["raw"] is None and item["exact"] is None
                                     for item in selected.values()), "WAVE21_ONLY_ORIGINAL_FIXED_HELD_WITNESSES")
    plan_ref = Path(row["directory"]) / "PLAN_REF.json"
    plan_ref_pin = pin(plan_ref)
    need(exact(plan_ref_pin) == row["plan"] and original["execution_invocation"]["plan_ref_file"] == str(plan_ref),
         "WAVE21_ARCHIVE_A_PLAN_REF_NOT_EXACT")
    target_owner = R.OWNER_ROOT / R.OWNER_PATTERN.format(part=SEGMENT)
    template = FunctionType(O.native_template.__code__, O.native_template.__globals__ | {"FUTURE_OWNER": target_owner})
    original_template = template(receipts, queue | {"jobs": [row]}, original)
    return {"status": "STATIC_064_072_ORIGINAL_INPUT_MANIFEST_VERIFIED",
            "scope": O.SCOPE, "segment": SEGMENT, "original_queue": queue_ref, "original_release": release_ref,
            "ordinal_in_original_year_queue": index + 1, "previous": PREVIOUS, "original_plan": row["plan"],
            "original_plan_ref": plan_ref_pin, "next_after_this": grid[index + 1]["id"],
            "selected": target | {"exact_dates": dates, "date_blocks": {"64": dates[:8], "72": dates[8:]}},
            "fixed_state_samples": [selected[key] for key in samples],
            "prior_frozen_windows": prefix, "prior_date_overlap": 0, "prior_fixed_sample_overlap": 0,
            "earlier_completed_segments_in_048_seal": {k: prior[k] for k in ("partial_verified_keys", "partial_fixed_HELD_samples")},
            "original_full_year_contract": prior["year_total"], "frozen_input_authority": authority,
            "input_request": queue["request"], "original_readset_binding": binding_ref,
            "licensed_source_part_metadata": readset, "licensed_source_bytes_declared_total": sum(ref["bytes"] for ref in parts),
            "prepared_carrier_file_metadata": capsule["files"], "frozen_control_refs": original["source_pins"],
            "window": capsule_window(request, capsule, dates), "original_caps": caps,
            "original_supervisor_source_template": prior_release["files"]["managed.py"],
            "original_048_terminal_reader": prior_release["files"]["terminal_readback.py"],
            "original_048_release": prior_release_ref, "original_A_B_rebound_reference_only": original_template,
            "prospective_output_owner_state": "NOT_INSPECTED", "historical_strict_PIT": False,
            "formal_credit": 0, "production_lock_opened": False, "production_started": False}


def previous_observation(base):
    paths = {name: BOARD / filename for name, filename in {
        "launch": "LAUNCH.json", "native_parent_wait": "WAIT.json", "result": "RESULT.json",
        "same_inode_release": "SAME_INODE_RELEASE.json", "native_terminal": "NATIVE_TERMINAL_READBACK.json",
    }.items()}
    refs = {key: pin(path) if path.is_file() else None for key, path in paths.items()}
    parent_ref = refs["native_parent_wait"]
    if parent_ref:
        parent = at_path(parent_ref, paths["native_parent_wait"])
        need(parent["scope"] == O.SCOPE and parent["segment"] == PREVIOUS and parent["source"] == "ACTUAL_PARENT_WAIT",
             "WAVE21_FOREIGN_048_ACTUAL_PARENT")
        if not zero(parent["native_exit"]):
            return {"status": "HOLD_048_056_ACTUAL_NONZERO_PRESERVE", "native_parent_exit": parent["native_exit"],
                    "receipts": refs}, 2
    if not all(refs.values()):
        return {"status": WAIT, "receipts": refs,
                "missing_actual_control_receipts": [key for key, ref in refs.items() if not ref],
                "expected_control_paths": {key: str(path) for key, path in paths.items()}}, 75

    terminal = at_path(refs["native_terminal"], paths["native_terminal"])
    release = at_path(refs["same_inode_release"], paths["same_inode_release"])
    launch = at_path(refs["launch"], paths["launch"])
    result = at_path(refs["result"], paths["result"])
    frozen_inode = {key: base["lock"][key] for key in ("path", "device", "inode")}
    need(all(doc["scope"] == O.SCOPE and doc["segment"] == PREVIOUS for doc in (terminal, release, launch, result))
         and terminal["status"] == "ACTUAL_CROSS26_2017_00_048_056_PARENT_AND_AB_SAME_INODE_CLOSED"
         and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["full_bucket_year"], terminal["formal_credit"]) ==
         (16224, 15, False, 0) and O.closure(release, frozen_inode)
         and release["parent_wait"] == terminal["native_wait"] == parent_ref
         and result["native_phases"] == terminal["native_phases"]
         and release["completion"] == terminal["completion"] == result["completion"]
         and release["result"] == terminal["result"] == refs["result"]
         and terminal["same_inode_release"] == refs["same_inode_release"]
         and parent["launch"] == refs["launch"] and parent["pid"] == launch["pid"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and result["descriptor_closed"] is True,
         "WAVE21_048_TERMINAL_OR_SAME_INODE_CUSTODY_MISMATCH")
    for role in ("compute", "check"):
        phase = BOARD / "native" / f"{O.SCOPE}.segment.{PREVIOUS}"
        began = at_path(terminal["native_phases"][role + "_launch"], phase / f"{role}.launch.json")
        ended = at_path(terminal["native_phases"][role + "_exit"], phase / f"{role}.exit.json")
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and zero(ended["native_exit"])
             and ended["pid"] == began["pid"] and ended["identity"] == began["identity"], "WAVE21_048_PHASE_EXIT_MISMATCH")
    O.timestamps(launch["at"], parent["at"], release["acquired_at"], release["closed_at"])
    return {"status": "048_CONTROL_RECEIPTS_VERIFIED_AWAIT_COORDINATOR_INDEPENDENT_READBACK",
            "receipts": refs, "production_owner_opened": False,
            "coordinator_terminal_reader": str(PRIOR / "terminal_readback.py")}, 75


def wire(value):
    return json.dumps(value, ensure_ascii=False, indent=2) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", action="store_true", help="Emit only the static input manifest.")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE21_ISOLATED_READ_ONLY_REQUIRED")
    sys.addaudithook(fence)
    data = manifest()
    if args.manifest:
        print(wire(data), end="")
        return 0
    _, _, base = sealed_prior()
    predecessor, code = previous_observation(base)
    report = {"status": predecessor["status"], "observed_at": datetime.now(timezone.utc).isoformat(),
              "scope": O.SCOPE, "segment": SEGMENT, "prior_segment": PREVIOUS,
              "input_manifest_sha256": sha256(wire(data).encode()).hexdigest(),
              "original_plan": data["original_plan"], "selected": data["selected"],
              "window": data["window"], "predecessor": predecessor,
              "live_lock_read_or_opened": False, "production_owner_inspected": False,
              "formal_books_read_or_written": False, "raw_price_or_prepared_body_opens": 0,
              "signed_or_dispatched": False, "formal_credit": 0}
    print(wire(report), end="")
    return code


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        print(wire({"status": "READONLY_REFUSED_PRESERVE", "reason": str(error), "formal_credit": 0}), end="")
        raise SystemExit(2)
