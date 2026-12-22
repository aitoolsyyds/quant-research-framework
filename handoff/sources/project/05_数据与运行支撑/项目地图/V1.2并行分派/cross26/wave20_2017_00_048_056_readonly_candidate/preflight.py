"""Verify Cross26's current formal axis and the next original 2017/00 segment without opening its production lock."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from types import FunctionType


HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("wave19_2017_00_032_040_after_month29_candidate")
SOURCE_SHA = "a3b33ee9a7332dc78949baf759168668105b8da631d9824c83f29b3bc1b806f7"
TERMINAL_SHA = "807380b91f1e09490b17657f29b08f6c8ad0cf9b66f62599d0048b1369cf0cd7"


def load_exact(path, expected, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != expected:
        raise ValueError("ORIGINAL_READONLY_SOURCE_PIN_CHANGED:" + str(path))
    spec = spec_from_file_location(name, path)
    mod = module_from_spec(spec)
    sys.modules[name] = mod
    exec(compile(raw, str(path), "exec"), vars(mod))
    return mod


P = load_exact(PRIOR / "preflight.py", SOURCE_SHA, "_cross_readonly_w19_preflight")
O = P.O
OWNER_PATTERN = "cross26_2017_00_offsets{part}_run_001"
OWNER_ROOT = O.FACTOR / "V1.2全量验收"
GOAL = O.LANES.parent / "V1.2全流程Goal.md"


def fence():
    O.need(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1, "EXACT_ISOLATED_READONLY")
    sys.addaudithook(O.audit)


def formal_books(lock):
    files = P.P.BOOKS
    pins = {name: O.pin(path) for name, path in files.items()}
    progress = O.exact(pins["progress"])
    events = [json.loads(line) for line in files["events"].read_bytes().splitlines()]
    fiscal = O.exact(pins["fiscal_index"])
    formal = O.formal_sequence(progress, events, lock)
    axis = progress[O.AXIS]
    ledger = [event for event in events if event.get("event") == O.EVENT]
    O.need(len(fiscal["pairs"]) > 0 and "202012" in fiscal["baseline_periods"]
           and not any(r["task_id"] == O.SCOPE for r in ledger), "FORMAL_FISCAL_OR_CROSS_SCOPE_CHANGED")
    return files, pins, {"verified_ledger_count": len(ledger), "latest_formal_row": ledger[-1],
                         "readback": formal, "keys_confirmed_held": axis["states"]["HELD"],
                         "formal_bucket_years": [axis["accepted_bucket_years"], axis["planned_bucket_years"]],
                         "formal_structure_keys": [axis["accepted_keys"], axis["planned_keys"]],
                         "prespecified_state_samples": axis["prespecified_state_cases"],
                         "finite_arithmetic_samples": axis["finite_arithmetic_sample_cases"],
                         "full_reference_pool_confirmed": axis["full_reference_pool_confirmed"],
                         "2017_00_formally_adopted": O.SCOPE in axis["accepted_scopes"],
                         "fiscal_axis_at_observation": {"accepted_months": len(progress["FISCAL162_formal_axis_current"]["accepted_periods"]),
                                                        "accepted_keys": progress["FISCAL162_formal_axis_current"]["accepted_keys"],
                                                        "index_completed_pairs": len(fiscal["pairs"]) }}


def frozen():
    queue_pin, release = O.pin(O.YEAR_QUEUE), O.pin(O.SOURCE / "RELEASE.json")
    O.need(queue_pin["sha256"] == O.QUEUE_SHA and release["sha256"] == O.ROOT_RELEASE_SHA, "ORIGINAL_2017_QUEUE_DIFFERS")
    queue = O.exact(queue_pin)
    O.need(queue["scope"] == O.SCOPE and queue["formal_credit"] == 0
           and queue["validated_prefix_groups"] == [] and queue["original_failed_prefix_reused"] is False,
           "WRONG_FROZEN_SCOPE_OR_PREFIX_AUTHORITY")
    sys.path.insert(0, str(O.V6))
    bridge = O.load(O.SOURCE / "bridge.py", "_original_cross26_2017_bridge")
    bridge.verify()
    import execution
    import pair_validation
    import receipts

    jobs = queue["jobs"]
    plans = [O.exact(job["plan"]) for job in jobs]
    request, gold, authority = O.original_inputs(bridge, execution, queue, plans)
    grid = O.frozen_counts(pair_validation, queue, plans, request, gold)
    O.need([item["offsets"] for item in grid] == [[i, i+8] for i in range(0, 251, 16)], "FROZEN_QUEUE_ORDER_CHANGED")
    return queue, queue_pin, release, plans, grid, authority, receipts, request["caps"]


def terminal_chain(lock, plans, grid):
    old = P.former_segments(lock, plans)
    proof_path = HERE / "ORIGINAL_CROSS032_040_TERMINAL.json"
    proof = O.read(proof_path)
    native = O.exact(proof["terminal"])
    released = O.exact(proof["same_inode_release"])
    O.need(O.pin(PRIOR/"terminal_readback.py")["sha256"] == TERMINAL_SHA
           and (HERE/"ORIGINAL_CROSS032_040_TERMINAL.exit").read_text().strip() == "0"
           and (HERE/"ORIGINAL_CROSS032_040_TERMINAL.stderr").stat().st_size == 0
           and proof["status"] == "CROSS032_040_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
           and native["segment"] == "032_040" and native["full_bucket_year"] is False
           and proof["formal_bucket_credit"] == 0
           and (proof["structure_keys"], proof["fixed_HELD_samples"]) == (grid[2]["keys"], grid[2]["fixed_HELD_samples"])
           and O.closure(released, lock), "THIRD_SEGMENT_ACTUAL_ORIGINAL_TERMINAL_REQUIRED")
    old["first"]["acceptance"].pop("books", None)
    return {"000_008": old["first"], "016_024": old["second"],
            "032_040": {"original_terminal": proof["terminal"], "actual_AB": proof["actual_original_AB"],
                        "same_inode_release": proof["same_inode_release"], "closed_at": released["closed_at"],
                        "readonly_replay_receipt": O.pin(proof_path)}}


def main():
    fence()
    beginning = datetime.now(timezone.utc).isoformat()
    lock = O.same_inode()
    files, pins, formal = formal_books(lock)
    queue, queue_pin, release, plans, grid, authority, receipts, caps = frozen()
    former = terminal_chain(lock, plans, grid)
    prefix = [row["id"] for row in grid[:len(former)]]
    O.need(list(former) == prefix, "ACTUAL_TERMINALS_ARE_NOT_FROZEN_PREFIX")
    nxt = grid[len(former)]
    O.need(nxt["id"] == "048_056" and nxt["keys"] == 16224 and nxt["fixed_HELD_samples"] == 15,
           "NEXT_ARCHIVED_SEGMENT_CHANGED_RECONCILE")
    job = queue["jobs"][len(former)]
    output_dir = OWNER_ROOT / OWNER_PATTERN.format(part=nxt["id"])
    found = sorted(str(path) for root in (OWNER_ROOT, O.GOAL, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
                   for path in root.glob("*2017*00*048*056*") if path.is_dir())
    manifest_names = sorted(path.name for path in Path(job["directory"]).iterdir())
    O.need(manifest_names == ["PLAN.json", "PLAN_REF.json"], "PRESERVE_UNEXPECTED_ORIGINAL_PLAN_OUTPUT")
    holders = P.P.observe(lock)
    active_journal = O.ACTIVE_JOURNAL.exists()
    free = shutil.disk_usage(OWNER_ROOT).free
    O.need(lock == O.same_inode() and pins == {k: O.pin(path) for k, path in files.items()},
           "CONCURRENT_FORMAL_BASELINE_OR_INODE_CHANGED_RETRY_READONLY")
    template = FunctionType(O.native_template.__code__, O.native_template.__globals__ | {"FUTURE_OWNER": output_dir})
    native = template(receipts, queue | {"jobs":[job]}, plans[len(former)])
    boundary = bytearray()
    lines = GOAL.read_bytes().splitlines()
    for line in lines:
        if line.startswith("## 当前制作顺序".encode()):
            boundary.extend(line+b"\n")
        elif boundary:
            if line.startswith(b"## "):
                break
            boundary.extend(line+b"\n")
    O.need("现阶段不签发新的全量历史跑批" in boundary.decode(), "CURRENT_PHASE_ORDER_REQUIRES_READBACK")
    return {"status": "FROZEN_CROSS048_056_PREFLIGHT_PASSED_ONLY",
            "observed_from": beginning, "observed_through": datetime.now(timezone.utc).isoformat(),
            "formal_books": pins, "cross26_axis": formal, "original_queue": queue_pin, "original_release": release,
            "original_frozen_input_authority": authority, "next_original_plan": job["plan"], "next": nxt,
            "original_held_keys": plans[len(former)]["prespecified_sample_keys"],
            "exact_original_native_reference_only": native, "partial_verified_segments": former,
            "partial_verified_keys": sum(row["keys"] for row in grid[:len(former)]),
            "partial_fixed_HELD_samples": sum(row["fixed_HELD_samples"] for row in grid[:len(former)]),
            "remaining_segments": grid[len(former):],
            "year_total": {"sessions": 251, "keys": 247442, "fixed_HELD_samples": 312,
                           "formal_credit_added": 0, "strict_PIT": False, "finite_arithmetic_samples": 0},
            "lock": {**lock, "queried_by": "lsof descriptor observation", "observed_descriptor_owner_pids": holders,
                     "lock_opened": False, "reenquire_before_any_future_dispatch": True},
            "possible_exact_owner_existing": found, "future_owner_exists": output_dir.exists(),
            "resource_metadata": {"disk_free_bytes": free, "original_minimum_free_bytes": caps["disk_floor"] + caps["output_bytes"],
                                  "active_formal_transaction_observed": active_journal},
            "phase": {"current_instruction": O.pin(GOAL), "production_signing_authorized_by_this_read": False},
            "started_production": False, "wrote_formal_books": False}


if __name__ == "__main__":
    try:
        print(json.dumps(main(), ensure_ascii=False, indent=2))
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        print(json.dumps({"status":"READONLY_PREFLIGHT_REFUSED", "reason":str(error)}, ensure_ascii=False))
        raise SystemExit(2)
