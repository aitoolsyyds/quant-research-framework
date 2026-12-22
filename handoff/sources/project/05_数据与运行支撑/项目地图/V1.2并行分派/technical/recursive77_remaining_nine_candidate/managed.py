"""One explicitly selected PRICE77 batch, reusing the pinned original C100 supervisor."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

from inventory import BATCHES, FRESH, HERE, LOCK, census, need, raw_pin, warn_existing
import priority
from runtime_code import exact_code_reader, public_binaries

ENTRY = Path(__file__).resolve()
BASE_ENTRY = FRESH / "managed.py"
BASE_SHA = "999e3a43812fae4747c36d72c9e06e228309cf06af215133715bac7ff00feedb"
BASE_CUSTODY = FRESH / "custody.py"
CUSTODY_SHA = "16ad5c5b653432a1624d2935e5f77b4e13b9265226ce77a73266b1470f9b093a"
DEP = (HERE / "inventory.py", HERE / "priority.py", HERE / "runtime_code.py")


def module_at(path, name, sha):
    _, raw = raw_pin(path, sha)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def input_contract(batch, *, require_idle):
    old = original_custody()
    code, approved, original, rows = census()
    lock = old.stat_shape(LOCK)
    higher = priority.overall(lock)
    previous = priority.preceding_batch(batch, lock, higher)
    if require_idle and old.active_descriptors(lock):
        raise priority.Pending("WAIT_FOR_NO_CURRENT_PRODUCTION_LOCK_OPENERS")
    pair = BATCHES[batch]
    spec = original["first_candidate"]
    controls = ["original_c99_authority", "original_c100_authority", "c100_entry", "c98_batch_plan", "c96_scope_and_readplan"]
    return {"census_code": code, "approved_census": approved, "scope": {"selection": list(pair),
                 "caps_from_original": spec["caps_from_original"], "endpoint": "2020-12-31", "full_history": False},
            "buckets": [rows[k] for k in pair], "approved_sources": {key: original["references"][key] for key in controls},
            "predecessor_old_pair": previous, "priority_contract_sources": [raw_pin(path)[0] for path in DEP]}


def original_custody():
    actual = module_at(FRESH / "audit.py", "_price77_original_readonly_audit",
                       "0c660e5b513d3056344ae73ecf237c1c50370e7386ba03acdba8178c0586e83a")
    prior = sys.modules.get("audit")
    sys.modules["audit"] = actual
    try:
        return module_at(BASE_CUSTODY, "_price77_original_custody_proof", CUSTODY_SHA)
    finally:
        if prior is None:
            del sys.modules["audit"]
        else:
            sys.modules["audit"] = prior


def runtime(batch):
    need(batch in BATCHES, "PRICE77_NINE_EXACT_DECLARED_BATCH_REQUIRED")
    base = original_custody()
    custody = SimpleNamespace(**(vars(base) | {"HERE": HERE, "SELF": HERE / "priority.py", "FRESH": BATCHES[batch],
                  "Waiting": priority.Pending, "accept_input": lambda *, require_idle: input_contract(batch, require_idle=require_idle)}))
    _, raw = raw_pin(BASE_ENTRY, BASE_SHA)
    source = raw.decode()
    fixes = (
        ("import audit\nimport custody\n", ""),
        ('ATTEMPT = HERE / "fresh-001"', 'ATTEMPT = HERE / "attempts" / SELECTED_BATCH'),
        ('STAGE = HERE / "STAGING.json"', 'STAGE = HERE / "staged" / SELECTED_BATCH / "STAGING.json"'),
        ('ORDER = HERE / "CONTROLLER_ORDER.json"', 'ORDER = STAGE.with_name("CONTROLLER_ORDER.json")'),
        ('BINDING = "PRICE77_FIRST_PREPARED_PASS_28_31_V1"', 'BINDING = "PRICE77_FIXED_ENDPOINT_REMAINING_NINE_" + SELECTED_BATCH'),
        ('[*audit.PREDECESSORS, "PRICE77_RECOVERY_05_06"]', '["PRICE77_FORMAL_55", "TECH265_198060", "CROSS26_TAIL", "CROSS26_WHOLE", "FISCAL126", SELECTED_BATCH]'),
        ('    original = (audit.C100 / "buckets" / f"bucket_{k:02d}" for k in custody.FRESH)',
         '    warn_existing(HERE.parent / "recursive77_fresh_eleven_candidate/fresh-001/buckets", custody.FRESH)\n'
         '    original = (audit.C100 / "buckets" / f"bucket_{k:02d}" for k in custody.FRESH)'),
        ('    sys.addaudithook(authorized_reader(row, ATTEMPT, public_calendar, hits))',
         '    code_hits = set()\n    binaries = public_binaries()\n'
         '    sys.addaudithook(exact_code_reader(authorized_reader(row, ATTEMPT, public_calendar, hits), binaries, code_hits))'),
        ('"raw_vendor_body_opens": 0, "expected_exit": status',
         '"raw_vendor_body_opens": 0, "public_code_reads": sorted(code_hits), "expected_exit": status'),
        ('str(ENTRY), "child"', 'str(ENTRY), SELECTED_BATCH, "child"'),
        ('str(ENTRY), "run"', 'str(ENTRY), SELECTED_BATCH, "run"'),
        ('str(B_CODE), str(k)', 'str(B_CODE), SELECTED_BATCH, str(k)'),
        ('B_CODE = HERE / "fresh_review.py"', 'B_CODE = HERE / "review.py"'),
        ('caps["workers"] * caps["rss_each"]', 'len(custody.FRESH) * caps["rss_each"]'),
        ('caps["workers"] * caps["output_each"]', 'len(custody.FRESH) * caps["output_each"]'),
        ('    ATTEMPT.mkdir()\n', '    ATTEMPT.parent.mkdir(exist_ok=True)\n    ATTEMPT.mkdir()\n'),
        ('            return write(STAGE, value), 0', '            STAGE.parent.mkdir(parents=True, exist_ok=True)\n            return write(STAGE, value), 0'),
        ('PASS_PRICE77_FRESH_TWO_BUCKETS_TERMINAL', 'PASS_PRICE77_REMAINING_BATCH_ACTUAL_TERMINAL'),
    )
    for old, new in fixes:
        need(old in source, "PRICE77_PINNED_SUPERVISOR_REBIND_POINT_DRIFT:" + old)
        source = source.replace(old, new)
    namespace = {"__file__": str(ENTRY), "__name__": "_price77_remaining_batch_runtime", "SELECTED_BATCH": batch,
                 "audit": base.audit, "custody": custody, "warn_existing": warn_existing,
                 "public_binaries": public_binaries, "exact_code_reader": exact_code_reader}
    exec(compile(source, str(BASE_ENTRY), "exec"), namespace)
    return SimpleNamespace(**namespace)


def main(args):
    need(len(args) >= 2, "PRICE77_NINE_BATCH_AND_ACTION_REQUIRED")
    batch, *operation = args
    runner = runtime(batch)
    return runner.main(operation)


if __name__ == "__main__":
    try:
        value, code = main(sys.argv[1:])
        if value is not None:
            print(json.dumps(value, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "PENDING_OR_REFUSED_PRICE77_REMAINING_NINE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
