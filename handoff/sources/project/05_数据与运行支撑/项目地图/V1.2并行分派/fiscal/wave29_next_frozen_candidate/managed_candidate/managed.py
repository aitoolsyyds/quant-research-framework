"""Use the original fiscal native supervisor for frozen 202101/02 under the exact Wave28 policy."""
from collections import Counter
from functools import cache
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import CodeType, FunctionType, SimpleNamespace

sys.dont_write_bytecode = True
CODE = Path(__file__).resolve()
HERE = CODE.parent
PRECHECK, PIN = HERE.parent / "preflight.py", HERE.parent / "ACTUAL_PREFLIGHT.json"
PRECHECK_SHA = "b6a242d14aaeed5bdd0269e25afa5e3ecee4ff95114a3339ef7780d55035ba5e"
FROZEN_SHA = "b100d8a930b92f706b16b0c82a4a384f74586d99f34680691b113a0ba2dd26b5"
PRIOR = HERE.parent.with_name("wave28_next_frozen_candidate")
PRIOR_CODE = PRIOR / "managed_candidate/managed.py"
PRIOR_SHA = "a93e772c87541c6599887e798c50d134dc307e99683b9643fba0a18059430edc"
PRIOR_CUSTODY_SHA = "f0314f6f22449d6cf9cf5944bc2f0c96f4232641dc426bf47801899c3bd5aa43"


def load_source(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE29_PINNED_SOURCE_DRIFT:" + str(path))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[name]
        raise
    return module


F = load_source("_wave28_original_frozen", PRECHECK, PRECHECK_SHA)
P = F.P
def load_prior():
    names = ("managed", "preflight", "custody")
    originals = {name: sys.modules.pop(name, None) for name in names}
    paths = sys.path[:]
    try:
        load_source("_wave29_w28_custody_pin_only", PRIOR_CODE.with_name("custody.py"), PRIOR_CUSTODY_SHA)
        return load_source("_wave29_pinned_wave28_managed", PRIOR_CODE, PRIOR_SHA)
    finally:
        for name, module in originals.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        sys.path[:] = paths


prior_runtime = load_prior()
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = F.SCOPE, F.PERIODS, F.KEYS, 5832
EXPECTED = {month: row[0] for month, row in F.MONTH.items()}
BASELINE, PREVIOUS, OWNER = F.PREREQUISITE, F.PREVIOUS, F.OWNER
CHAIN = [PREVIOUS, "month61.29.2012", "cross26.00.2017.segment.032_040",
         "other39-daily6.03.2024 + month61.36.2018", SCOPE]
ORDER_SCHEMA = "WAVE29_FISCAL_CONTROLLER_ORDER_V1"


def reuse(fn):
    def rename(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=rename(value.co_consts))
        if isinstance(value, tuple):
            return tuple(rename(item) for item in value)
        if isinstance(value, str):
            for wave in (23, 24, 25, 26, 27, 28):
                value = value.replace(f"WAVE{wave}_", "WAVE29_").replace(f"wave{wave}_scope", "wave29_scope")
        return value

    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(prior_runtime, name)
for name in prior_runtime.W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(prior_runtime, name))
verify_month_buckets = reuse(prior_runtime.verify_month_buckets)
original_runtime = reuse(prior_runtime.original_runtime)
pinned_module = load_source
runtime = cache(reuse(prior_runtime.runtime.__wrapped__))


@cache
def original_owner():
    return pinned_module("_wave28_original_stage_owner", OLD_CODE, OLD_SHA)

sys.path.insert(0, str(HERE))
import custody


def code_pins(previous):
    return prior_runtime.code_pins(previous) | {str(path): P.pin(path) for path in (
        CODE, PRECHECK, PIN, PRIOR_CODE, PRIOR_CODE.with_name("custody.py"), Path(custody.__file__),
        *custody.code_paths(), HERE / "metadata.py")}


def source_contract():
    return bound({"path": str(PIN), "bytes": PIN.stat().st_size, "sha256": FROZEN_SHA})


def live_preflight():
    baseline = source_contract()
    checked = subprocess.run([sys.executable, "-I", "-B", str(HERE / "metadata.py")], cwd=P.ROOT,
                             capture_output=True, text=True, timeout=100, check=False)
    need(checked.returncode == 0, "WAVE29_ORIGINAL_METADATA_PREFLIGHT_REFUSED:" + checked.stderr[-1800:])
    state = json.loads(checked.stdout)
    names = ("queue", "license_receipts", "A_metadata", "B_metadata", "per_month")
    need(all(state[name] == baseline[name] for name in names)
         and all(state["native_preflight"][name] == baseline["native_preflight"][name] for name in ("argv", "exit", "stdout")),
         "WAVE29_FROZEN_2021_ORIGINAL_LICENSED_SCOPE_CHANGED")
    return state, P.pin(PIN)


def prerequisites():
    return custody.ready(sys.modules[__name__], runtime()["resources"]())


def baseline_view(predecessors, guard, journal):
    fiscal, queue = predecessors["fiscal132"], predecessors["queue"]
    files = predecessors["current_bookkeeping"]["books"]
    row = queue["scheduler_row"]
    base = dict(fiscal_transaction_files=files, fiscal_index=files[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=row["identity"],
                original_state=row["state"], original_attempts=row["compute_attempts"],
                original_output=queue["original_output"], original_attempt=queue["original_attempt"],
                prior_formal_receipt=fiscal["official"], prior_terminal_readback=fiscal["formal_native"],
                prior_same_lock_release=fiscal["release"])
    raw = guard.capture(base, journal)
    index, progress = json.loads(raw[guard.INDEX]), json.loads(raw[guard.PROGRESS])
    axis = progress["FISCAL162_formal_axis_current"]
    events = [event for line in raw[guard.EVENTS].splitlines() if (event := json.loads(line)).get("task_id") in (PREVIOUS, SCOPE)
              and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    prior = index["pairs"][PREVIOUS]["recovery"]
    need((len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and SCOPE not in index["pairs"]
         and set(PERIODS).isdisjoint(axis["accepted_periods"]) and len(events) == 1 and events[0]["task_id"] == PREVIOUS
         and events[0]["standalone_recovery"] == prior
         and prior["verification"] == bound(fiscal["formal_native"])["production_verification"]
         and (queue["ordinal"], queue["previous"], row["identity"], row["state"], row["phase"]) ==
             (50, PREVIOUS, OWNER, "pending", "compute")
         and row["compute_attempts"] == row["check_attempts"] == 0,
         "WAVE29_EXACT_OFFICIAL132_ORIGINAL_OWNER_AND_UNIQUE_PRIOR_EVENT_REQUIRED")
    base["prior_pair_formal_identity"] = prior["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
        for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def stage_value(state, ref, prior, previous):
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    anchor = bound(bound(bound({"path": str(F.PRIOR_PIN), "bytes": F.PRIOR_PIN.stat().st_size,
                                  "sha256": F.PRIOR_SHA})["approved_source_anchor"])["frozen_anchor"])
    expected, calendar = {}, {}
    for month, row in state["per_month"].items():
        need(row["exact_versioned_2021_ready"] == state["B_metadata"]["annual_2021"] and row["sample_axes"] == [18, 162],
             "WAVE29_ORIGINAL_2021_ORACLE_SCOPE_DRIFT")
        expected[month] = {"ready": row["exact_versioned_2021_ready"], "expected_rows": row["expected_rows_source_pin"],
                           "year": 2021, "states": row["states"],
                           "frozen_key_sha256": row["expected_fixed_key_sha256"], "frozen_sample_count": 2916}
        calendar[month] = {k: row[k] for k in ("keys", "keys_by_bucket", "full_key_sha256")} | {
            "decision_at": row["modeled_cutoff"]}
    need(list(expected) == PERIODS and sum(row["keys"] for row in calendar.values()) == KEYS
         and len(state["A_metadata"]["frozen_members"]) == 709, "WAVE29_EXACT_MONTHLY_B_AND_709_A_REQUIRED")
    controls = {k: anchor[k] for k in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | dict(scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
        source_preflight=ref, expected=expected, calendar=calendar, prepared_manifest=state["A_metadata"]["frozen_members"],
        metadata_inputs=state["A_metadata"]["original_manifest"], predecessors=prior, shared_lock=prior["same_inode"],
        baseline=baseline, known_official_appends=appends, implementation=P.pin(CODE), code=code_pins(previous),
        native_preflight={key: state["native_preflight"][key] for key in ("argv", "exit", "stdout")},
        readback_module=P.pin(Path(previous.ENGINE.__file__)), cold_retry=None, effects=False, formal_write=False)


def native_stage(previous):
    prior = prerequisites()
    state, ref = live_preflight()
    return stage_value(state, ref, prior, previous)


def preview():
    try:
        prior = prerequisites()
        frozen, ref = live_preflight()
        stage = stage_value(frozen, ref, prior, original_owner())
    except readiness.Waiting as issue:
        result, code = {"status": "WAVE29_PENDING", "reason": str(issue)}, 75
    except (AssertionError, OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as issue:
        result, code = {"status": "WAVE29_REFUSED_PRESERVE", "reason": str(issue)}, 2
    else:
        result, code = {"status": "WAVE29_READ_ONLY_PREDECESSORS_VERIFIED", "frozen": ref, "predecessors": prior,
                        "scope_keys": stage["expected_keys"], "fixed_samples": stage["expected_samples"]}, 0
    print(json.dumps(result | {"scope": SCOPE, "formal_scope_keys": KEYS, "bound_oracle_year": 2021,
                              "production_predecessor_order": CHAIN[:-1], "issued": False, "production_started": False,
                              "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
