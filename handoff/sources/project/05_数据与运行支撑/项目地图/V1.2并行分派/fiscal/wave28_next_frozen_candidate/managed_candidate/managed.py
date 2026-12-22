"""Use the original fiscal native supervisor for frozen 202010/11 under the exact Wave28 policy."""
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
PRECHECK_SHA = "a71b156546fa44312952a1f2859d6bcc50cc0fc2f1187a2cdc0356c39c724211"
FROZEN_SHA = "e96f5f746d93a7fd4df0e8c4bab0c177cadb82ef0d1b817ca34391d067625306"
PRIOR = HERE.parent.with_name("wave27_next_frozen_candidate")
W27_CODE = PRIOR / "managed_candidate/managed.py"
W27_SHA = "8edf5cd39974c935cba33fc6d9bf64739e901bb98afe2d2db19e5b6ef78f8620"
W27_CUSTODY_SHA = "ab341437b478cc5aa2adb80198b942060c7410b5a7c99c092af9b9413b3e35d7"
ADOPTED = PRIOR / "adoption_candidate"


def load_source(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE28_PINNED_SOURCE_DRIFT:" + str(path))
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
# These old entrypoints assume import names for siblings. Restore their temporary
# aliases once loaded so all original child phases still bind this exact owner.
def load_wave27():
    aliases = ("managed", "preflight", "custody")
    originals = {name: sys.modules.get(name) for name in aliases}
    try:
        spec = importlib.util.spec_from_file_location("_wave28_pinned_wave27_managed", W27_CODE)
        module = importlib.util.module_from_spec(spec)
        sys.modules["managed"] = module
        return load_source_into(spec, module)
    finally:
        for name, value in originals.items():
            if value is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value


def load_source_into(spec, module):
    for path, digest in ((W27_CODE, W27_SHA), (W27_CODE.with_name("custody.py"), W27_CUSTODY_SHA)):
        if sha256(path.read_bytes()).hexdigest() != digest or path.resolve() != path:
            raise ValueError("WAVE28_WAVE27_ORIGINAL_SOURCE_DRIFT:" + str(path))
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


W27 = load_wave27()
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = F.SCOPE, F.PERIODS, F.KEYS, 5832
EXPECTED = {month: row[0] for month, row in F.MONTH.items()}
BASELINE = F.BASE
PREVIOUS = F.previous.SCOPE
OWNER = "76246dd95bc3d8d73f1bf869a4a9dfc545e098a345bafeaa3682e91e1422c2fe"
CHAIN = [PREVIOUS, "cross26.00.2017.segment.016_024", "other39-daily6.02.2024 + month61.33.2018",
         "tech265.44.2012.195372", SCOPE]
ORDER_SCHEMA = "WAVE28_FISCAL_CONTROLLER_ORDER_V1"


def reuse(fn):
    def rename(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=rename(value.co_consts))
        if isinstance(value, tuple):
            return tuple(rename(item) for item in value)
        if isinstance(value, str):
            for wave in (23, 24, 25, 26, 27):
                value = value.replace(f"WAVE{wave}_", "WAVE28_").replace(f"wave{wave}_scope", "wave28_scope")
        return value

    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W27, name)
for name in W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(W27, name))
verify_month_buckets = reuse(W27.verify_month_buckets)
original_runtime = reuse(W27.original_runtime)
pinned_module = load_source
runtime = cache(reuse(W27.runtime.__wrapped__))


@cache
def original_owner():
    return pinned_module("_wave28_original_stage_owner", OLD_CODE, OLD_SHA)

sys.path.insert(0, str(HERE))
import custody


def code_pins(previous):
    return W27.code_pins(previous) | {str(path): P.pin(path) for path in (
        CODE, PRECHECK, PIN, W27_CODE, W27_CODE.with_name("custody.py"), Path(custody.__file__),
        *custody.PINNED, *custody.FISCAL_PINS)}


def live_preflight():
    ref = P.pin(PIN)
    need(ref["sha256"] == FROZEN_SHA and P.pin(PRECHECK)["sha256"] == PRECHECK_SHA, "WAVE28_ORIGINAL_PREFLIGHT_DRIFT")
    checked = subprocess.run([sys.executable, "-I", "-B", str(PRECHECK)], cwd=P.ROOT,
                             capture_output=True, text=True, timeout=180, check=False)
    need(checked.returncode == 0, "WAVE28_ORIGINAL_PREFLIGHT_REFUSED:" + checked.stderr[-1800:])
    state, baseline = json.loads(checked.stdout), bound(ref)
    names = ("status", "scope", "periods", "keys", "independent_fixed_samples", "previous_actual_formal",
             "approved_source_anchor", "license_receipts", "A_metadata", "B_metadata", "per_month", "queue",
             "formal_now", "conditional_after_acceptance", "previous_frozen_baseline")
    need(all(state[name] == baseline[name] for name in names)
         and all(state["native_preflight"][name] == baseline["native_preflight"][name] for name in ("argv", "exit", "stdout"))
         and not any(state[name] for name in ("production_started", "lock_opened", "formal_written")),
         "WAVE28_FROZEN_PREFLIGHT_ORIGINAL_RANGE_CHANGED")
    return state, ref


def prerequisites(state):
    return custody.ready(sys.modules[__name__], state, runtime()["resources"]())


def baseline_view(predecessors, guard, journal):
    fiscal, queue = predecessors["fiscal130"], predecessors["queue"]
    files = predecessors["current_bookkeeping"]["books"]
    row = queue["scheduler"]
    base = dict(fiscal_transaction_files=files, fiscal_index=files[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=row["identity"],
                original_state=row["state"], original_attempts=row["compute_attempts"],
                original_output=queue["output"], original_attempt=queue["attempt"],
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
             (49, PREVIOUS, OWNER, "pending", "compute")
         and row["compute_attempts"] == row["check_attempts"] == 0,
         "WAVE28_EXACT_OFFICIAL130_ORIGINAL_OWNER_AND_UNIQUE_PRIOR_EVENT_REQUIRED")
    base["prior_pair_formal_identity"] = prior["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
        for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def stage_value(state, ref, prior, previous):
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    anchor = bound(bound(state["approved_source_anchor"])["frozen_anchor"])
    expected, calendar = {}, {}
    for month, row in state["per_month"].items():
        oracle = row["independent"]
        need(oracle["year"] == 2020 and oracle["ready"] == state["B_metadata"]["annual_2020"] and oracle["keys"] == 2916,
             "WAVE28_ORIGINAL_2020_ORACLE_SCOPE_DRIFT")
        expected[month] = {k: oracle[k] for k in ("ready", "expected_rows", "year", "states")} | {
            "frozen_key_sha256": oracle["expected_key_sha256"], "frozen_sample_count": oracle["keys"]}
        calendar[month] = {k: row[k] for k in ("decision_at", "keys", "keys_by_bucket", "full_key_sha256")}
    need(list(expected) == PERIODS and sum(month["keys"] for month in calendar.values()) == KEYS
         and len(state["A_metadata"]["frozen_members"]) == 709, "WAVE28_EXACT_MONTHLY_B_AND_709_A_REQUIRED")
    controls = {k: anchor[k] for k in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | dict(scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
        source_preflight=ref, expected=expected, calendar=calendar, prepared_manifest=state["A_metadata"]["frozen_members"],
        metadata_inputs=state["A_metadata"]["original_manifest"], predecessors=prior, shared_lock=prior["same_inode"],
        baseline=baseline, known_official_appends=appends, implementation=P.pin(CODE), code=code_pins(previous),
        native_preflight={key: state["native_preflight"][key] for key in ("argv", "exit", "stdout")},
        readback_module=P.pin(Path(previous.ENGINE.__file__)), cold_retry=None, effects=False, formal_write=False)


def native_stage(previous):
    state, ref = live_preflight()
    return stage_value(state, ref, prerequisites(state), previous)


def preview():
    try:
        frozen, ref = live_preflight()
        prior = prerequisites(frozen)
        stage = stage_value(frozen, ref, prior, original_owner())
    except readiness.Waiting as issue:
        result, code = {"status": "WAVE28_PENDING", "reason": str(issue)}, 75
    except (AssertionError, OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as issue:
        result, code = {"status": "WAVE28_REFUSED_PRESERVE", "reason": str(issue)}, 2
    else:
        result, code = {"status": "WAVE28_READ_ONLY_PREDECESSORS_VERIFIED", "frozen": ref, "predecessors": prior,
                        "scope_keys": stage["expected_keys"], "fixed_samples": stage["expected_samples"]}, 0
    print(json.dumps(result | {"scope": SCOPE, "issued": False, "production_started": False,
                              "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
