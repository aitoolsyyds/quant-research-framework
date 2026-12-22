"""Bind the pinned original fiscal supervisor to the frozen Wave27 scope."""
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
PRECHECK = HERE.parent / "preflight.py"
PIN = HERE.parent / "ACTUAL_PREFLIGHT.json"
PRECHECK_SHA = "45333d5c20f43f79ac24151ce3f68ba8c9244b26de1bcb2ee0f99fbe22b69c91"
FROZEN_SHA = "3ac6ed81f00706dbe9c3d55a4a1568aca1c06f67f6923d0b649c15ad96fd1405"
W26_CODE = HERE.parent.with_name("wave26_next_frozen_candidate") / "managed.py"
W26_SHA = "67a5cfbed8760e4830d94270fa1748a7f4564be2561b22401401cb861e1fa325"
W26_CUSTODY_SHA = "247e4b2358fe97cdb571c362349acd94cb4f3161cc5da431076ad14a61cbf14b"


def load_source(name, path, digest=None):
    if path.resolve() != path or (digest is not None and sha256(path.read_bytes()).hexdigest() != digest):
        raise ValueError("WAVE27_PINNED_ORIGINAL_SOURCE_DRIFT:" + str(path))
    spec = importlib.util.spec_from_file_location(name, path)
    source = importlib.util.module_from_spec(spec)
    sys.modules[name] = source
    try:
        spec.loader.exec_module(source)
    except BaseException:
        del sys.modules[name]
        raise
    return source


F = load_source("_wave27_frozen_original_preflight", PRECHECK, PRECHECK_SHA)
P = F.P


def load_wave26():
    aliases = ("preflight", "custody")
    saved = {name: sys.modules.get(name) for name in aliases}
    try:
        sys.modules["preflight"] = F.W
        load_source("custody", W26_CODE.with_name("custody.py"), W26_CUSTODY_SHA)
        return load_source("_wave27_pinned_wave26_managed", W26_CODE, W26_SHA)
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


W26 = load_wave26()
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = F.SCOPE, F.PERIODS, F.KEYS, F.SAMPLES
EXPECTED = {period: row[0] for period, row in F.MONTH.items()}
BASELINE = F.BASE
CHAIN = [F.PREREQUISITE, "other39-daily6.01.2024 + month61.31.2018",
         "cross26.00.2017.segment.000_008", "tech265.8.2010.188808 + tech265.44.2011.198252", SCOPE]
ORDER_SCHEMA = "WAVE27_FISCAL_CONTROLLER_ORDER_V1"


def reuse(fn, namespace=None):
    def rename(value):
        if isinstance(value, str):
            for wave in (23, 24, 25, 26):
                value = value.replace(f"WAVE{wave}_", "WAVE27_").replace(f"wave{wave}_scope", "wave27_scope")
        if isinstance(value, CodeType):
            return value.replace(co_consts=tuple(rename(item) for item in value.co_consts))
        return value

    target = globals() if namespace is None else namespace
    clone = FunctionType(rename(fn.__code__), target, fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W26, name)
for name in W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(W26, name))
verify_month_buckets = reuse(W26.verify_month_buckets)
original_runtime = reuse(W26.original_runtime)
pinned_module = load_source
runtime = cache(reuse(W26.runtime.__wrapped__))


def code_pins(previous):
    return W26.W25.code_pins(previous) | {str(path): P.pin(path) for path in (
        CODE, PRECHECK, PIN, W26_CODE, W26_CODE.with_name("custody.py"),
        Path(custody.__file__), custody.CROSS_MODULE)}


def live_preflight():
    ref = P.pin(PIN)
    need(ref["sha256"] == FROZEN_SHA and P.pin(PRECHECK)["sha256"] == PRECHECK_SHA,
         "WAVE27_READ_ONLY_RELEASE_DRIFT")
    cmd = [sys.executable, "-B", str(PRECHECK)]
    actual = subprocess.run(cmd, cwd=P.ROOT, capture_output=True, text=True, timeout=180, check=False)
    need(actual.returncode == 0, "WAVE27_ORIGINAL_PREFLIGHT_REFUSED:" + actual.stderr[-1800:])
    state, frozen = json.loads(actual.stdout), bound(ref)
    exact = ("status", "scope", "periods", "keys", "fixed_samples", "license_receipts", "A_metadata", "B_metadata",
             "per_month", "queue", "history", "older_licensed_anchor", "wave26_frozen_baseline")
    need(all(state[k] == frozen[k] for k in exact) and state["scope"] == SCOPE
         and all(state["native_preflight"][k] == frozen["native_preflight"][k] for k in ("argv", "exit", "stdout"))
         and not any(state[k] for k in ("production_started", "production_lock_opened", "formal_written")),
         "WAVE27_FROZEN_SCOPE_OR_APPROVED_INPUT_READSET_DRIFT")
    return state, ref


def baseline_view(predecessors, guard, journal):
    fiscal = predecessors["fiscal128"]
    files, queue = predecessors["current_bookkeeping"]["books"], predecessors["queue"]
    formal = bound(fiscal["official"])
    row = queue["scheduler_row"]
    base = dict(fiscal_transaction_files=files, fiscal_index=files[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=row["identity"],
                original_state=row["state"], original_attempts=row["compute_attempts"],
                original_output=queue["original_output"], original_attempt=queue["original_attempt"],
                prior_formal_receipt=fiscal["official"], prior_terminal_readback=formal["actual_native_terminal"],
                prior_same_lock_release=fiscal["release"])
    raw = guard.capture(base, journal)
    index, progress = json.loads(raw[guard.INDEX]), json.loads(raw[guard.PROGRESS])
    axis = progress["FISCAL162_formal_axis_current"]
    events = [event for line in raw[guard.EVENTS].splitlines() if (event := json.loads(line)).get("task_id") == F.PREREQUISITE
              and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    need(formal["status"] == "PASS_FISCAL_202006_202007_OFFICIAL" and formal["scope"] == F.PREREQUISITE
         and (formal["official_months"], formal["official_keys"]) == BASELINE
         and formal["formal_index"] == files[guard.INDEX]
         and (len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and SCOPE not in index["pairs"]
         and set(PERIODS).isdisjoint(axis["accepted_periods"]) and len(events) == 1
         and row["identity"] == F.OWNER and row["state"] == "pending" and row["phase"] == "compute"
         and row["compute_attempts"] == row["check_attempts"] == 0,
         "WAVE27_EXACT_OFFICIAL128_AND_ORIGINAL_202008_09_QUEUE_REQUIRED")
    prior = index["pairs"][F.PREREQUISITE]["recovery"]
    need(events[0]["standalone_recovery"] == prior and
         prior["verification"] == bound(formal["actual_native_terminal"])["production_verification"],
         "WAVE27_WAVE26_UNIQUE_OFFICIAL_EVENT_OR_NATIVE_VERIFICATION_DRIFT")
    base["prior_pair_formal_identity"] = prior["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
        for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def prerequisites(state):
    return custody.ready(state, runtime()["resources"]())


def native_stage(previous):
    state, ref = live_preflight()
    prior = prerequisites(state)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    anchor = bound(bound(state["older_licensed_anchor"])["frozen_anchor"])
    expected, calendar = {}, {}
    for month, row in state["per_month"].items():
        oracle = row["independent"]
        need(oracle["year"] == 2020 and oracle["ready"] == state["B_metadata"]["annual_2020"] and oracle["keys"] == 2916,
             "WAVE27_ORIGINAL_2020_ORACLE_SCOPE_DRIFT")
        expected[month] = {k: oracle[k] for k in ("ready", "expected_rows", "year", "states")} | {
            "frozen_key_sha256": oracle["expected_key_sha256"], "frozen_sample_count": oracle["keys"]}
        calendar[month] = {k: row[k] for k in ("decision_at", "keys", "keys_by_bucket", "full_key_sha256")}
    need(list(expected) == PERIODS and expected[PERIODS[0]]["expected_rows"] != expected[PERIODS[1]]["expected_rows"]
         and len(state["A_metadata"]["frozen_members"]) == 709, "WAVE27_EXACT_MONTHLY_B_AND_709_A_REQUIRED")
    controls = {k: anchor[k] for k in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | dict(scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
        source_preflight=ref, expected=expected, calendar=calendar, prepared_manifest=state["A_metadata"]["frozen_members"],
        metadata_inputs=state["A_metadata"]["original_manifest"], predecessors=prior, shared_lock=prior["same_inode"],
        baseline=baseline, known_official_appends=appends, implementation=P.pin(CODE), code=code_pins(previous),
        native_preflight={key: state["native_preflight"][key] for key in ("argv", "exit", "stdout")},
        readback_module=P.pin(Path(previous.ENGINE.__file__)), cold_retry=None, effects=False, formal_write=False)


def preview():
    try:
        state, ref = live_preflight()
        prior = prerequisites(state)
    except readiness.Waiting as issue:
        code, result = 75, {"status": "WAVE27_PENDING", "reason": str(issue)}
    except (AssertionError, KeyError, OSError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as issue:
        code, result = 2, {"status": "WAVE27_EXACT_PREDECESSOR_REFUSED_PRESERVE", "reason": str(issue)}
    else:
        code, result = 0, {"status": "WAVE27_READ_ONLY_PREDECESSORS_VERIFIED", "predecessors": prior, "frozen": ref}
    print(json.dumps(result | {"scope": SCOPE, "issued": False, "production_started": False,
                              "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.modules["managed"] = sys.modules[__name__]
custody = load_source("_wave27_actual_custody", HERE / "custody.py")
if __name__ == "__main__":
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
