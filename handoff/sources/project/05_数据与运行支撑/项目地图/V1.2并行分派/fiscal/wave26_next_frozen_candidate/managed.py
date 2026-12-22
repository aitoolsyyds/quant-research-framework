"""Run the original fiscal A/B supervisor only under the exact Wave26 order."""
from collections import Counter
from functools import cache
import importlib.util
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from types import CodeType, FunctionType, SimpleNamespace

sys.dont_write_bytecode = True
import preflight as F
import custody

P = F.P
HERE = F.HERE
CODE = Path(__file__).resolve()
PRECHECK, PIN = HERE / "preflight.py", HERE / "FROZEN_PREFLIGHT.json"
PRECHECK_SHA = "b6b553786917dcd080fdd99533372dc5c94be84e9bd651798676b069d7c19718"
FROZEN_SHA = "71a9ef6e5d31282872c8dc331d1440125f1f1eea22bdab34d389863957186ba4"
W25_CODE, W25_SHA = F.W25 / "managed.py", "6d4970c5ba79f435bae5c31f70784433119929e2e35db3889aa5c5eef900803a"
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = F.SCOPE, F.PERIODS, F.KEYS, F.SAMPLES
EXPECTED = {period: spec[0] for period, spec in F.MONTH.items()}
BASELINE = F.EXPECTED_BASE
CHAIN = [F.PRIOR, custody.PRICE_TASK, SCOPE]
ORDER_SCHEMA = "WAVE26_FISCAL_CONTROLLER_ORDER_V1"


def load_wave25():
    P.require(P.pin(W25_CODE)["sha256"] == W25_SHA, "EXACT_WAVE25_MANAGED_RELEASE_REQUIRED")
    spec = spec_from_file_location("_original_wave25_managed_reuse", W25_CODE)
    module = module_from_spec(spec)
    try:
        sys.modules["preflight"] = F.older
        spec.loader.exec_module(module)
    finally:
        sys.modules["preflight"] = F
    return module


W25 = load_wave25()


def reuse(fn):
    def rename(value):
        if isinstance(value, str):
            return value.replace("WAVE25_", "WAVE26_").replace("wave25_scope", "wave26_scope")
        if isinstance(value, CodeType):
            return value.replace(co_consts=tuple(rename(item) for item in value.co_consts))
        return value

    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W25, name)
for name in W25.W24.BORROWED:
    if name != "runtime":
        globals()[name] = reuse(getattr(W25, name))
original_runtime = reuse(W25.runtime.__wrapped__)


def verify_month_buckets(plan, calendar):
    months = plan["calculation_plan"]["months"]
    need(list(months) == PERIODS and list(calendar) == PERIODS, "WAVE26_EXACT_MONTH_ORDER_REQUIRED")
    for period, row in months.items():
        expected = calendar[period]
        roster = row["targets"]
        counts = Counter(int(target.rsplit(":", 1)[1]) % 64 for target in roster)
        need(len(counts) == 64 and len(roster) == len(set(roster))
             and {f"{n:02}": counts[n] * 162 for n in range(64)} == expected["keys_by_bucket"]
             and row["key_sha256"] == expected["full_key_sha256"]
             and row["total_keys"] == expected["keys"] == len(roster) * 162,
             "WAVE26_WRONG_FROZEN_BUCKET_OR_MONTH:" + period)


@cache
def runtime():
    ns = original_runtime()
    frozen = ns["frozen_controls"]

    @cache
    def checked_controls():
        ref, policy, batch, plan = frozen()
        verify_month_buckets(plan, P.read(STAGING)["calendar"])
        return ref, policy, batch, plan

    ns["frozen_controls"] = checked_controls
    native_check = ns["check"]
    ns["check"] = rebind(native_check, native_check.__globals__ | {"frozen_controls": checked_controls})
    return ns


def code_pins(previous):
    pins = W25.code_pins(previous)
    return pins | {str(path): P.pin(path) for path in (CODE, PRECHECK, Path(custody.__file__).resolve(),
        custody.PRICE_DIR / "adopt.py", custody.PRICE_DIR / "native_proof.py")}


def live_preflight():
    ref = P.pin(PIN)
    need(P.pin(PRECHECK)["sha256"] == PRECHECK_SHA and ref["sha256"] == FROZEN_SHA, "WAVE26_READONLY_RELEASE_DRIFT")
    cmd = [sys.executable, "-B", str(PRECHECK)]
    process = subprocess.run(cmd, cwd=P.ROOT, capture_output=True, text=True, timeout=180, check=False)
    need(process.returncode == 0, "WAVE26_ORIGINAL_READONLY_PREFLIGHT_REFUSED:" + process.stderr[-1800:])
    current, frozen = json.loads(process.stdout), bound(ref)
    fields = ("scope", "periods", "scope_keys", "fixed_samples", "original_2020_license", "original_caps", "A_metadata",
              "B_metadata", "per_month", "native_preflight", "history")
    def frozen_task(obj):
        return {k: v for k, v in obj["queue"].items() if k != "observed_current_first_unaccepted"}
    need(current["status"] == "WAVE26_READ_ONLY_FROZEN_SCOPE_VERIFIED" and current["scope"] == SCOPE
         and all(current[key] == frozen[key] for key in fields if key != "native_preflight")
         and all(current["native_preflight"][k] == frozen["native_preflight"][k] for k in ("argv", "exit", "stdout"))
         and frozen_task(current) == frozen_task(frozen)
         and not any(current[k] for k in ("issued", "production_started", "formal_written", "production_lock_opened")),
         "WAVE26_FROZEN_SCOPE_OR_APPROVED_INPUT_READSET_DRIFT")
    return current, ref


def baseline_view(predecessors, guard, journal):
    fiscal = predecessors["fiscal126"]
    latest = predecessors["current_bookkeeping"]
    files, queue = latest["books"], predecessors["queue"]
    formal = bound(fiscal["formal"])
    base = dict(fiscal_transaction_files=files, fiscal_index=files[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=queue["scheduler_row"]["identity"],
                original_state=queue["scheduler_row"]["state"], original_attempts=queue["scheduler_row"]["compute_attempts"],
                original_output=queue["original_output"], original_attempt=queue["original_attempt"],
                prior_formal_receipt=fiscal["formal"], prior_terminal_readback=formal["actual_native_terminal"],
                prior_same_lock_release=fiscal["release"])
    raw = guard.capture(base, journal)
    index, progress = json.loads(raw[guard.INDEX]), json.loads(raw[guard.PROGRESS])
    axis = progress["FISCAL162_formal_axis_current"]
    events = [event for line in raw[guard.EVENTS].splitlines() if (event := json.loads(line)).get("task_id") == F.PRIOR
              and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    need(formal["status"] == "PASS_FISCAL_202004_202005_OFFICIAL" and formal["scope"] == F.PRIOR
         and (formal["official_months"], formal["official_keys"]) == BASELINE and formal["formal_index"] == files[guard.INDEX]
         and (len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and SCOPE not in index["pairs"]
         and set(PERIODS).isdisjoint(axis["accepted_periods"]) and len(events) == 1
         and queue["scheduler_row"]["identity"] == F.ID and queue["scheduler_row"]["compute_attempts"] == 0,
         "WAVE26_WAVE25_CURRENT_126_FORMAL_BASELINE_DRIFT")
    row = index["pairs"][F.PRIOR]
    need(events[0]["standalone_recovery"] == row["recovery"]
         and row["recovery"]["verification"] == bound(fiscal["native"])["production_verification"],
         "WAVE26_WAVE25_UNIQUE_EVENT_OR_NATIVE_VERIFICATION_DRIFT")
    base["prior_pair_formal_identity"] = row["recovery"]["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
        for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def native_stage(previous):
    state, ref = live_preflight()
    prior = custody.ready(state)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    anchor = bound(P.read(F.older.W24 / "FROZEN_PREFLIGHT.json")["frozen_anchor"])
    expected, calendar = {}, {}
    for month, row in state["per_month"].items():
        oracle = row["independent"]
        need(oracle["year"] == 2020 and oracle["ready"] == state["B_metadata"]["annual_2020"] and oracle["keys"] == 2916,
             "WAVE26_ORIGINAL_2020_ORACLE_SCOPE_DRIFT")
        expected[month] = {k: oracle[k] for k in ("ready", "expected_rows", "year", "states")} | {
            "frozen_key_sha256": oracle["expected_key_sha256"], "frozen_sample_count": oracle["keys"]}
        calendar[month] = {k: row[k] for k in ("decision_at", "keys", "keys_by_bucket", "full_key_sha256")}
    need(list(expected) == PERIODS and expected[PERIODS[0]]["expected_rows"] != expected[PERIODS[1]]["expected_rows"],
         "WAVE26_SEPARATE_FROZEN_MONTHLY_INDEPENDENT_INPUT_REQUIRED")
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
        prior = custody.ready(state)
    except custody.Waiting as issue:
        code, result = 75, {"status": "WAVE26_PENDING", "reason": str(issue)}
    except (AssertionError, KeyError, OSError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as issue:
        code, result = 2, {"status": "WAVE26_EXACT_PREDECESSOR_REFUSED_PRESERVE", "reason": str(issue)}
    else:
        code, result = 0, {"status": "WAVE26_READ_ONLY_PREDECESSORS_VERIFIED", "predecessors": prior, "frozen": ref}
    print(json.dumps(result | {"scope": SCOPE, "production_started": False, "formal_written": False}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())
