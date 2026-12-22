"""Reuse the signed Wave24 A/B controller with the exact next D111 annual pair."""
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

P = F.P
HERE = F.HERE
CODE = Path(__file__).resolve()
PRECHECK = HERE / "preflight.py"
PIN = HERE / "FROZEN_PREFLIGHT.json"
PREFLIGHT_SHA = "3b6294bd0d662b14ec82db5d92ea06b07def7e4bb35dde2ae1e0b5cd59d65a3f"
FROZEN_SHA = "9500390c841de9b759ea2f9e37236ee4d85b700b50cab58b18a71ac599930155"
W24_CODE = F.W24 / "managed.py"
W24_SHA = "7a36c97e36bff9d74838fea3397d3cdd7dca879bce47a5a303fcc537af1138d3"
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = F.SCOPE, F.PERIODS, F.KEYS, F.SAMPLES
EXPECTED = {period: spec[0] for period, spec in F.MONTH.items()}
BASELINE = (124, 47742696)
CROSS = P.LANES / "cross26/whole_2016_00_adoption_candidate"
CROSS_FINAL = CROSS / "FINAL_READBACK.json"
CROSS_TASK = "cross26.00.2016"
CHAIN = [F.PRIOR, CROSS_TASK, SCOPE]
ORDER_SCHEMA = "WAVE25_FISCAL_CONTROLLER_ORDER_V1"


def load_wave24():
    P.require(P.pin(W24_CODE)["sha256"] == W24_SHA, "EXACT_WAVE24_MANAGED_SOURCE_REQUIRED")
    module_spec = spec_from_file_location("_original_wave24_managed_reuse", W24_CODE)
    module = module_from_spec(module_spec)
    prior_module = sys.modules["preflight"]
    try:
        sys.modules["preflight"] = F.older
        module_spec.loader.exec_module(module)
    finally:
        sys.modules["preflight"] = prior_module
    return module


W24 = load_wave24()


def reuse(fn):
    def relabel(item):
        if isinstance(item, str):
            return item.replace("WAVE24_", "WAVE25_").replace("wave24_scope", "wave25_scope")
        if isinstance(item, CodeType):
            return item.replace(co_consts=tuple(relabel(value) for value in item.co_consts))
        return item

    bound_copy = FunctionType(relabel(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    bound_copy.__kwdefaults__ = fn.__kwdefaults__
    return bound_copy


for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W24, name)
for name in W24.BORROWED:
    fn = getattr(W24, name)
    if name == "runtime":
        globals()[name] = cache(reuse(fn.__wrapped__))
    else:
        globals()[name] = reuse(fn)


def code_pins(previous):
    original = previous.prior.main.__globals__
    paths = (CODE, PRECHECK, W24_CODE, BORROW, OLD_CODE, Path(previous.prior.__file__),
             Path(original["SUPERVISOR"]), Path(previous.GUARD.__file__), Path(previous.ENGINE.__file__),
             Path(previous.R.CODE))
    return {str(path): P.pin(path) for path in paths}


def live_preflight():
    need(P.pin(PRECHECK)["sha256"] == PREFLIGHT_SHA and P.pin(PIN)["sha256"] == FROZEN_SHA,
         "SEALED_WAVE25_PREFLIGHT_OR_RESULT_DRIFT")
    cmd = [sys.executable, "-B", str(PRECHECK)]
    proc = subprocess.run(cmd, cwd=P.ROOT, capture_output=True, text=True, timeout=180, check=False)
    need(proc.returncode == 0, "WAVE25_TRUE_READONLY_ORIGINAL_PREFLIGHT_REFUSED:" + proc.stderr[-2000:])
    state, frozen = json.loads(proc.stdout), P.read(PIN)
    static = ("scope", "periods", "queue", "approved_existing_data", "A_metadata", "B_metadata", "per_month",
              "scope_keys", "fixed_samples", "w24_actual_read_ledger", "w24_same_709_original_prepared_members")
    need(state["status"] == "WAVE25_READ_ONLY_NATIVE_PREFLIGHT_PASSED_NO_ISSUANCE"
         and all(state[key] == frozen[key] for key in static)
         and not any(state[k] for k in ("authorization_issued", "production_started", "formal_written",
                                       "production_lock_opened")), "WAVE25_FROZEN_SCOPE_OR_READSET_CHANGED")
    return state, P.pin(PIN)


def latest_same_inode(state):
    if not CROSS_FINAL.is_file():
        raise readiness.Waiting("WAIT_ACTUAL_CROSS26_2016_00_FINAL_READBACK_AND_SAME_INODE")
    final_ref = P.pin(CROSS_FINAL)
    final = bound(final_ref)
    order = bound(final["root_approval"])
    actual_wait = bound(final["formal_wait"])
    checked = bound(final["original_independent_full_check"])
    release = bound(final["same_inode_release"])
    native_wait = bound(release["parent_wait"])
    current = state["shared_inode_observation"]
    shape = {k: release[k] for k in ("path", "device", "inode")}
    rows = (CONTROL / F.older.BOOKS[1]).read_bytes().splitlines()
    official = [row for line in rows if (row := json.loads(line)).get("task_id") == CROSS_TASK
                and row["event"] == "OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1"]
    need(final["scope"] == order["scope"] == CROSS_TASK
         and final["status"] == "PASS_2016_00_CROSS26_FORMAL_READBACK"
         and order["status"] == "ROOT_CROSS26_2016_00_STRUCTURE_AND_FIXED_CASES_ADOPTED"
         and order["same_inode_release"] == final["same_inode_release"]
         and checked["complete"] is True and checked["status"] == "passed"
         and (checked["full_keys"], checked["independent_samples"], checked["differences"]) == (255840, 312, 0)
         and actual_wait["source"] == native_wait["source"] == "ACTUAL_PARENT_WAIT"
         and type(actual_wait["native_exit"]) is type(native_wait["native_exit"]) is int
         and actual_wait["native_exit"] == native_wait["native_exit"] == 0
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and shape == current["same_inode"] and current["descriptor_acquired"] is False
         and official == [final["formal_event"]], "EXACT_LAST_CROSS26_ACTUAL_ORIGINAL_CUSTODY_REQUIRED")
    if current["current_open_pids"]:
        raise readiness.Waiting("WAIT_NO_OTHER_PRODUCTION_LOCK_HOLDER")
    timestamps = [state["wave24_actual"]["formal_event"]["at"], native_wait["at"], release["closed_at"],
                  final["formal_event"]["at"], actual_wait["at"]]
    W24.ordered(*timestamps)
    return {"wave24_fiscal_receipt": state["wave24_actual"]["formal"], "wave24_native": state["wave24_actual"]["native"],
            "wave24_release": state["wave24_actual"]["same_inode_release"], "last_domain_scope": CROSS_TASK,
            "last_final_readback": final_ref, "last_full_check": final["original_independent_full_check"],
            "last_formal_wait": final["formal_wait"], "last_actual_parent_wait": release["parent_wait"],
            "last_same_inode_release": final["same_inode_release"],
            "same_inode": shape, "cross_release_at": actual_wait["at"],
            "current_bookkeeping": {"books": state["formal_books"], "fiscal_index": state["formal_books"][F.older.BOOKS[2]],
                                         "fiscal_official": state["official"]},
            "queue": state["queue"]}


CONTROL = F.CONTROL


def baseline_view(predecessors, guard, journal):
    latest = predecessors["current_bookkeeping"]
    originals = latest["books"]
    queue = predecessors["queue"]
    formal = bound(predecessors["wave24_fiscal_receipt"])
    base = dict(fiscal_transaction_files=originals, fiscal_index=originals[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=queue["scheduler_row"]["identity"],
                original_state=queue["scheduler_row"]["state"], original_attempts=queue["scheduler_row"]["compute_attempts"],
                original_output=queue["original_output"], original_attempt=queue["original_attempt"],
                prior_formal_receipt=predecessors["wave24_fiscal_receipt"],
                prior_terminal_readback=formal["actual_native_terminal"], prior_same_lock_release=predecessors["wave24_release"])
    raw = guard.capture(base, journal)
    index, progress = json.loads(raw[guard.INDEX]), json.loads(raw[guard.PROGRESS])
    axis = progress["FISCAL162_formal_axis_current"]
    official, = [event for line in raw[guard.EVENTS].splitlines() if (event := json.loads(line)).get("task_id") == F.PRIOR
                 and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    row = index["pairs"][F.PRIOR]
    need(formal["status"] == "PASS_FISCAL_202002_202003_OFFICIAL"
         and latest["fiscal_official"] == F.BASE_COUNTS
         and (len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE
         and set(axis["accepted_periods"]).isdisjoint(PERIODS) and SCOPE not in index["pairs"]
         and official["standalone_recovery"] == row["recovery"]
         and row["recovery"]["verification"] == bound(predecessors["wave24_native"])["production_verification"],
         "FRESH_124_FISCAL_AXIS_WITH_UNIQUE_AUTHENTIC_W24_EVENT_REQUIRED")
    base["prior_pair_formal_identity"] = row["recovery"]["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
          for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def native_stage(previous):
    state, readback = live_preflight()
    custody = latest_same_inode(state)
    baseline, _, appends = baseline_view(custody, previous.GUARD, previous.JOURNAL)
    frozen = P.read(F.W24 / "FROZEN_PREFLIGHT.json")
    anchor = bound(frozen["frozen_anchor"])
    expected = {}
    for month, spec in state["per_month"].items():
        oracle = spec["independent"]
        need(oracle["year"] == 2020 and oracle["ready"] == state["B_metadata"]["annual_2020"],
             "ORIGINAL_2020_PERIOD_EXPECTATION_REQUIRED")
        expected[month] = {key: oracle[key] for key in ("ready", "expected_rows", "year", "states")} | {
            "frozen_key_sha256": oracle["expected_key_sha256"], "frozen_sample_count": oracle["keys"]}
    need(set(expected) == set(PERIODS) and expected[PERIODS[0]]["expected_rows"] != expected[PERIODS[1]]["expected_rows"],
         "SEPARATE_FROZEN_202004_AND_05_EXPECTATION_BODIES_REQUIRED")
    calendar = {month: {key: row[key] for key in ("decision_at", "keys")} for month, row in state["per_month"].items()}
    controls = {key: anchor[key] for key in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | dict(scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
                source_preflight=readback, expected=expected, calendar=calendar,
                prepared_manifest=state["A_metadata"]["frozen_members"], metadata_inputs=state["A_metadata"]["original_manifest"],
                predecessors=custody, shared_lock=custody["same_inode"], baseline=baseline, known_official_appends=appends,
                implementation=P.pin(CODE), code=code_pins(previous),
                native_preflight={k: state["native_preflight"][k] for k in ("argv", "exit", "stdout")},
                readback_module=P.pin(Path(previous.ENGINE.__file__)), cold_retry=None, effects=False, formal_write=False)


if __name__ == "__main__":
    if sys.argv[1:] == ["candidate-preview"]:
        try:
            stage, _ = live_preflight()
            final = latest_same_inode(stage)
            output, code = {"status": "WAVE25_READ_ONLY_PREDECESSOR_FOUND", "predecessor": final,
                            "production_started": False, "formal_written": False}, 0
        except readiness.Waiting as issue:
            output, code = {"status": "WAVE25_PENDING", "reason": str(issue),
                            "production_started": False, "formal_written": False}, 75
        print(json.dumps(output, ensure_ascii=False, indent=2))
        raise SystemExit(code)
    raise SystemExit(main())
