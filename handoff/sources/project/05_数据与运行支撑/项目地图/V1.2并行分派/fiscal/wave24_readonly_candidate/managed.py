"""Wave24's physical A/B owner using the accepted Wave23 process supervisor."""
import ast
from datetime import datetime, timedelta
from functools import cache
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType, SimpleNamespace

import preflight as frozen

CODE = Path(__file__).resolve()
HERE = CODE.parent
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT = RUN / "output"
STAGING, ORDER = HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = frozen.SCOPE, frozen.PERIODS, frozen.KEYS, frozen.SAMPLES
EXPECTED = {period: month[0] for period, month in frozen.MONTH.items()}
BASELINE = (122, 46961532)
CHAIN = [frozen.P.SCOPE, frozen.CROSS_TASK, SCOPE]
ORDER_SCHEMA = "WAVE24_FISCAL_CONTROLLER_ORDER_V1"
WINDOW = timedelta(minutes=10)
PIN = HERE / "FROZEN_PREFLIGHT.json"
SOURCE_STAGE = "1ceb4e3575010d90cb74e2c7b79e92328dae7b9bc3cff81e974ae82048afbd44"
PRECHECK = HERE / "preflight.py"
PRECHECK_SHA = "096c32ae64c950d8702e42f5f6da3e353910a758728828a617be8329a6a48bee"
BORROW = frozen.W23 / "managed.py"
BORROW_SHA = "93d3e603aaab00f7ba1b531b675e05a97bf10c1e1e52f4caf1979b86bac2aef8"
OLD_CODE = frozen.P.OLD / "native_candidate/controller.py"
OLD_SHA = "ca0f282eeab42f2d152926755ce3eb899c87f954b6bce8e3f1556387b523513a"
INHERITED = ("save", "resources", "available", "staged", "compare_baseline", "verify_stage",
             "order_binding", "read_order", "pre_admission", "child", "actual_dispatch", "run",
             "dispatch", "terminal_readback", "controller_release")
BORROWED = ("need", "coordinator", "bound", "pinned_module", "retained_refs", "order_window",
            "saved_parent", "observed_release", "rebind", "runtime", "publish_stage", "real_terminal",
            "collect", "execute", "main")
staged_source = SimpleNamespace(**{k: getattr(frozen.P, k) for k in ("require", "pin", "exact", "read", "ROOT", "LOCK", "WRITE")})


class Waiting(ValueError):
    pass


def instant(value):
    at = datetime.fromisoformat(value)
    frozen.P.require(at.utcoffset() is not None, "WAVE24_RECEIPT_TIMEZONE_REQUIRED")
    return at


def ordered(*values):
    times = list(map(instant, values))
    frozen.P.require(times == sorted(times), "WAVE24_RECEIPT_TIME_ORDER")


readiness = SimpleNamespace(Waiting=Waiting, instant=instant, ordered=ordered, HALT=frozen.NEEDS,
                            inode=lambda row: {k: row[k] for k in ("path", "device", "inode")},
                            zero=lambda value: type(value) is int and value == 0)

raw = BORROW.read_bytes()
frozen.P.require(sha256(raw).hexdigest() == BORROW_SHA, "WAVE23_ACCEPTED_SUPERVISOR_RELEASE_DRIFT")
source = raw.decode().replace("WAVE23_", "WAVE24_").replace("wave23_scope", "wave24_scope")
source = source.replace("CROSSYEAR_B_OR_PREPARED_PLAN_DRIFT", "ANNUAL_B_OR_PREPARED_PLAN_DRIFT")
anchor = "BASELINE=(120, 46181664), ORDER_SCHEMA=ORDER_SCHEMA"
frozen.P.require(source.count(anchor) == 1, "WAVE23_SUPERVISOR_BASELINE_BINDING_POINT_DRIFT")
source = source.replace(anchor, "BASELINE=BASELINE, ORDER_SCHEMA=ORDER_SCHEMA")
tree = ast.parse(source)
functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
exec(compile(ast.Module(body=[functions[name] for name in BORROWED], type_ignores=[]), str(BORROW), "exec"))


def exact_prior_sequence(state):
    fiscal = state["fiscal_predecessor"]
    cross = state["cross_predecessor"]
    lock = state["inode_observation"]
    need(fiscal["status"] == "WAVE23_FORMAL122_READBACK_OBSERVED"
         and cross["status"] == "CROSS16_ACTUAL_PARENT_A_B_AND_SAME_INODE_CLOSED"
         and not lock["current_open_pids"]
         and (state["official"]["months"], state["official"]["keys"]) == BASELINE
         and state["capacity"]["headroom_passed"], "WAVE24_ACTUAL_FORMAL122_CROSS16_RELEASE_AND_HEADROOM_REQUIRED")
    final = bound(fiscal["final"])
    need(final["formal_books"] == state["formal_books"],
         "WAVE24_THREE_BOOK_BASELINE_MOVED_AFTER_WAVE23_HOLD_FOR_COORDINATOR")
    ordered(fiscal["formal_at"], cross["closed_at"])
    return {"Wave23": {"final": fiscal["final"], "formal": final["formal_receipt"],
                       "formal_books": state["formal_books"], "native": final["native_readback"],
                       "release": final["same_inode_release"], "formal_wait": fiscal["formal_wait"]},
            "Cross16": cross, "same_inode": lock["same_inode"],
            "cross_release_at": cross["closed_at"]}


def checked_preflight():
    need(staged_source.pin(PRECHECK)["sha256"] == PRECHECK_SHA, "WAVE24_READONLY_PREFLIGHT_CODE_DRIFT")
    cmd = [sys.executable, "-B", str(PRECHECK), "signature-preflight"]
    proc = subprocess.run(cmd, cwd=staged_source.ROOT, capture_output=True, text=True, timeout=190, check=False)
    if proc.returncode == 75:
        waiting = json.loads(proc.stdout)
        fields = waiting["fiscal_predecessor"]["status"], waiting["cross_predecessor"]["status"]
        raise Waiting("WAVE24_QUEUE_NOT_READY:" + ",".join(fields))
    need(proc.returncode == 0, "WAVE24_ORIGINAL_READONLY_PREFLIGHT_REFUSED:" + proc.stderr.strip())
    state = json.loads(proc.stdout)
    need(state["status"] == "WAVE24_UNSIGNED_PREDECESSORS_VERIFIED" and state["scope"] == SCOPE
         and all(state[key] is value for key, value in readiness.HALT.items()), "WAVE24_WRONG_PRODUCTION_PROPOSAL")
    ref = staged_source.pin(PIN)
    need(ref["sha256"] == SOURCE_STAGE, "WAVE24_PRIVATE_FROZEN_PREFLIGHT_DRIFT")
    old = bound(ref)
    names = ("scope", "periods", "queue", "original_approvals", "per_month", "A_metadata", "B_metadata",
             "expected_keys", "fixed_samples", "caps")
    need(all(state[key] == old[key] for key in names), "WAVE24_ACTUAL_APPROVED_MONTHS_OR_OWNER_CHANGED")
    return state, ref


def baseline_view(predecessors, guard, journal):
    prior = predecessors["Wave23"]
    originals = prior["formal_books"]
    formal = bound(prior["formal"])
    queue = frozen.original_queue()
    base = dict(fiscal_transaction_files=originals, fiscal_index=originals[guard.INDEX],
                official_months=BASELINE[0], official_keys=BASELINE[1], task_identity=queue["identity"],
                original_state=queue["scheduler_row"]["state"], original_attempts=queue["scheduler_row"]["compute_attempts"],
                original_output=queue["registered_task"]["outputs"][0], original_attempt=queue["original_attempt"],
                prior_formal_receipt=prior["formal"], prior_terminal_readback=formal["actual_native_terminal"],
                prior_same_lock_release=prior["release"])
    raw = guard.capture(base, journal)
    index = json.loads(raw[guard.INDEX])
    fiscal = json.loads(raw[guard.PROGRESS])["FISCAL162_formal_axis_current"]
    events = [event for line in raw[guard.EVENTS].splitlines()
              if (event := json.loads(line)).get("task_id") in (frozen.P.SCOPE, SCOPE)]
    official, = [event for event in events if event["task_id"] == frozen.P.SCOPE]
    row = index["pairs"][frozen.P.SCOPE]
    need(formal["status"] == "PASS_FISCAL_201912_202001_OFFICIAL"
         and formal["formal_index"] == base["fiscal_index"]
         and SCOPE not in index["pairs"] and len(events) == 1
         and (len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == BASELINE
         and set(fiscal["accepted_periods"]).isdisjoint(PERIODS)
         and official["standalone_recovery"] == row["recovery"]
         and row["recovery"]["verification"] == bound(prior["native"])["production_verification"],
         "WAVE24_EXACT_FISCAL122_BASELINE_OR_CURRENT_QUEUE_DRIFT")
    base["prior_pair_formal_identity"] = row["recovery"]["independent_recovery_identity"]
    base["previously_accepted"] = {task: data["recovery"]["independent_recovery_identity"]
          for task, data in index["pairs"].items() if data.get("recovery", {}).get("independent_recovery_identity")}
    return base, raw, {}


def code_pins(previous):
    runtime = previous.prior.main.__globals__
    paths = (CODE, PRECHECK, BORROW, OLD_CODE, Path(previous.prior.__file__), Path(runtime["SUPERVISOR"]),
             Path(previous.GUARD.__file__), Path(previous.ENGINE.__file__), Path(previous.R.CODE),
             *(frozen.CROSS / name for name in frozen.CROSS_CODE))
    return {str(path): staged_source.pin(path) for path in paths}


def native_stage(previous):
    state, ref = checked_preflight()
    custody = exact_prior_sequence(state)
    baseline, _, appends = baseline_view(custody, previous.GUARD, previous.JOURNAL)
    prior = bound(state["frozen_anchor"])
    expected, calendar = {}, {}
    for month, spec in state["per_month"].items():
        item = spec["independent"]
        need(item["year"] == 2020 and item["ready"] == state["B_metadata"]["annual_2020"],
             "WAVE24_INDEPENDENT_YEAR_SCOPE_CHANGED")
        calendar[month] = {"decision_at": spec["decision_at"], "keys": spec["keys"]}
        expected[month] = dict(ready=item["ready"], expected_rows=item["expected_rows"], year=2020,
                               frozen_key_sha256=item["expected_key_sha256"], frozen_sample_count=item["keys"],
                               states=item["states"])
    need(set(expected) == set(PERIODS) and expected[PERIODS[0]]["expected_rows"] != expected[PERIODS[1]]["expected_rows"],
         "WAVE24_REQUIRES_SEPARATE_MONTHLY_ORACLE_BODIES")
    # Persist only deterministic inputs. I/O counts and available memory can
    # change across the signed stage and its later read-only verification.
    native_preflight = {key: state["native_preflight"][key] for key in ("argv", "exit", "stdout")}
    return dict(scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
                source_preflight=ref, policy=prior["policy"], wrapper=prior["wrapper"], producer=prior["producer"],
                independent_adapter=prior["independent_adapter"], comparator=prior["comparator"],
                expected=expected, calendar=calendar, caps=state["caps"],
                prepared_manifest=state["A_metadata"]["frozen_members"], metadata_inputs=state["A_metadata"]["original_manifest"],
                predecessors=custody, shared_lock=custody["same_inode"], baseline=baseline, known_official_appends=appends,
                implementation=staged_source.pin(CODE), code=code_pins(previous),
                native_preflight=native_preflight, readback_module=staged_source.pin(Path(previous.ENGINE.__file__)),
                cold_retry=None, effects=False, formal_write=False)


if __name__ == "__main__":
    raise SystemExit(main())
