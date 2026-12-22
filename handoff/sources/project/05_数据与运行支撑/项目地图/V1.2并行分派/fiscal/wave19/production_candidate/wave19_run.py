"""Bind the next frozen fiscal pair to the verified Wave29 and Cross112 predecessors."""
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace


CODE = Path(__file__).resolve()
HOME, WAVE = CODE.parent, CODE.parent.parent
PRIOR_DIRECTORY = WAVE.parent / "wave18/production_candidate"
PRIOR_CODE = PRIOR_DIRECTORY / "wave18_run.py"
PRIOR_CODE_SHA = "df4f48fd37c18ad81b990fe7490c25b56a553fa5df625468d702ce6b29f927ec"
assert sha256(PRIOR_CODE.read_bytes()).hexdigest() == PRIOR_CODE_SHA
sys.path.insert(0, str(PRIOR_DIRECTORY))
spec = spec_from_file_location("_wave18_original_supervisor", PRIOR_CODE)
previous = module_from_spec(spec)
spec.loader.exec_module(previous)
A, R, GUARD, ENGINE = previous.A, previous.R, previous.GUARD, previous.ENGINE
need = previous.need
source = SimpleNamespace(bound=previous.source.bound, WAVE17=PRIOR_DIRECTORY,
                         EXPECTED={"201904": 385236, "201905": 387990})
SCOPE, PERIODS, KEYS = "fiscal162.201904.201905", ["201904", "201905"], 773226
STAGING, ORDER, RUN = HOME / "STAGING.json", WAVE / "CONTROLLER_ORDER.json", HOME / "run-001"
OUT, BOARD = RUN / "output", HOME / "controller_launch"
SOURCE_REPORT = WAVE / "MODERATOR_NATIVE_READ_ONLY_PRECHECK.json"
SCHEMA_REPORT = WAVE / "MODERATOR_PREPARED_SCHEMA_AND_FROZEN_CLOCKS.json"
PREDECESSOR = WAVE / "MODERATOR_ACTUAL_PREDECESSOR_BINDING.json"
ORDER_SCHEMA = "WAVE19_FISCAL_CONTROLLER_ORDER_V1"
PAIR = ["other39-daily6.60.2023", "month61.43.2016"]
PRIOR_SCOPE = "fiscal162.201902.201903"
CROSS_SCOPE = "cross26.00.2016.segment.112_120"
CHAIN = [PRIOR_SCOPE, PAIR, CROSS_SCOPE, SCOPE]
ISSUER = previous.predecessor.ISSUER
JOURNAL = previous.source.previous.JOURNAL
PAIR_FORMAL = WAVE.parents[1] / "monthly/wave29/MODERATOR_RECOVERED_PAIR_FORMAL_POST.json"
ADMISSION_SOURCE_SHA = "369e7495fc8ecfe1461909b934f67a578d929a903c5dc8797711917045eef501"
SCHEMA_SOURCE_SHA = "3107961d87f4b592a0dbe6bb453f7d17d4484907699c0483a8300404f36a36c9"


def code_pins():
    pins = previous.code_pins()
    for path in (CODE, SOURCE_REPORT, SCHEMA_REPORT, PREDECESSOR):
        pins[str(path)] = A.pin(path)
    return pins


def terminal(_source, resources):
    seal = A.read(PREDECESSOR)
    fiscal = source.bound(seal["fiscal_baseline"])
    cross = source.bound(seal["actual_cross_terminal"])
    release = source.bound(seal["same_inode_release"])
    original_wait = source.bound(cross["actual_parent_wait"])
    original_result = source.bound(original_wait["verification"])
    pair = A.read(PAIR_FORMAL)
    need(seal["scope"] == SCOPE and seal["preflight"] == A.pin(SOURCE_REPORT)
         and seal["prepared_schema"] == A.pin(SCHEMA_REPORT)
         and fiscal["task"] == PRIOR_SCOPE and fiscal["official_months"] == 112
         and cross["status"] == "CROSS112_ACTUAL_TERMINAL_STRUCTURE_AND_STATE_SAMPLE_PASSED"
         and original_wait["scope"] == original_result["task"] == CROSS_SCOPE
         and original_wait["native_exit"] == 0
         and original_result["keys"] == cross["physical_keys"] == 16276
         and original_result["fixed_state_samples"] == 20
         and cross["same_inode_release"] == seal["same_inode_release"]
         and release["native_parent_wait"] == cross["actual_parent_wait"]
         and release["verification"] == original_wait["verification"]
         and release["acquired"] is release["closed"] is True
         and {key: release[key] for key in ("path", "device", "inode")} == resources["shared_lock"]
         and original_wait["pid"] not in resources["open_descriptor_pids"]
         and pair["status"] == "PASS_WAVE29_FORMAL_POST"
         and [e["slots"] for e in pair["events"]] == [[PAIR[1]], [PAIR[0]]],
         "ACTUAL_CROSS112_OR_WAVE29_PREDECESSOR")
    A.checked(original_wait["launch"])
    A.checked(original_wait["stdout"])
    A.checked(original_wait["stderr"])
    for refs in original_result["native_terminals"].values():
        for ref in refs:
            row = source.bound(ref)
            need(any(type(row.get(key)) is int and row[key] == 0
                     for key in ("native_exit", "exit_code", "returncode")), "ACTUAL_CROSS112_PHASE_EXIT")
    return {"chain": CHAIN, "previous_fiscal_formal": seal["fiscal_baseline"], "pair_formal": A.pin(PAIR_FORMAL),
            "cross_result": original_wait["verification"], "cross_parent_wait": cross["actual_parent_wait"],
            "cross_exclusive_release": seal["same_inode_release"], "cross_release_at": release["closed_at"],
            "original_inode": resources["shared_lock"]}


predecessor = SimpleNamespace(terminal=terminal, CHAIN=CHAIN, ISSUER=ISSUER)


def baseline():
    evidence = A.read(SOURCE_REPORT)
    first = source.bound(evidence["confirmed_previous_formal"])
    proof = A.read(PAIR_FORMAL)
    index_path = A.checked(first["formal_index"])
    index = A.read(index_path)
    files = {name: A.pin(index_path.parent / name) for name in GUARD.NAMES}
    need({name: item["sha256"] for name, item in files.items()} == proof["after_hashes"],
         "WAVE29_EXACT_THREE_BOOK_BASELINE")
    progress = source.bound(files[GUARD.PROGRESS])["FISCAL162_formal_axis_current"]
    row = index["pairs"][PRIOR_SCOPE]
    need((len(progress["accepted_periods"]), progress["accepted_keys"]) == (112, 43072236)
         and set(PERIODS).isdisjoint(progress["accepted_periods"]) and SCOPE not in index["pairs"],
         "FISCAL112_BASELINE_OR_SCOPE_DRIFT")
    queue = evidence["frozen_scheduler"]
    original = A.scheduler_capture()["tasks"][SCOPE]
    need(original == queue["original_row"]
         and all(not Path(queue[key]).exists() for key in ("original_output", "original_attempt_root")),
         "ORIGINAL_NEXT_PAIR_NO_LONGER_FRESH")
    old_stage = A.read(PRIOR_DIRECTORY / "STAGING.json")
    inherited = old_stage["baseline"]
    recovery = inherited["previously_accepted"] | {
        PRIOR_SCOPE: row["recovery"]["independent_recovery_identity"]}
    need(all(index["pairs"][k]["recovery"]["independent_recovery_identity"] == v for k, v in recovery.items()),
         "PREVIOUS_FISCAL_RECOVERY_IDENTITY_DRIFT")
    observation = {"official_months": 112, "official_keys": 43072236,
                   "planned_months": inherited["planned_months"], "planned_keys": inherited["planned_keys"],
                   "fiscal_index": files[GUARD.INDEX], "fiscal_transaction_files": files,
                   "fiscal_events": files[GUARD.EVENTS]["path"], "prior_pair_formal": True,
                   "prior_formal_receipt": evidence["confirmed_previous_formal"],
                   "prior_terminal_readback": first["actual_native_terminal"],
                   "prior_same_lock_release": source.bound(first["actual_native_terminal"])["release"],
                   "prior_pair_formal_identity": recovery[PRIOR_SCOPE], "task_identity": queue["identity"],
                   "original_state": original["state"], "original_attempts": original["compute_attempts"],
                   "original_output": queue["original_output"], "original_attempt": queue["original_attempt_root"],
                   "old_processes": queue["old_OS_process_group_states"], "previously_accepted": recovery}
    raw = GUARD.capture(observation, JOURNAL)
    events = list(map(json.loads, raw[GUARD.EVENTS].splitlines()))
    need(events[-2:] == proof["events"] and sum(e.get("task_id") == PRIOR_SCOPE for e in events) == 1,
         "ACTUAL_PREDECESSOR_EVENT_ORDER")
    return observation, raw, {"formal_pair": A.pin(PAIR_FORMAL), "exact_appends": PAIR[::-1]}


def stage_value():
    native, schemas = A.read(SOURCE_REPORT), A.read(SCHEMA_REPORT)
    need(A.pin(SOURCE_REPORT)["sha256"] == ADMISSION_SOURCE_SHA
         and A.pin(SCHEMA_REPORT)["sha256"] == SCHEMA_SOURCE_SHA
         and native["scope"] == schemas["scope"] == SCOPE, "SOURCE_PREFLIGHT_SCOPE")
    live, _, append_proof = baseline()
    custody = predecessor.terminal(source, resources())
    report = native | schemas
    bindings = frozen_bindings(report)
    return {"scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": 5832,
            "implementation": A.pin(CODE), "source_preflight": A.pin(SOURCE_REPORT), "code": code_pins(),
            "shared_lock": custody["original_inode"], "baseline": live, "known_official_appends": append_proof,
            "predecessors": custody, "effects": False, "formal_write": False} | bindings


# Preserve the established controller, supervisor, independent B and publication guard.
runtime = vars(previous) | globals()
for name in ("save", "frozen_controls", "resources", "available", "frozen_bindings", "staged", "compare_baseline",
             "verify_stage", "order_binding", "check_order", "read_order", "fresh_output", "pre_admission",
             "child", "actual_dispatch", "run", "dispatch", "terminal_readback", "controller_release", "main"):
    original = getattr(previous, name)
    if name == "frozen_controls":
        original = original.__wrapped__
    rebound = FunctionType(original.__code__, runtime, name, original.__defaults__, original.__closure__)
    rebound.__kwdefaults__ = original.__kwdefaults__
    if name == "frozen_controls":
        rebound = cache(rebound)
    runtime[name] = globals()[name] = rebound

original_check = previous.check
check = FunctionType(original_check.__code__, original_check.__globals__ | {
    "frozen_controls": frozen_controls, "RUN": RUN, "OUT": OUT, "SCOPE": SCOPE, "KEYS": KEYS, "PERIODS": PERIODS,
})
runtime["check"] = check


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (ValueError, OSError, KeyError, RuntimeError, AssertionError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(75)
