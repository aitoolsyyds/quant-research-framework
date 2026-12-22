"""Use the original fiscal producer and checker after the verified Cross26 continuation."""
from functools import cache
from types import FunctionType, SimpleNamespace
from datetime import datetime
import json
from pathlib import Path
import sys

import preflight20 as preflight

previous = preflight.previous
A, R, GUARD, ENGINE = previous.A, previous.R, previous.GUARD, previous.ENGINE
need = previous.need
CODE = Path(__file__).resolve()
WAVE = CODE.parent
HOME = WAVE / "production_candidate"
STAGING, ORDER = HOME / "STAGING.json", WAVE / "CONTROLLER_ORDER.json"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT = RUN / "output"
CROSS = WAVE.parents[1] / "cross26/wave13"
CROSS_PROOF = WAVE / "CROSS128_ACTUAL_RELEASE.json"
CROSS_SCOPE = "cross26.00.2016.segment.128_136"
SCOPE, KEYS, PERIODS = preflight.SCOPE, preflight.KEYS, preflight.PERIODS
CHAIN = [previous.SCOPE, ["other39-daily6.61.2023", "month61.31.2017"], CROSS_SCOPE, SCOPE]
ISSUER = previous.ISSUER
ORDER_SCHEMA = "WAVE20_FISCAL_CONTROLLER_ORDER_V1"
SOURCE_REPORT = preflight.PRECHECK
checked = preflight.checked
JOURNAL = previous.JOURNAL
source = SimpleNamespace(bound=checked, EXPECTED={"201906": 389286, "201907": 388800})


def code_pins():
    return previous.code_pins() | {str(path): A.pin(path) for path in (CODE, Path(preflight.__file__).resolve(),
                                                                      SOURCE_REPORT, CROSS_PROOF)}


def terminal(_source, live):
    need(CROSS_PROOF.is_file(), "CROSS128_ACTUAL_TERMINAL_AND_RELEASE_PENDING")
    proof = A.read(CROSS_PROOF)
    result = checked(proof["verification"])
    parent = checked(proof["native_parent_wait"])
    acquired = checked(result["acquisition"])
    leaving = checked(result["leaving"])
    need(result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and result["task"] == CROSS_SCOPE
         and (result["keys"], result["fixed_state_samples"], result["formal_credit"]) == (16380, 16, 0)
         and result["states"] == {"HELD": 16380} and result["formal_writes"] == 0
         and checked(result["comparison"])["differences"] == 0, "CROSS128_RESULT_SCOPE")
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and parent["native_exit"] == 0
         and parent["pid"] == acquired["pid"] == leaving["pid"]
         and checked(parent["stdout"]) == result and leaving["acquisition"] == result["acquisition"],
         "CROSS128_CUSTODY_DRIFT")
    need(proof["acquired"] is proof["closed"] is True
         and proof["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and {key: proof[key] for key in ("path", "device", "inode")} == live["shared_lock"]
         and all(acquired[key] == leaving[key] == proof[key] for key in ("device", "inode"))
         and parent["pid"] not in live["open_descriptor_pids"], "CROSS128_RELEASE_DRIFT")
    clocks = [datetime.fromisoformat(value) for value in (leaving["at"], parent["at"], proof["acquired_at"], proof["closed_at"])]
    need(clocks == sorted(clocks), "CROSS128_TIME_ORDER")
    for role in ("compute", "check"):
        ref, = result["native_terminals"][role]
        row = checked(ref)
        need(row["source"] == "OWN_SUBPROCESS_WAIT" and row["native_exit"] == 0, "CROSS128_NATIVE_PHASE_EXIT")
    return {"chain": CHAIN, "previous_fiscal_formal": A.pin(preflight.PRIOR_FORMAL), "pair_formal": A.pin(preflight.PAIR),
            "cross_result": proof["verification"], "cross_parent_wait": proof["native_parent_wait"],
            "cross_exclusive_release": A.pin(CROSS_PROOF), "cross_release_at": proof["closed_at"],
            "original_inode": live["shared_lock"]}


predecessor = SimpleNamespace(terminal=terminal, CHAIN=CHAIN, ISSUER=ISSUER)


def baseline():
    files, fiscal, index, _ = preflight.read_ledger()
    source_data = A.read(SOURCE_REPORT)
    owner = preflight.source_scope(fiscal)
    need(files == source_data["formal_three_books"] and owner == source_data["frozen_scheduler"],
         "FROZEN_LEDGER_OR_ORIGINAL_SCHEDULER_MOVED")
    prior_stage = A.read(preflight.PRIOR_SNAPSHOT)
    prior = A.read(preflight.PRIOR_FORMAL)
    old_pids = previous.A.ps_members({54806, 67237, 67240})
    old = {str(pid): state for pid, state in old_pids.items()}
    need(old == prior_stage["baseline"]["old_processes"], "PAUSED_ORIGINAL_PROCESS_TREE_CHANGED")
    known = prior_stage["baseline"]["previously_accepted"] | {
        previous.SCOPE: index["pairs"][previous.SCOPE]["recovery"]["independent_recovery_identity"]}
    need(all(index["pairs"][key]["recovery"]["independent_recovery_identity"] == identity
             for key, identity in known.items()), "FISCAL_PRIOR_IDENTITY_CHANGED")
    row = owner["original_row"]
    meta = {"official_months": 114, "official_keys": 43845462, "planned_months": prior_stage["baseline"]["planned_months"],
            "planned_keys": prior_stage["baseline"]["planned_keys"], "fiscal_index": files[GUARD.INDEX],
            "fiscal_transaction_files": files, "fiscal_events": files[GUARD.EVENTS]["path"], "prior_pair_formal": True,
            "prior_formal_receipt": A.pin(preflight.PRIOR_FORMAL), "prior_terminal_readback": prior["actual_native_terminal"],
            "prior_same_lock_release": checked(prior["actual_native_terminal"])["release"],
            "prior_pair_formal_identity": known[previous.SCOPE], "task_identity": owner["identity"],
            "original_state": row["state"], "original_attempts": row["compute_attempts"],
            "original_output": owner["original_output"], "original_attempt": owner["original_attempt"],
            "old_processes": old, "previously_accepted": known}
    return meta, GUARD.capture(meta, JOURNAL), {"formal_pair": A.pin(preflight.PAIR), "exact_appends": CHAIN[1][::-1]}


def stage_value():
    meta, _, appends = baseline()
    custody = terminal(None, resources())
    report = A.read(SOURCE_REPORT)
    bindings = report["bindings"]
    fresh, native = preflight.inputs()
    need(fresh == bindings and native == report["native"], "FISCAL_JUNE_JULY_FROZEN_PREFLIGHT_MOVED")
    need({period: row["keys"] for period, row in bindings["calendar"].items()} == source.EXPECTED,
         "FISCAL_FROZEN_MONTH_COUNTS_MISMATCH")
    return {**bindings, "scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": 5832,
            "implementation": A.pin(CODE), "source_preflight": A.pin(SOURCE_REPORT), "code": code_pins(),
            "shared_lock": custody["original_inode"], "baseline": meta, "known_official_appends": appends,
            "predecessors": custody, "caps": A.read(preflight.PRIOR_SNAPSHOT)["caps"],
            "native_preflight": A.pin(SOURCE_REPORT), "readback_module": A.pin(Path(ENGINE.__file__)),
            "effects": False, "formal_write": False}


# Rebind only the scope and custody. The original phase execution, validation and publishing are shared.
runtime = previous.main.__globals__ | globals()
for name in ("save", "frozen_controls", "resources", "available", "staged", "compare_baseline", "verify_stage",
             "order_binding", "check_order", "read_order", "fresh_output", "pre_admission", "child", "actual_dispatch",
             "run", "dispatch", "terminal_readback", "controller_release", "main"):
    function = getattr(previous, name)
    if name == "frozen_controls":
        function = function.__wrapped__
    rebound = FunctionType(function.__code__, runtime, name, function.__defaults__, function.__closure__)
    rebound.__kwdefaults__ = function.__kwdefaults__
    runtime[name] = globals()[name] = cache(rebound) if name == "frozen_controls" else rebound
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
