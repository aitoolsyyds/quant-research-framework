"""Validate completed private B receipts and expose stable inputs for coverage reporting."""

from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from audit44 import HERE, HISTORY, PROJECT, exact, load, need, phase, pin, read_sides
from read_only_b_pilot import BATCH_PIN, PILOTS


B_READER_SHA = "1dcadf0f47cd9fb25befb1bc118dab3e11b9a7d07766c7df90f23936e06a63b7"


def read_receipt(ref, observed, run, expected_path):
    r = exact(ref, expected_path)
    n = r["native"]
    phase_owner = expected_path.parent
    need(n == observed["native"] and phase_owner.name == str(n) and type(n) is int
         and r["status"] == "PRIVATE_B_ONLY_ORIGINAL_WAIT_PASSED" and r["year"] == "2010"
         and r["scope"] == "tech265.44.2010" and r["a_ready"] == observed["ready"]
         and r["a_native_ready"] == observed["native_ready"] and r["a_phases"] == observed["a_phases"]
         and r["keys"] == observed["committed_keys"] and r["samples"] == observed["frozen_b_samples"]
         and r["frozen_sample_states"] == observed["frozen_sample_states"] and r["formal_credit"] == 0,
         "B_ONLY_UNBOUND_STATISTICS_SCOPE")
    for ordinal, old in enumerate(r["a_phases"], 1):
        current, prod = phase(n, ordinal)
        need(current == old and current["end_code"] == 0 and prod is not None, "B_ONLY_ORIGINAL_A_WAIT_DRIFT")
    need(prod["ready"] == r["a_ready"] and prod["complete"] is True, "B_ONLY_READY_NOT_FROM_FINAL_A")
    exact(r["a_ready"], Path(observed["root"]) / "READY.json")
    exact(r["a_native_ready"], Path(observed["root"]) / str(n) / "READY.json")
    launch = exact(r["b_launch"], phase_owner / "B_LAUNCH.json")
    wait = exact(r["b_wait"], phase_owner / "B_WAIT.json")
    b = exact(r["b_readback"], phase_owner / "b.stdout")
    expect_args = [] if n in PILOTS else ["--sealed-batch"]
    argv = launch["argv"]
    need(argv[:3] == ["/usr/bin/nice", "-n", "10"] and Path(argv[3]) == PROJECT / ".venv-qlib/bin/python"
         and argv[4:] == ["-I", "-B", str(HERE / "read_only_b_pilot.py"), *expect_args, str(n)]
         and launch["producer_ready"] == r["a_ready"] and launch["producer_a_waits"] == r["a_phases"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["parent_pid"] == run["pid"] and wait["native"] == n
         and launch["pid"] == wait["pid"] and wait["launch"] == r["b_launch"] and wait["stdout"] == r["b_readback"]
         and pin(phase_owner / "b.stderr") == wait["stderr"] and wait["stop_reason"] is None
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0 == r["b_exit"],
         "B_ONLY_ORIGINAL_CHILD_WAIT_DRIFT")
    need(b["native"] == n and b["scope_ready"] == r["a_ready"] and b["result"] == r["counts"]
         and r["counts"]["structure"] == {"mode": "full", "checked": r["keys"], "expected": r["keys"], "differences": 0}
         and r["counts"]["numeric"] == {"mode": "prespecified_sample", "checked": r["samples"], "expected": r["samples"], "differences": 0}
         and b["status"] == "PRIVATE_ORIGINAL_B_READBACK_PASSED" and b["formal_credit"] == b["formula_calls"] == b["opened_original_quote_parts"] == 0,
         "B_ONLY_ORIGINAL_B_CHECK_DRIFT")
    return {"native": n, "year": "2010", "keys": r["keys"], "samples": r["samples"],
            "sample_states": r["frozen_sample_states"], "output": observed["root"], "ready": r["a_ready"],
            "classification": "ORIGINAL_FIXED_SAMPLE_CHECK" if r["samples"] else "ORIGINAL_FULL_STRUCTURE_ZERO_FROZEN_SAMPLES",
            "check_proof": {"pid": wait["pid"], "launch": r["b_launch"], "exit": r["b_wait"], "readback": r["b_readback"],
                            "receipt": ref, "a_ready": r["a_ready"], "a_phases": r["a_phases"]}}


def index():
    audit_ref, audit = load(HERE / "AUDIT44.json")
    need(audit_ref["sha256"] == BATCH_PIN and pin(HERE / "read_only_b_pilot.py")["sha256"] == B_READER_SHA,
         "B_ONLY_FROZEN_AUDIT_OR_B_CODE_DRIFT")
    original = {r["native"]: r for r in audit["ready_for_b"]}
    _, prep, _, _ = read_sides()
    _, canonical = load(HISTORY / "technical_full_history_scope_v1/2010.json")
    native_jobs = {j["native"]: j for j in canonical["jobs"]}
    observed = {}
    runs = []
    for name in ("batch-001", "batch-002"):
        owner = HERE / name
        if not (owner / "RUN.json").is_file():
            continue
        run_ref, run = load(owner / "RUN.json")
        result = pin(owner / "RESULT.json") if (owner / "RESULT.json").is_file() else None
        good = []
        for ids, number in zip(run["queue"], range(1, 3), strict=True):
            for n in ids:
                path = owner / f"lane-{number}" / str(n) / "RECEIPT.json"
                if not path.is_file():
                    continue
                need(n not in observed, "B_ONLY_REPEAT_COVERAGE_OWNER")
                date = prep["source_map"][str(n)]["dates"]
                date_hash = sha256(json.dumps(date, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
                need(native_jobs[n]["component_keys"] == original[n]["committed_keys"]
                     and native_jobs[n]["observation_dates_sha256"] == date_hash, "B_ONLY_CANONICAL_FREEZE_DRIFT")
                ref = pin(path)
                observed[n] = read_receipt(ref, original[n], run, path) | {"observation_dates_sha256": date_hash}
                good.append(ref)
        if result is not None:
            finalized = exact(result, owner / "RESULT.json")
            need(finalized["run"] == run_ref and {r["path"]: r for r in finalized["receipts"]} == {r["path"]: r for r in good},
                 "B_ONLY_FINISHED_BATCH_RECEIPT_LIST_DRIFT")
        runs.append({"run": run_ref, "result": result, "accepted_receipts": len(good)})
    totals = sum((Counter(r["sample_states"]) for r in observed.values()), Counter())
    total = {"security_years": len(observed), "keys": sum(r["keys"] for r in observed.values()),
             "frozen_samples": sum(r["samples"] for r in observed.values()), "frozen_sample_states": dict(totals),
             "original_numeric_checked_security_years": sum(r["samples"] > 0 for r in observed.values()),
             "structure_only_security_years": sum(r["samples"] == 0 for r in observed.values())}
    need(sum(totals.values()) == total["frozen_samples"], "B_ONLY_REPORT_TOTAL_DRIFT")
    return {"status": "PRIVATE_B_ONLY_STATISTICS_INPUTS_VERIFIED", "scope": "tech265.44.2010", "runs": runs,
            "totals": total, "rows": list(observed.values()), "formal_credit": 0, "formal_whole_bucket_ready": False}


if __name__ == "__main__":
    need(sys.argv[1:] == ["read-only"], "NO_REPORT_OR_LEDGER_WRITE_MODE")
    print(json.dumps(index(), ensure_ascii=False, indent=2))
