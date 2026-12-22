"""Read the frozen next candidate and run the original metadata-only preflight."""
import json
from pathlib import Path
import subprocess
import sys

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME.parent))
import run_pair as pair

A = pair.A
TARGET = "fiscal162.201806.201807"
PERIODS = ["201806", "201807"]


def main():
    import accept_pair as current
    assert Path(current.__file__).resolve() == pair.HOME/"accept_pair.py"
    terminal = HOME/"FINAL_VERIFICATION.json"
    observed, proof = current.verified_observation()
    assert observed == A.pin(terminal)
    actual = A.read(terminal)
    assert actual["this_attempt_released_shared_lock"] and actual["keys"]==757026
    adapter = current.adapter_for(observed, proof)
    context, _ = current.T.lc.load()
    base = context["base"]
    official = adapter.read_ledger(current.T, current.CONTROL, base)
    index_pin = A.pin(current.CONTROL / current.L.INDEX)
    assert official["raw"][current.L.INDEX] == A.checked(index_pin).read_bytes()
    policy_pin, policy, controls = pair.frozen.context()
    eligible = sorted(scope for scope in base["nodes"]
                      if scope.startswith("fiscal162.") and scope.split(".")[1:] in policy["fiscal_pairs"]
                      and set(scope.split(".")[1:]).isdisjoint(official["official"]))
    closed_current = pair.SCOPE in official["index"]["pairs"]
    assert eligible[0] == (TARGET if closed_current else pair.SCOPE)
    assert next(scope for scope in eligible if scope != pair.SCOPE) == TARGET
    node = base["nodes"][TARGET]
    task = node["task"]
    state = A.scheduler_capture()
    row = state["tasks"][TARGET]
    assert node["identity"] == row["identity"] and row["state"] == "pending"
    assert all(row[field] == 0 for field in ("compute_attempts", "check_attempts"))
    assert all(row[field] is None for field in ("pid", "claim_token", "receipt", "result_identity"))
    original_output = Path(task["outputs"][0])
    original_attempt = A.LIVE / "attempts" / TARGET
    assert not original_output.exists() and not original_attempt.exists()
    command_lines = subprocess.check_output(["/bin/ps", "-ww", "-axo", "pid=,stat=,command="],
                                            text=True, timeout=5)
    matches = []
    for line in command_lines.splitlines():
        pid, status, argv = line.strip().split(maxsplit=2)
        if "Python" in argv.split(maxsplit=1)[0] and TARGET in argv and not status.startswith("Z"):
            matches.append(int(pid))
    assert not matches

    _, old, _, _, _, handle = controls(policy, PERIODS, execution=True)
    plan = handle["calculation_plan"]
    expect = {}
    for month in PERIODS:
        ready = handle["independent_ready"][month]
        release = A.read(A.checked(ready))
        row_expect = release["months"][month]
        assert release["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2"
        assert row_expect["keys"] == 2916 and row_expect["source_count"] == 162 and row_expect["native_count"] == 18
        assert row_expect["decision_at"] == plan["months"][month]["decision_at"]
        oracle = row_expect["expected_rows"]
        # Hash only the exact approved gzip member for this month. No numeric decode.
        assert Path(oracle["path"]).is_relative_to(A.ROOT)
        assert A.pin(A.checked(oracle)) == oracle
        expect[month] = {"readiness": ready, "expected_rows": oracle, "sample_count": row_expect["keys"],
                         "frozen_sample_key_sha256": row_expect["expected_key_sha256"]}
    prepared = plan["prepared"]
    assert len(prepared) == len({v["path"] for v in prepared}) == 709
    assert sum(v["bytes"] for v in prepared) == plan["read_once_prepared_bytes"] == 350760923
    for item in prepared:
        path = Path(item["path"])
        assert path.is_relative_to(A.ROOT) and path.resolve() == path and path.stat().st_size == item["bytes"]

    argv = [*task["command"][:4], "preflight", TARGET, policy_pin["path"], policy_pin["sha256"]]
    assert argv[5:] == task["command"][5:8]
    native = subprocess.run(argv, cwd=task["cwd"], capture_output=True, timeout=20)
    log, error = HOME / "next_native_preflight.stdout", HOME / "next_native_preflight.stderr"
    with log.open("xb") as out, error.open("xb") as err:
        out.write(native.stdout)
        err.write(native.stderr)
    A.save(HOME / "NEXT_NATIVE_PREFLIGHT_EXIT.json", {"argv": argv, "cwd": task["cwd"],
           "exit": native.returncode, "stdout": A.pin(log), "stderr": A.pin(error)})
    assert native.returncode == 0
    archived = A.pin(A.QUEUE / f"{TARGET}.preflight.log")
    details = A.read(log)
    assert details == A.read(A.checked(archived))
    assert plan["month_keys"] == 765450
    assert details == {"scope": TARGET, "periods": PERIODS, "keys": plan["month_keys"],
                       "ready": handle["independent_ready"], "prepared_bytes": 350760923,
                       "numeric_body_opens": 0, "effects": False}
    assert A.pin(Path(index_pin["path"])) == index_pin
    candidate = {
        "at": A.now(), "status": "PASS_READONLY_NEXT_FROZEN_CANDIDATE", "target": TARGET,
        "first_missing_after_observed_attempt": PERIODS[0], "observed_attempt_excluded_from_candidate": pair.SCOPE, "current_attempt_verified_terminal": observed,
        "current_attempt_official_at_check": closed_current,
        "official_index": index_pin, "official_months": len(official["official"]),
        "official_keys": sum(official["official"].values()), "eligible_fresh_prefix": eligible[:5],
        "scope_disjoint_from_formal_months": True, "scope_disjoint_from_running_pair": True,
        "task_identity": node["identity"], "scheduler_row": row, "scheduler_pause_state": state["paused"],
        "matching_native_processes": matches, "canonical_output_absent": str(original_output),
        "canonical_attempt_absent": str(original_attempt), "legacy_group_members": A.ps_members({54806, 67237, 67240}),
        "historical_native_preflight": archived, "new_native_preflight": A.pin(HOME / "NEXT_NATIVE_PREFLIGHT_EXIT.json"),
        "policy": policy_pin, "task_inputs": task["inputs"], "producer": A.pin(pair.frozen.ADAPTER / "entry.py"),
        "checker": A.pin(pair.frozen.ADAPTER / "check_fiscal.py"), "comparator": policy["adapter_controls"]["fiscal_comparator"],
        "prepared_manifest_metadata": prepared, "prepared_files": len(prepared),
        "prepared_bytes": details["prepared_bytes"], "prepared_bodies_opened": 0, "raw_source_bodies_opened": 0,
        "expected_rows": expect, "expected_numeric_decodes": 0,
        "keys": plan["month_keys"], "fixed_b_cases": sum(v["sample_count"] for v in expect.values()),
        "months": {month: {"decision_at": plan["months"][month]["decision_at"],
                           "keys": plan["months"][month]["total_keys"]} for month in PERIODS},
        "frozen_runtime_caps": old.CAPS, "resources": pair.resources(),
        "production_started": False, "ready_for_activation": False,
        "activation_needed": ["controller review of preceding pair and official deduplication",
                              "controller real lock order and attempt isolation"],
    }
    A.save(HOME / "NEXT_CANDIDATE.json", candidate)
    print(json.dumps({k: candidate[k] for k in ("status", "target", "keys", "months", "fixed_b_cases", "resources")},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
