"""Read back the two independent comparisons and build the controller's handoff."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from resume_monthly import EVENTS, HERE, PROGRESS, ROOT, SCOPE, checked, doc, historical_paths, need, pin

BASE = HERE / SCOPE
A = HERE / f"{SCOPE}.A"
PHASES = ("input", "expected", "readback", "compare")


def exit_readback(path, node, command_key=None):
    result = doc(path)
    folder = path.parent
    launch, adapter, completed = (doc(folder / f"{n}.json") for n in
                                   ("worker_launched", "adapter_launched", "worker_completed"))
    need(result["native_exit"] == result["supervisor_exit"] == completed["native_exit"] == 0
         and result["reason"] is None and result["sqlite_written"] is False,
         f"Native {path} failed")
    keys = ("claim_token", "pid", "pgid", "start_identity", "argv_sha256")
    need(all(launch[k] == adapter[k] == completed[k] for k in keys)
         and result["claim_token"] == launch["claim_token"]
         and result["supervisor_pgid"] == launch["pgid"]
         and result["pid"] == result["adapter_pid"] == adapter["adapter_pid"] == completed["adapter_pid"]
         and result["adapter_start_identity"] == adapter["adapter_start_identity"], "Identity chain mismatch")
    if command_key is not None:
        import sys
        from resume_monthly import PIPE
        sys.path.insert(0, str(PIPE / "scheduler_v2"))
        from contracts import digest
        need(digest(node["task"][command_key]) == launch["argv_sha256"], "Command digest mismatch")
    for ref in result["proofs"].values():
        checked(ref)
    return {
        "receipt": pin(path), "adapter_pid": result["adapter_pid"], "supervisor_pid": result["supervisor_pid"],
        "exit_code": result["native_exit"], "supervisor_exit": result["supervisor_exit"],
        "peak_group_rss_sampled": result["peak_group_rss_sampled"], "seconds": result["wall_seconds"],
    }


def run_verified():
    preflight = doc(BASE / "PRELAUNCH.json")
    proof = doc(BASE / "VERIFIED.json")
    need(proof["scope"] == SCOPE and proof["old_outputs_untouched"]
         and proof["status"] == "NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_PASSED", "Annual closure mismatch")
    node = doc(BASE / f"{SCOPE}.native_plan.json")
    evidence_dir = BASE / "native_state/attempts" / SCOPE
    native = {
        p: exit_readback(evidence_dir / f"{p}-001/exit.json", node, f"{p}_command" if p == "check" else "command")
        for p in ("compute", "check")
    }
    need(native["compute"]["peak_group_rss_sampled"] <= node["work_resource"]["rss_bytes"]
         and native["check"]["peak_group_rss_sampled"] <= node["check_resource"]["rss_bytes"], "Native RSS exceeded")
    original = doc(checked(node["isolated_binding"]["frozen_original_node"]))
    checked(node["isolated_binding"]["frozen_entry"])
    need(node["execution_scope"] == original["execution_scope"]
         and node["task"]["inputs"] == original["task"]["inputs"]
         and node["work_resource"] == original["work_resource"]
         and node["check_resource"] == original["check_resource"], "Frozen node change")
    production = BASE / "runs" / SCOPE
    attempt = production / "producer_attempts/001"
    ready = doc(attempt / "RESULT_READY.json")
    life = doc(attempt / "LIFECYCLE_BOUNDARY_EVENTS.json")
    note = ready["input_io"]
    need(ready["key_count"] == note["counts"]["new_keys"] == preflight["key_count"] == 21289
         and note["counts"].get("skipped_existing_keys", 0) == 0
         and note["pid"] == native["compute"]["adapter_pid"] and not life["math_changed"]
         and len(life["events"]) == note["counts"]["engine_native_calls"]
         and all(event["completed"] for event in life["events"]), "Production result, identity or GC evidence drift")
    plan = doc(checked(ready["plan"]))
    expected_parts = {f'{phase}_{part["sequence"]:02}': part for phase, group in plan["phase_keys"].items()
                      for part in group["microbatches"]}
    observed = []
    for ref in ready["commits"]:
        commit = doc(checked(ref))
        part = expected_parts[commit["part"]]
        need(commit["keys"] == part["keys"] and commit["key_sha256"] == part["expected_canonical_key_sha256"]
             and commit["identity"] == note["identity"], "Commit coverage drift")
        observed.append(commit["part"])
        for payload in [*commit["files"].values(), *commit["coordinate_pins"]]:
            checked(payload)
    need(Counter(observed) == Counter(expected_parts.keys()), "Final part set mismatch")

    receipt = doc(checked(proof["receipt"]))
    for ref in receipt["observed"]["pins"] + receipt["artifacts"]:
        checked(ref)
    b_path = evidence_dir / "check-001/independent_comparison/result.json"
    b_row = doc(b_path)["years"]["2025"]
    audit = doc(HERE / "SCOPE_AUDIT.json")
    ids = Counter(audit["batch_source_ids"].values())
    structure = {family: count * audit["eligible_security_months"] for family, count in ids.items()}
    b_counts = {family: b_row["sample_keys"] * count // sum(ids.values()) for family, count in ids.items()}
    frozen = doc(checked(original["execution_scope"]))
    b_expected = doc(checked(frozen["annual"][SCOPE]["expected_ready"]))["years"]["2025"]
    need(b_row["sample_states"] == b_expected["states"] and b_row["differences"] == {"sample": 0, "structure": 0}
         and b_row["sample_keys"] == preflight["sample_count"] == 1464, "B expected state or sample difference")

    verification = {
        "structure_by_batch": structure,
        "B_by_batch": b_counts,
        "B_observation": b_row,
        "B_report": pin(b_path),
        "B_receipt": proof["receipt"],
        "lifecycle_original_path": pin(attempt / "LIFECYCLE_BOUNDARY_EVENTS.json"),
        "production_ready": pin(attempt / "RESULT_READY.json"),
        "production_file_set_sha256": proof["output_identity"],
        "production_parts": len(observed),
        "frozen_tolerance": {"abs": 1e-12, "rel": 1e-10},
        "key_hash": preflight["full_key_sha256"],
        "B_sample_hash": preflight["sample_key_sha256"],
    }
    return native, verification


def supplement_verified():
    proof = doc(A / "VERIFIED.json")
    node = doc(BASE / f"{SCOPE}.native_plan.json")
    A_plan = doc(HERE / "A_SUPPLEMENT_PLAN.json")
    selected = set(map(tuple, A_plan["keys"]))
    base_plan = doc(BASE / "runs" / SCOPE / "plan.json")
    a = {(m, n, s, "raw") for m, natives in base_plan["independent_sample"]["by_month"].items()
         for n in natives for s in base_plan["exact_scope"]["source_ids"]}
    b = set(map(tuple, doc(checked(A_plan["original_B_scope_preserved"]))["years"]["2025"]["sample"]))
    need(selected == a - b and len(a | b) == 2135 and len(selected) == 671, "A minus B key set was changed")
    need(proof["summary"]["sample_keys"] == 671 and proof["summary"]["differences"] == {"sample": 0, "structure": 0},
         "A supplement comparison not complete")
    for key in ("result", "readset", "expectation"):
        checked(proof[key])
    expected = doc(checked(proof["expectation"]))
    for key in ("oracle", "readback", "selection"):
        checked(expected[key])
    compare_attempt = "compare-002" if (A / "compare-002").exists() else "compare"
    state = {phase: exit_readback(A / (compare_attempt if phase == "compare" else phase) /
                                 "state/attempts" / SCOPE / "compute-001/exit.json", node)
             for phase in PHASES}
    need(all(row["peak_group_rss_sampled"] <= node["check_resource"]["rss_bytes"] for row in state.values()),
         "A verification RSS budget exceeded")
    if compare_attempt == "compare-002":
        retained = doc(A / compare_attempt / "RETAINED.json")
        failure = checked(retained["prior_phases"]["compare"])
        need(doc(failure)["native_exit"] == 1, "First supplementary comparison missing failure receipt")
        for ref in retained["reused_artifacts"]:
            checked(ref)
        proof["recovered_import_error"] = {
            "exit": pin(failure), "log": retained["prior_comparison_error"],
            "reused_artifacts": retained["reused_artifacts"],
        }
    return state, proof


def main():
    need((HERE / "run.exit").read_text().strip() == "0", "Annual run shell exit disagrees")
    controls, verification = run_verified()
    status = "PASS"
    issues = []
    if (A / "VERIFIED.json").exists():
        result_exit = "A_compare_retry.exit" if (A / "compare-002").exists() else "A_run.exit"
        need((HERE / result_exit).read_text().strip() == "0", "A supplement shell exit disagrees")
        controls["A_supplement"], verification["A_supplement"] = supplement_verified()
        verification["unique_independent_values_or_statuses"] = 2135
        groups = doc(HERE / "SCOPE_AUDIT.json")["A_minus_B_by_family"]
        verification["unique_independent_by_batch"] = {
            family: count + groups[family] for family, count in verification["B_by_batch"].items()
        }
    else:
        status = "ISSUES"
        issues.append("A92 事前样本与 B 冻结样本的差集 671 键尚未独验。原 B 样本和生产结构已通过。")
    preflight = doc(BASE / "PRELAUNCH.json")
    ledger_equal = pin(EVENTS) == preflight["baseline"]["events"] and pin(PROGRESS) == preflight["baseline"]["progress"]
    need(all(not p.exists() for p in historical_paths(SCOPE)), "Legacy output now exists")
    output = {
        "status": status, "task": "F03-03", "clickup_task_keys": ["02:F03-03"],
        "clickup_task_id": "14znrcgtw53", "scope": SCOPE,
        "as_of": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "clickup_owner": "主中控 REF_REDACTED",
        "commands": [
            [str(ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(HERE / "resume_monthly.py"), "run"],
            [str(ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(HERE / "supplement.py"), "run"],
            *([[str(ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(HERE / "retry_compare.py"), "run"]]
              if (A / "compare-002").exists() else []),
            [str(ROOT / ".venv-qlib/bin/python"), "-B", str(HERE / "finalize.py")],
        ],
        "declared_scope_and_inputs": pin(BASE / "PRELAUNCH.json"),
        "inputs": preflight["input_pins"],
        "frozen_annual_policy": preflight["frozen_scope_policy"],
        "native_exits": controls,
        "business_evidence": verification,
        "formal_baseline": preflight["baseline"]["axis"],
        "historical_ledger_unchanged_on_readback": ledger_equal,
        "formal_credit": 0, "controller_adoption_pending": True,
        "project_hub_context": {
            "project": "b0a9f87d8b68", "business_history_source": "V1.2 全流程 Goal",
            "approved_experience_release": "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
            "revision": 1, "entry": "BASE-RESPONSE-STYLE",
            "shared_handoff_owner": "同主中控阶段验收交接，分线仅写 wave2。",
        },
        "data_boundary": "冻结许可输入仅在本项目本机读取，独有目录输出。数值/状态独验仅覆盖事前样本。未进行因子有效性或交易模拟。",
        "remaining_actionable_items": issues + [
            "主中控按退出回执、输出 SHA 和独验报告独立验收，再决定正式入账。",
            "其余历史桶年仍按原账本、存量产物与实时租约分批协调。",
        ],
        "deliverables": [pin(p) for p in sorted(HERE.rglob("*")) if p.is_file()
                         and p.name not in {"RESULT.json", ".RESULT.next.json"}],
    }
    pending = HERE / ".RESULT.next.json"
    pending.write_text(json.dumps(output, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    os.replace(pending, HERE / "RESULT.json")
    print(json.dumps({"status": status, "scope": SCOPE, "result": pin(HERE / "RESULT.json")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
