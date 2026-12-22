"""Check the exact native route and refuse old or altered custody without touching production."""
import ast
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import gate as G
import managed as M


def refusal(label, action, fragment, checks):
    try:
        action()
    except (ValueError, OSError) as issue:
        G.need(fragment in str(issue), "UNEXPECTED_REFUSAL:" + label + ":" + str(issue))
        checks[label] = str(issue)
    else:
        raise AssertionError("REJECTED_CASE_WAS_ACCEPTED:" + label)


def main():
    G.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_PRIVATE_REQUIRED")
    sys.addaudithook(G.Q.fence)
    report, code = G.assessment(live=False)
    queue_ref, queue, entry, plan = M.archived()
    G.need(queue_ref == report["original_queue"] and entry["id"] == G.SEGMENT
           and (entry["expected_keys"], entry["sample_count"], entry["offsets"]) == (15652, 21, [80, 88])
           and len(plan["selected_endpoint_dates"]) == 16, "WRONG_ORIGINAL_RETRY003_CROSS_ROUTE")
    nodes = {item.name: item for item in ast.parse(M._code).body if isinstance(item, ast.FunctionDef)}
    steps = ast.unparse(nodes["production_steps"])
    G.need("[prefix, middle, previous_job, fourth_job, fifth_job, job]" in steps
           and "serial.completed_phases == [(TASK, 'compute'), (TASK, 'check')]" in steps
           and "queue['jobs'][4], retained_fifth, P.FIFTH_OWNER" in steps,
           "ORIGINAL_FIVE_ROWS_OR_SERIAL_A_B_SCOPE_DRIFT")
    launch = G.exact(report["retry003"]["parent"])
    stage = report["retry003"]["staging"]
    tail = ["run", stage["sha256"], report["retry003"]["order"]["sha256"]]
    G.verify_command(launch["argv"], "parent", stage, tail)
    G.need(M.command({"sha256": "private-control-digest"})[1:4] == ["-I", "-B", "-u"],
           "CROSS_PARENT_ISOLATION_ARGV_CHANGED")
    checks = {}
    archived_first = G.pin(G.Q.F31 / "managed_candidate/attempt-001/controller_launch/LAUNCH.json")
    refusal("old_real_first_launch", lambda: G.verify_command(
        G.exact(archived_first)["argv"], "parent", stage, tail), "WAVE31_RETRY003_ISOLATION_OR_EXACT_ENTRY_REQUIRED", checks)
    archived_second = G.pin(G.Q.F31 / "managed_retry002/attempt-002/controller_launch/LAUNCH.json")
    refusal("old_real_retry002_launch", lambda: G.verify_command(
        G.exact(archived_second)["argv"], "parent", stage, tail), "WAVE31_RETRY003_ISOLATION_OR_EXACT_ENTRY_REQUIRED", checks)
    refusal("missing_isolated_flag", lambda: G.verify_command(
        [item for item in launch["argv"] if item != "-I"], "parent", stage, tail),
        "WAVE31_RETRY003_ISOLATION_OR_EXACT_ENTRY_REQUIRED", checks)
    refusal("real_preflight_not_issuable", lambda: M.stage_fields(report),
            "WAIT_FOR_REAL_WAVE31_FORMAL138_AND_RELEASE", checks)
    refusal("production_lock", lambda: G.Q.fence("open", (G.LOCK, "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN", checks)
    refusal("market_body", lambda: G.Q.fence("open", (G.HERE / "candidate.parquet", "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN", checks)
    return {"status": "CROSS080_EXACT_ORIGINAL_SUPERVISION_AND_ISOLATION_VERIFIED",
            "actual_status": report["status"], "actual_exit": code, "cases": checks,
            "scope": G.SCOPE, "segment": G.SEGMENT, "parent": report["retry003"]["parent"],
            "original_queue": queue_ref, "original_plan": entry["plan"],
            "frozen_preceding_segments": [item["id"] for item in queue["jobs"][:5]],
            "formal_credit": 0, "production_lock_opened": False, "signed": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
