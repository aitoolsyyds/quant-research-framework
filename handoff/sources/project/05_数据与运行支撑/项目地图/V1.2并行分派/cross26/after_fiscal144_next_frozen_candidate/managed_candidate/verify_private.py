"""Check frozen Cross128 binding and the original scheduler with in-memory inert callbacks."""
import ast
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M
import terminal_readback as T

G, P = M.P, M.P.P


def refuse(action, marker):
    try:
        action()
    except (ValueError, OSError) as error:
        G.need(marker in str(error), "WRONG_PRIVATE_REFUSAL:" + str(error))
        return str(error)
    raise ValueError("PRIVATE_NEGATIVE_ACCEPTED:" + marker)


def check_serial(template):
    calls = []
    inert = SimpleNamespace(phase=lambda task, role: calls.append((task, role)))
    compute = template["rebound_A_argv_reference_only"]
    check = [template["next_original_B"]["expected_program"], "inert-branch-only"]
    expected = [(M.TASK, "compute", lambda: compute), (M.TASK, "check", lambda: check)]
    now = datetime.now(timezone.utc)
    guard = M.M.Serial(inert, now + timedelta(seconds=30), expected)
    guard.EXACT_ARGV = check
    tag = "EXACT_SERIAL_ORIGINAL_PHASE_ARGV_AND_WINDOW_REQUIRED"
    cases = {"B_before_A": refuse(lambda: guard.phase(M.TASK, "check"), tag)}
    guard.EXACT_ARGV = compute[:-1] + [compute[-1] + "-wrong-owner"]
    cases["wrong_A_tail"] = refuse(lambda: guard.phase(M.TASK, "compute"), tag)
    expired = M.M.Serial(inert, now - timedelta(seconds=1), expected)
    expired.EXACT_ARGV = compute
    cases["elapsed_deadline"] = refuse(lambda: expired.phase(M.TASK, "compute"), tag)
    G.need(not calls, "PRIVATE_INVALID_ORDER_REACHED_CALLBACK")
    for task, role, arguments in expected:
        guard.EXACT_ARGV = arguments()
        guard.phase(task, role)
    G.need(guard.completed_phases == calls == [(M.TASK, "compute"), (M.TASK, "check")], "ORIGINAL_SERIAL_ORDER_CHANGED")
    return cases


def main():
    G.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_PRIVATE_VERIFICATION_ONLY")
    report, gate_exit = G.assessment(live=True)
    queue_ref, queue, job, plan = M.archived()
    G.need(queue_ref == report["original_queue"] and job["id"] == M.SEGMENT == "128_136"
           and [row["id"] for row in queue["jobs"][:8]] == P.PREFIX
           and (job["plan"]["sha256"], job["expected_keys"], job["sample_count"], job["offsets"]) == (P.PLAN_SHA, 15028, 10, [128, 136])
           and len(plan["selected_endpoint_dates"]) == 16, "ORIGINAL_NINTH_FROZEN_ROW_CHANGED")
    old_slot = P.READ(P.PIN(P.PREVIOUS / "SLOT-attempt-001.json"))
    G.need(M.C.pin(M.TAIL / "managed_tail.py", M.TAIL_SHA) == old_slot["original_tail_supervision"]
           and M.C.pin(M.M.SOURCE, M.M.SOURCE_SHA) == old_slot["original_resource_supervisor"],
           "EXACT_PREVIOUSLY_EXECUTED_RESOURCE_SUPERVISION_REQUIRED")
    node = {part.name: ast.unparse(part) for part in ast.parse((HERE / "managed.py").read_text()).body
            if isinstance(part, ast.FunctionDef)}
    G.need("queue['jobs'][7], retained_eighth, P.EIGHTH_OWNER" in node["production_steps"]
           and "len(result['validated_groups']) == 9" in node["production_steps"]
           and "(closes - opens).total_seconds() <= 600" in node["auth"]
           and "C.clock(stage['predecessors']['formal_at']) <= opens <= now < closes" in node["auth"]
           and "stage['predecessors']['refs']['same_inode_release']" in node["close"],
           "NATIVE_SCOPE_ORIGINAL_SLOT_OR_RELEASE_DRIFT")
    args = M.command({"sha256": "UNSIGNED_INERT_ARGV"})
    G.need(args == [str(M.C.NATIVE), "-I", "-B", "-u", str(HERE / "managed.py"), "native-child", "UNSIGNED_INERT_ARGV"],
           "ORIGINAL_ISOLATED_NATIVE_COMMAND_CHANGED")
    cases = check_serial(report["native_template"])
    cases["production_lock_body"] = refuse(lambda: P.fence("open", (str(G.LOCK), "r", 0)), "LOCK_OR_MARKET_BODY_FORBIDDEN")
    cases["prepared_numeric_body"] = refuse(lambda: P.fence("open", (str(HERE / "numeric.npz"), "r", 0)), "CROSS128_NO_NUMERIC_BODY")
    cases["launch_request_during_readonly"] = refuse(lambda: P.fence("subprocess.Popen", (args[0], args, None, None)),
                                                     "ONLY_EXACT_METADATA_OPENERS_CHECK")
    predecessor = report["wave34_priority_predecessors"]
    if gate_exit == 75:
        cases["pending_formal144"] = refuse(lambda: M.stage_fields(report), "WAIT_FOR_REAL_WAVE34_FORMAL144_AND_RELEASE")
    if predecessor.get("actual_fiscal55_running"):
        chain = predecessor["actual_fiscal55_running"]
        eighth = report["actual_cross26_previous"]["eighth_segment"]
        seventh = report["actual_cross26_previous"]["seventh_segment"]
        inode = report["production_inode_metadata"]
        wrong_scope = eighth | {"native_terminal": seventh["native_terminal"]}
        cases["replace_cross112_by_cross096"] = refuse(
            lambda: P.fiscal_running(inode, wrong_scope, predecessor["actual_day09_month36"]),
            "WAVE34_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED")
        cases["launch_as_parent_wait"] = refuse(lambda: P.OLD.at_path(chain["original_parent"], P.FISCAL_BOARD / "WAIT.json"),
                                               "UNEXPECTED_ACTUAL_RECEIPT_OWNER")
    terminal, terminal_status = T.readback()
    G.need(terminal_status == 75 and not M.ATTEMPT.exists() and not M.SLOT.exists(), "NEW_UNDISPATCHED_OWNER_REQUIRED")
    return {"status": "ORIGINAL_CROSS128_ARCHIVE_AND_INERT_SUPERVISOR_VERIFIED",
            "exact_parent_argv_reference_only": args, "archive_plan": job["plan"], "original_queue": queue_ref,
            "gate_exit": gate_exit, "gate_status": report["status"], "terminal_exit": terminal_status,
            "terminal_status": terminal["status"], "retained_prefix": P.PREFIX, "refusals": cases,
            "production_started": False, "production_lock_opened": False, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
