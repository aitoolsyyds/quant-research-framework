"""Verify the actual frozen Cross112 paths and original Serial behavior without launching a child."""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import gate
import managed
import terminal_readback


def refuse(action, marker):
    try:
        action()
    except (ValueError, OSError) as error:
        gate.need(marker in str(error), "WRONG_PRIVATE_REFUSAL:" + str(error))
        return str(error)
    raise ValueError("PRIVATE_NEGATIVE_ACCEPTED:" + marker)


def scheduler_checks(template):
    calls = []
    private = SimpleNamespace(phase=lambda task, role: calls.append((task, role)))
    compute = template["rebound_A_argv_reference_only"]
    check = [template["next_original_B"]["expected_program"], "private-inert-check-only"]
    expected = [(managed.TASK, "compute", lambda: compute), (managed.TASK, "check", lambda: check)]
    now = datetime.now(timezone.utc)
    guard = managed.M.Serial(private, now + timedelta(seconds=30), expected)
    guard.EXACT_ARGV = check
    cases = {"B_before_A": refuse(lambda: guard.phase(managed.TASK, "check"), "EXACT_SERIAL_ORIGINAL_PHASE_ARGV_AND_WINDOW_REQUIRED")}
    guard.EXACT_ARGV = compute[:-1] + [compute[-1] + "-wrong-owner"]
    cases["wrong_A_tail"] = refuse(lambda: guard.phase(managed.TASK, "compute"), "EXACT_SERIAL_ORIGINAL_PHASE_ARGV_AND_WINDOW_REQUIRED")
    expired = managed.M.Serial(private, now - timedelta(seconds=1), expected)
    expired.EXACT_ARGV = compute
    cases["expired_window"] = refuse(lambda: expired.phase(managed.TASK, "compute"), "EXACT_SERIAL_ORIGINAL_PHASE_ARGV_AND_WINDOW_REQUIRED")
    gate.need(not calls, "PRIVATE_NEGATIVE_REACHED_RECEIVER")
    for (_, role, argv) in expected:
        guard.EXACT_ARGV = argv()
        guard.phase(managed.TASK, role)
    gate.need(guard.completed_phases == calls == [(managed.TASK, "compute"), (managed.TASK, "check")],
              "ORIGINAL_SERIAL_A_B_ORDER_CHANGED")
    return cases


def main():
    gate.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_PRIVATE_CHECKS_ONLY")
    report, actual_exit = gate.assessment()
    queue, inventory, job, plan = managed.archived()
    gate.need(queue == report["original_queue"] and job["id"] == "112_120" and job["plan"]["sha256"] == gate.P.PLAN_SHA
              and (job["expected_keys"], job["sample_count"], job["offsets"]) == (15028, 18, [112, 120])
              and [row["id"] for row in inventory["jobs"][:7]] == gate.P.PREFIX
              and len(plan["selected_endpoint_dates"]) == 16, "ORIGINAL_FROZEN_EIGHTH_ROW_CHANGED")
    source = (HERE / "managed.py").read_text()
    nodes = {part.name: part for part in ast.parse(source).body if isinstance(part, ast.FunctionDef)}
    work = ast.unparse(nodes["production_steps"])
    release = ast.unparse(nodes["close"])
    auth = ast.unparse(nodes["auth"])
    gate.need("[prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, seventh_job, job]" in work
              and "queue['jobs'][6], retained_seventh, P.SEVENTH_OWNER" in work
              and "serial.completed_phases == [(TASK, 'compute'), (TASK, 'check')]" in work
              and "len(result['validated_groups']) == 8" in work
              and "(closes - opens).total_seconds() <= 600" in auth
              and "C.clock(stage['predecessors']['formal_at']) <= opens <= now < closes" in auth
              and "stage['predecessors']['refs']['same_inode_release']" in release,
              "ORIGINAL_SLOT_AND_RETAINED_SEVEN_SERIAL_SCHEDULER_DRIFT")
    terminal = (HERE / "terminal_readback.py").read_text()
    gate.need('slot["predecessors"]["refs"]["fiscal142"]' in terminal and '"WAVE33_FISCAL142_READBACK"' in terminal
              and "(15028,18,False,0)" in terminal, "INDEPENDENT_TERMINAL_TARGET_DRIFT")
    argv = managed.command({"sha256": "PRIVATE_ARGV_ONLY"})
    gate.need(argv == [str(managed.C.NATIVE), "-I", "-B", "-u", str(HERE / "managed.py"), "native-child", "PRIVATE_ARGV_ONLY"],
              "ORIGINAL_ISOLATED_NATIVE_ARGV_DRIFT")

    original = report["actual_cross26_previous"]
    changed = deepcopy(original)
    changed["seventh_segment"]["native_terminal"] = original["sixth_segment"]["native_terminal"]
    inode = report["production_inode_metadata"]
    wrong_inode = inode | {"inode": inode["inode"] + 1}
    marker = "EXACT_SELECTED_FISCAL142_ORIGINAL_STAGE_ORDER_PARENT_A_AND_JOINT_ANCESTRY_REQUIRED"
    cases = {
        "substitute_Cross080_for_Cross096": refuse(lambda: gate.P.selected_fiscal_launch(gate.OLD, changed, inode), marker),
        "wrong_inherited_inode": refuse(lambda: gate.P.selected_fiscal_launch(gate.OLD, original, wrong_inode), marker),
        "use_launch_as_parent_wait": refuse(lambda: gate.OLD.at_path(report["fiscal54_actual_launch"]["parent"],
                                                                    gate.FISCAL_BOARD / "WAIT.json"),
                                            "UNEXPECTED_ACTUAL_RECEIPT_OWNER"),
        "production_lock_body": refuse(lambda: gate.OLD.fence("open", (str(gate.LOCK), "r", 0)), "LOCK_OR_MARKET_BODY_FORBIDDEN"),
        "numeric_mask_body": refuse(lambda: gate.OLD.fence("open", (str(HERE / "output.npz"), "r", 0)), "WAVE23_NO_NUMERIC_BODY"),
        "prepared_body": refuse(lambda: gate.OLD.fence("open", (str(HERE / "frame.parquet"), "r", 0)), "LOCK_OR_MARKET_BODY_FORBIDDEN"),
        "native_spawn": refuse(lambda: gate.OLD.fence("subprocess.Popen", (argv[0], argv, None, None)),
                               "ONLY_EXACT_METADATA_OPENERS_CHECK"),
    }
    if actual_exit == 75:
        cases["missing_formal142"] = refuse(lambda: managed.stage_fields(report), "WAIT_FOR_REAL_WAVE33_FORMAL142_AND_RELEASE")
    cases.update(scheduler_checks(report["native_template"]))
    terminal_result, terminal_exit = terminal_readback.readback()
    gate.need(terminal_exit == 75 and not managed.ATTEMPT.exists() and not managed.SLOT.exists(),
              "PRIVATE_CHECK_REQUIRES_NEW_UNDISPATCHED_CANDIDATE")
    return {"status": "ORIGINAL_CROSS112_SUPERVISOR_AND_INERT_SERIAL_VERIFIED", "gate_exit": actual_exit,
            "gate_status": report["status"], "terminal_exit": terminal_exit, "terminal_status": terminal_result["status"],
            "scope": managed.SCOPE, "segment": managed.SEGMENT, "archive_plan": job["plan"], "retained_prefix": gate.P.PREFIX,
            "actual_fiscal_launch": report["fiscal54_actual_launch"]["parent"], "formal_credit": 0,
            "production_lock_opened": False, "production_started": False, "source_body_opened": False,
            "refused_cases": cases}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
