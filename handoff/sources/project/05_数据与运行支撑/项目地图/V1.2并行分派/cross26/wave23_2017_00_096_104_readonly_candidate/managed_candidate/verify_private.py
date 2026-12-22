"""Exercise the exact original successor route and refusal paths without dispatch."""
import ast
from copy import deepcopy
import json
from pathlib import Path
import runpy
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gate
import managed


def refuse(label, action, marker):
    try:
        action()
    except (ValueError, OSError) as issue:
        gate.need(marker in str(issue), f"WRONG_REFUSAL:{label}:{issue}")
        return str(issue)
    raise ValueError(f"NEGATIVE_CASE_ACCEPTED:{label}")


def main():
    gate.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "PRIVATE_PREVIEW_ONLY")
    sys.addaudithook(gate.fence)
    result, rc = gate.assessment()
    queue_ref, queue, entry, plan = managed.archived()
    gate.need(queue_ref == result["original_queue"] and entry["id"] == gate.SEGMENT
              and (entry["expected_keys"], entry["sample_count"], entry["offsets"]) == (15392, 18, [96, 104])
              and len(plan["selected_endpoint_dates"]) == 16
              and [row["id"] for row in queue["jobs"][:6]] == gate.PREFIX, "EXACT_READONLY_ORIGINAL_NEXT_ROUTE_DRIFT")

    original = {node.name: node for node in ast.parse(managed._code).body if isinstance(node, ast.FunctionDef)}
    production = ast.unparse(original["production_steps"])
    gate.need("[prefix, middle, previous_job, fourth_job, fifth_job, sixth_job, job]" in production
              and "queue['jobs'][5], retained_sixth, P.SIXTH_OWNER" in production
              and "serial.completed_phases == [(TASK, 'compute'), (TASK, 'check')]" in production
              and 'len(result["validated_groups"]) == 7' in production.replace("'", '"'),
              "ORIGINAL_PRESERVES_SIX_AND_RUNS_ONE_SERIAL_AB_REQUIRED")
    gate.need(managed.command({"sha256": "verify-readonly"})[1:4] == ["-I", "-B", "-u"],
              "ORIGINAL_NATIVE_ARGV_MODE_DRIFT")
    terminal_source = runpy.run_path(str(gate.HERE / "terminal_readback.py"), run_name="_cross096_static_source")["_CODE"]
    gate.need('refs"]["fiscal140"]' in terminal_source
              and 'WAVE32_FISCAL140_READBACK' in terminal_source
              and '15392,18,False,0' in terminal_source,
              "V2_INDEPENDENT_TERMINAL_READER_BINDING_DRIFT")
    six = result["actual_cross26_previous"]["sixth_segment"]
    inode = result["production_inode_metadata"]
    substituted = deepcopy(six)
    substituted["native_terminal"] = result["actual_cross26_previous"]["fifth_segment"]["native_terminal"]
    wrong_lock = dict(inode, inode=inode["inode"] + 1)
    negatives = {
        "wrong_fiscal_chain_cross_predecessor": refuse("wrong_fiscal_chain_cross_predecessor",
            lambda: gate.fiscal_running(inode, substituted), "WAVE32_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED"),
        "wrong_inode": refuse("wrong_inode", lambda: gate.fiscal_running(wrong_lock, six),
            "WAVE32_SELECTED_REAL_PARENT_ADMISSION_OR_ANCESTRY_CHANGED"),
        "wrong_native_owner": refuse("wrong_native_owner", lambda: gate.at_path(
            result["selected_wave32"]["original_parent"], gate.FISCAL_BOARD / "WAIT.json"), "UNEXPECTED_ACTUAL_RECEIPT_OWNER"),
        "missing_fiscal_terminal": refuse("missing_fiscal_terminal",
            lambda: managed.stage_fields(result), "WAIT_FOR_REAL_WAVE32_FORMAL140_AND_RELEASE"),
        "production_lock_body": refuse("production_lock_body", lambda: gate.fence("open", (str(gate.LOCK), "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN"),
        "numeric_mask_body": refuse("numeric_mask_body", lambda: gate.fence("open", (str(gate.HERE / "output.npz"), "r", 0)),
            "WAVE23_NO_NUMERIC_BODY"),
        "prepared_numeric_body": refuse("prepared_numeric_body", lambda: gate.fence("open", (str(gate.HERE / "frame.parquet"), "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN"),
        "native_child_launch": refuse("native_child_launch", lambda: gate.fence(
            "subprocess.Popen", (str(gate.VENV), managed.command({"sha256": "verify-readonly"}), None, None)), "ONLY_EXACT_METADATA_OPENERS_CHECK"),
    }
    return {"status": "ORIGINAL_CROSS096_SUPERVISOR_AND_V2_TERMINAL_BOUND_READONLY",
            "actual_exit": rc, "actual_status": result["status"], "scope": gate.SCOPE, "segment": gate.SEGMENT,
            "original_queue": queue_ref, "original_plan": entry["plan"], "original_retained_prefix": gate.PREFIX,
            "actual_parent": result["selected_wave32"]["original_parent"], "source_body_opened": False,
            "production_lock_opened": False, "production_started": False, "formal_credit": 0, "refused_cases": negatives}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
