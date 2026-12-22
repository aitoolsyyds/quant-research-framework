"""The actual Fiscal142/Cross112 cutoff for the original next daily and monthly heads."""
import argparse
import ast
import json
from pathlib import Path
from types import SimpleNamespace
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from preflight import FINAL, FINAL_SHA, LANES, PRIOR, load, selected

CROSS = LANES / "cross26/after_fiscal142_next_frozen_candidate/managed_candidate"
ATTEMPT = CROSS / "attempt-001"
GATE_SHA = "a47138ae8a50fd151ad1f60289971e454c8dde965c6503d8d2e3b344d9bfc25a"
READER_SHA = "fe68b50270db7ce37d37d91629573e99581b9e03b3b324711548f4153676db2c"
OLD_RECEIVER_SHA = "4251a395de72ded20d567dfda8fd972bacbc24240e07bac9ce0de74a83d10ece"
PROOFS = {
    "QUEUE_SCAN.json": "a97bba20f776a753175d4d3ba34f81cc46a650ba5eedae0ace9c736895f54ccd",
    "DAILY_PREFLIGHT.json": "4965e4cbb201d11b5821bd0567fe31d0361301599de5fd7f35f5492c2505f105",
    "MONTH_PREFLIGHT.json": "e0b9870553500cebaa3df7e7c1d07317e4403e7af644ff51864f1e8852641520",
    "BOARD": "e8314394bbf5b2fd245f803fdfe84c181b4955521511e07495825a96715d024b",
}


def terminal_reader(verify):
    path = PRIOR / "custody.py"
    verify(path, OLD_RECEIVER_SHA)
    source = path.read_text()
    parts = [node for node in ast.parse(source).body
             if isinstance(node, ast.FunctionDef) and node.name == "cross_receipts"]
    clause = ast.get_source_segment(source, parts[0])
    for old, new, width in (
        ("096_104", "112_120", 2),
        ("CROSS096_", "CROSS112_", 4),
        ("FISCAL140", "FISCAL142", 2),
        ("15392", "15028", 2),
        ('["fiscal140"]', '["fiscal142"]', 1),
        ('["wave32_fiscal_formal"]', '["wave33_fiscal_formal"]', 1),
        ('["wave32_fiscal_release"]', '["wave33_fiscal_release"]', 1),
    ):
        if clause.count(old) != width:
            raise ValueError("EXACT_PREVIOUS_INDEPENDENT_CROSS_READBACK_SITE_DRIFT:" + old)
        clause = clause.replace(old, new)
    env = {"ATTEMPT": ATTEMPT, "CROSS": CROSS, "READER_SHA": READER_SHA, "Path": Path}
    exec(compile(clause, str(path), "exec"), env)
    return env["cross_receipts"]


def actual_fiscal(book_refs, joint, cross_gate, gate):
    original = cross_gate.P
    inode = gate.O.same_inode()
    frozen = original.next_manifest(gate)
    previous = original.retained_prefix(gate, inode, frozen)
    current = original.selected_fiscal_launch(gate, previous, inode)
    gate.need(current["joint"] == joint and current["current_books_at_admission"] == gate.exact(joint)["formal_books"],
              "EXACT_DAY910_MONTH668_BEFORE_ORIGINAL_FISCAL54_REQUIRED")
    watched = {"actual_fiscal_parent_wait": original.FISCAL_BOARD / "WAIT.json",
               "actual_fiscal_terminal": original.FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json",
               "actual_fiscal_release": original.FISCAL_BOARD / "SAME_INODE_RELEASE.json",
               "actual_fiscal142_formal": original.FINAL}
    if watched["actual_fiscal_parent_wait"].is_file():
        waited = gate.exact(gate.pin(watched["actual_fiscal_parent_wait"]))
        gate.O.parent(waited)
        gate.need(waited["pid"] == current["original_parent_pid"] and waited["launch"] == current["parent"],
                  "EXACT_WAVE33_ACTUAL_PARENT_WAIT_REQUIRED")
    missing = {key: str(path) for key, path in watched.items() if not path.is_file()}
    if missing:
        gate.need(book_refs == current["current_books_at_admission"], "CURRENT_AXIS_MOVED_BEFORE_EXACT_FISCAL142")
        return None, inode, current, missing
    fiscal = original.final_fiscal_gate(gate, previous, inode, book_refs)
    return fiscal, inode, current, {}


def run(independent, digest):
    cross_gate = load(CROSS / "gate.py", GATE_SHA, "_selected_exact_cross112_gate")
    gate = cross_gate.OLD
    sys.addaudithook(gate.fence)
    cross_receipts = terminal_reader(gate.sealed)
    check_gate = SimpleNamespace(**(vars(gate) | {"SEGMENT": cross_gate.SEGMENT}))
    refs = {name: gate.sealed(HERE / "readback-001" / name, sha) for name, sha in PROOFS.items() if name != "BOARD"}
    board_ref = gate.sealed(HERE / "ACTUAL_DAY09_BOARD_001.json", PROOFS["BOARD"])
    q, day, month = [gate.exact(refs[name]) for name in ("QUEUE_SCAN.json", "DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json")]
    board = gate.exact(board_ref)
    scopes = list(selected(q, gate.need))
    gate.need(scopes == [day["scope"], month["scope"]] == ["other39-daily6.09.2024", "month61.36.2019"]
              and day["queue"] == month["queue"] == refs["QUEUE_SCAN.json"]
              and (day["frozen"]["keys"], day["frozen"]["samples"], month["frozen_B"]["full_keys"],
                   month["frozen_B"]["sample_keys"]) == (63150, 72, 28304, 1464)
              and board["scope"] == scopes[0] and board["actual_day09_request_issued"] is False
              and board["quote_payload_opened"] is False, "EXACT_DAY09_MONTH36_READONLY_PROOFS_REQUIRED")
    joint = gate.sealed(FINAL, FINAL_SHA)
    before = gate.exact(joint)
    gate.need(q["formal_three_books"] == before["formal_books"], "QUEUE_SCOPE_PROOF_MUST_BIND_ACTUAL_140_910_668")
    books = {name: gate.pin(Path(ref["path"])) for name, ref in before["formal_books"].items()}
    fiscal, inode, launching, missing = actual_fiscal(books, joint, cross_gate, gate)
    base = {"pair": scopes, "actual_live_books": books, "queue_scope_proofs": refs | {"board": board_ref},
            "day910_month668_actual_formal": joint, "fiscal54_actual_launch": launching, "inode_metadata": inode,
            "production_started": False, "production_lock_opened": False, "formal_written": False, "issued": False}
    if fiscal is None:
        return base | {"status": "WAIT_ACTUAL_FISCAL142_PARENT_A_B_RELEASE_AND_FORMAL",
                       "missing": missing}, 75
    release, code = cross_receipts(check_gate, fiscal, inode, independent, digest)
    status = ("ACTUAL_FISCAL142_CROSS112_READY_FOR_ORIGINAL_COORDINATOR" if code == 0 else
              "WAIT_ACTUAL_CROSS112_PARENT_A_B_AND_SAME_INODE_RELEASE" if "missing" in release else
              "WAIT_ORIGINAL_CONTROLLER_INDEPENDENT_CROSS112_READBACK")
    return base | {"status": status, "fiscal142": fiscal, "cross112": release}, code


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cross-readback", type=Path)
    parser.add_argument("--cross-readback-sha")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        parser.error("use isolated read-only runtime")
    if (args.cross_readback is None) != (args.cross_readback_sha is None):
        parser.error("supply both the actual independent terminal path and its digest")
    try:
        report, status = run(args.cross_readback, args.cross_readback_sha)
    except (ValueError, TypeError, AssertionError, OSError, KeyError, IndexError, AttributeError) as problem:
        report, status = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(problem)}, 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(status)
