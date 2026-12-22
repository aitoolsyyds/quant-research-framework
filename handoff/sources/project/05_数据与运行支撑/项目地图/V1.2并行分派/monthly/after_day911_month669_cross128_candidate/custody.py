"""Read actual Fiscal144 and Cross128 custody for the next frozen daily/month pair."""
import argparse
import ast
import json
from pathlib import Path
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from preflight import FINAL, FINAL_SHA, LANES, load

CROSS = LANES / "cross26/after_fiscal144_next_frozen_candidate/managed_candidate"
ATTEMPT = CROSS / "attempt-001"
GATE_SHA = "3bb2a548ab2493b684f5f248250512b31bddd5ccc42229ff82f08956c610d93c"
READER_SHA = "5e8e159805fc3dccb5ec354eda31de7948041100e83ae4b6dfbdde6ca8359584"
CUSTODY_DONOR = HERE.with_name("next_after_day909_month667_candidate") / "custody.py"
DONOR_SHA = "4251a395de72ded20d567dfda8fd972bacbc24240e07bac9ce0de74a83d10ece"


def terminal_reader(verify):
    verify(CUSTODY_DONOR, DONOR_SHA)
    source = CUSTODY_DONOR.read_text()
    node = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "cross_receipts")
    code = ast.get_source_segment(source, node)
    for prior, new, count in (
        ("096_104", "128_136", 2), ("CROSS096_", "CROSS128_", 4),
        ("FISCAL140", "FISCAL144", 2), ("15392, 18", "15028, 10", 2),
        ('["fiscal140"]', '["fiscal144"]', 1), ('["wave32_fiscal_formal"]', '["wave34_fiscal_formal"]', 1),
        ('["wave32_fiscal_release"]', '["wave34_fiscal_release"]', 1),
    ):
        if code.count(prior) != count:
            raise ValueError("EXACT_NATIVE_CROSS128_RECEIVER_SITE_CHANGED:" + prior)
        code = code.replace(prior, new)
    binding = {"ATTEMPT": ATTEMPT, "CROSS": CROSS, "READER_SHA": READER_SHA, "Path": Path}
    exec(compile(code, str(CUSTODY_DONOR), "exec"), binding)
    return binding["cross_receipts"]


def actual_fiscal(books, joint, cross_gate, original):
    cross = cross_gate.P
    inode = original.O.same_inode()
    q = cross.frozen_manifest()
    retained, preceding_fiscal = cross.retained_prefix(q, inode)
    day_month = cross.pair_receipts(inode, retained["eighth_segment"], preceding_fiscal)
    original.need(day_month["formal"] == joint and day_month["books"] == original.exact(joint)["formal_books"],
                  "EXACT_DAY911_MONTH669_BASELINE_REQUIRED")
    roots = {"actual_fiscal_parent_wait": cross.FISCAL_BOARD / "WAIT.json",
             "actual_fiscal_terminal": cross.FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json",
             "actual_fiscal_release": cross.FISCAL_BOARD / "SAME_INODE_RELEASE.json",
             "actual_fiscal144_formal": cross.FINAL, "publisher": cross.PUBLISHER}
    watched = dict(roots) | {"actual_fiscal_parent_launch": cross.FISCAL_BOARD / "LAUNCH.json",
                             "actual_fiscal_A_launch": cross.FISCAL_RUN / "compute.launch.json",
                             "actual_fiscal_A_identity": cross.FISCAL_RUN / "compute.identity.json",
                             "actual_fiscal_admission": cross.FISCAL_RUN / "admission.json",
                             "actual_fiscal_stage": cross.ATTEMPT / "STAGING.json",
                             "actual_fiscal_order": cross.ATTEMPT / "CONTROLLER_ORDER.json"}
    missing = {key: str(path) for key, path in watched.items() if not path.is_file()}
    launched = None
    if not any(key not in roots for key in missing):
        launched = cross.fiscal_running(inode, retained["eighth_segment"], day_month)
    if roots["actual_fiscal_parent_wait"].is_file():
        wait = original.exact(original.pin(roots["actual_fiscal_parent_wait"]))
        original.O.parent(wait)
        original.need(launched and wait["launch"] == launched["original_parent"] and wait["pid"] == launched["parent_pid"],
                      "FISCAL144_MUST_FOLLOW_ACTUAL_PARENT_LAUNCH")
    if missing:
        return None, inode, launched, missing
    accepted = cross.fiscal_final(launched, inode, books)
    original.O.timestamps(day_month["formal_at"], original.exact(launched["original_parent"])["at"],
                          accepted["released_at"], accepted["formal_at"])
    return accepted, inode, launched, {}


def run(independent=None, digest=None):
    gate = load(CROSS / "gate.py", GATE_SHA, "_cross128_exact_pending_gate")
    original = gate.OLD
    sys.addaudithook(gate.P.fence)
    joint = original.sealed(FINAL, FINAL_SHA)
    book_refs = {name: original.pin(Path(ref["path"])) for name, ref in original.exact(joint)["formal_books"].items()}
    fiscal, inode, current, missing = actual_fiscal(book_refs, joint, gate, original)
    initial = {"pair": ["other39-daily6.10.2024", "month61.43.2019"], "prior_pair": joint,
               "fiscal55_actual_launch": current, "missing_fiscal_receipts": missing, "shared_lock": inode,
               "production_started": False, "production_lock_opened": False, "formal_written": False}
    if fiscal is None:
        cross_paths = {"parent_wait": ATTEMPT / "WAIT.json", "native_terminal": ATTEMPT / "NATIVE_TERMINAL_READBACK.json",
                       "release": ATTEMPT / "SAME_INODE_RELEASE.json"}
        return initial | {"status": "WAIT_ACTUAL_FISCAL144_AND_CROSS128",
                          "missing_cross_receipts": {name: str(path) for name, path in cross_paths.items() if not path.is_file()},
                          "independent_cross128_readback_bound": False}, 75
    receiver = terminal_reader(original.sealed)
    result, rc = receiver(SimpleNamespace(**(vars(original) | {"SEGMENT": gate.SEGMENT})),
                          fiscal, inode, independent, digest)
    status = "ACTUAL_FISCAL144_CROSS128_READY" if rc == 0 else "WAIT_ACTUAL_CROSS128_TERMINALS_AND_INDEPENDENT"
    return initial | {"status": status, "fiscal144": fiscal, "cross128": result}, rc


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cross-readback", type=Path)
    parser.add_argument("--cross-readback-sha")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        parser.error("use original isolated read-only runtime")
    if (args.cross_readback is None) != (args.cross_readback_sha is None):
        parser.error("supply the actual independent receipt and SHA together")
    try:
        output, code = run(args.cross_readback, args.cross_readback_sha)
    except (ValueError, OSError, KeyError, TypeError, IndexError, AttributeError, AssertionError) as failure:
        output, code = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(failure)}, 2
    print(json.dumps(output, ensure_ascii=False, indent=2))
    raise SystemExit(code)
