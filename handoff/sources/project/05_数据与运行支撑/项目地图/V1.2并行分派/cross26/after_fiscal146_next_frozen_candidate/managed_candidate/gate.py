"""Bind the read-only tenth segment preflight to the existing Cross26 supervisor."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PRECHECK_SHA = "c66624442edef95ff78cc2c486f20f5c398be92c3d23778c1f61cf302339806c"
source = HERE.parent / "preflight.py"

if source.resolve() != source or sha256(source.read_bytes()).hexdigest() != PRECHECK_SHA:
    raise ValueError("EXACT_CROSS144_PREFLIGHT_CHANGED")

spec = spec_from_file_location("_exact_cross144_preflight", source)
P = module_from_spec(spec)
spec.loader.exec_module(P)

OLD = P.OLD
SCOPE, SEGMENT = P.QUEUED_SCOPE, P.SEGMENT
FISCAL_BOARD, FISCAL_FINAL = P.FISCAL_BOARD, P.FINAL
LOCK, PROJECT, ACTIVE_JOURNAL, YEAR_QUEUE, QUEUE_SHA, READY = (
    OLD.LOCK, OLD.PROJECT, OLD.ACTIVE_JOURNAL, OLD.YEAR_QUEUE, OLD.QUEUE_SHA, OLD.READY)
O, zero, need = OLD.O, OLD.zero, OLD.need
SECOND_OWNER, THIRD_OWNER, FOURTH_OWNER, FIFTH_OWNER, SIXTH_OWNER, SEVENTH_OWNER = (
    OLD.SECOND_OWNER, OLD.THIRD_OWNER, OLD.FOURTH_OWNER, OLD.FIFTH_OWNER, OLD.SIXTH_OWNER, OLD.FUTURE_OWNER)
EIGHTH_OWNER = OLD.R.R.OWNER_ROOT / OLD.R.R.OWNER_PATTERN.format(part=P.PRE.PRE.SEGMENT)
NINTH_OWNER = P.PRE.OWNER
FUTURE_OWNER = P.OWNER


def assessment(live=False):
    report, rc = P.main(live)
    frozen = report["manifest"]
    previous_slot = P.READ(P.SEALED(P.PREVIOUS / "SLOT-attempt-001.json",
                                  "1286c8e3414f765a4637f20e645bd43e825e3a50e3a13c211f987e0342f77f8e"))
    book_keys = {key: Path(ref["path"]).name for key, ref in previous_slot["current_bookkeeping"].items()}
    authority = report.get("actual_fiscal146_predecessor")
    pair = report["actual_day10_month43"]
    if authority is None:
        predecessor = {"status": report["status"], "missing_actual_receipts": report["missing_actual_receipts"],
                       "actual_day10_month43": pair, "actual_fiscal56_running": report.get("actual_fiscal56_running")}
    else:
        predecessor = {"status": P.FISCAL_OK if rc == 0 else report["status"],
                       "observed_open_pids": report["observed_openers"],
                       "refs": {"same_inode_release": authority["same_inode_release"], "fiscal146": authority, "day10_month43": pair},
                       "actual_formal_wait": authority["actual_formal_wait"], "original_AB": authority["actual_AB"],
                       "released_at": authority["released_at"], "formal_at": authority["formal_at"]}
    return {"scope": SCOPE, "segment": SEGMENT, "status": report["status"], "issued": False,
            "production_started": False, "production_lock_opened": False, "formal_write": False,
            "raw_or_prepared_numeric_body_opened": False, "formal_credit": 0,
            "exact_segment": frozen["exact_segment"], "original_queue": frozen["original_queue"],
            "original_release": frozen["original_release"], "native_template": frozen["native_template"],
            "actual_cross26_previous": report["actual_cross26_previous"], "production_inode_metadata": report["production_inode_metadata"],
            "current_bookkeeping": {key: report["current_books"][name] for key, name in book_keys.items()},
            "formal_axis": report["formal_axis"], "capacity": report["capacity"], "owner_check": report["owner_check"],
            "historical_owners": {"suspect": [], "future_owner_exists": FUTURE_OWNER.exists()},
            "wave35_priority_predecessors": predecessor}, rc


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller-live", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_READ_ONLY_GATE")
    try:
        report, code = assessment(live=args.controller_live)
    except (OSError, ValueError, KeyError, TypeError, AssertionError, IndexError, AttributeError) as error:
        report, code = {"status": "REFUSED_READONLY_PRESERVE", "reason": str(error), "formal_credit": 0}, 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(code)
