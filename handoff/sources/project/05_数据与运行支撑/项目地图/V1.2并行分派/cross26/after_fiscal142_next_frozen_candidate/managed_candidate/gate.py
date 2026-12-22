"""Expose the exact read-only 112_120 gate to the accepted Cross096 supervisor."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PRECHECK = HERE.parent / "preflight.py"
PRECHECK_SHA = "093deb4c5f79b074abdf67e9ce316807687743ea6f06a07d49fc336f6583a354"


def load(path, sha, name):
    body = path.read_bytes()
    if path.resolve() != path or sha256(body).hexdigest() != sha:
        raise ValueError("CROSS112_FROZEN_ADMISSION_SOURCE_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


P = load(PRECHECK, PRECHECK_SHA, "_cross112_exact_readonly_source")
OLD = P.load(P.HISTORICAL / "gate.py", P.OLD_GATE_SHA, "_cross112_prior_supervisor_paths")
SCOPE, SEGMENT = P.SCOPE, P.SEGMENT
FISCAL_BOARD, FISCAL_FINAL = P.FISCAL_BOARD, P.FINAL
LOCK, PROJECT, ACTIVE_JOURNAL, YEAR_QUEUE, QUEUE_SHA, READY = (
    OLD.LOCK, OLD.PROJECT, OLD.ACTIVE_JOURNAL, OLD.YEAR_QUEUE, OLD.QUEUE_SHA, OLD.READY)
O, zero, need = OLD.O, OLD.zero, OLD.need
SECOND_OWNER, THIRD_OWNER, FOURTH_OWNER, FIFTH_OWNER, SIXTH_OWNER, SEVENTH_OWNER = (
    OLD.SECOND_OWNER, OLD.THIRD_OWNER, OLD.FOURTH_OWNER, OLD.FIFTH_OWNER, OLD.SIXTH_OWNER, OLD.FUTURE_OWNER)
FUTURE_OWNER = OLD.R.R.OWNER_ROOT / OLD.R.R.OWNER_PATTERN.format(part=SEGMENT)
FISCAL_READY = "ORIGINAL_WAVE33_FORMAL142_AND_SEVEN_CROSS_RELEASES_VERIFIED"
PREVIOUS_SLOT = P.HISTORICAL / "SLOT-attempt-001.json"
PREVIOUS_SLOT_SHA = "9e64f64c707fabd9962b12c542f625af0db2099b6217aba138e0db118b01ee6b"


def assessment(live=False):
    result, rc = P.main(live=live)
    frozen = result["manifest"]
    prior_slot = OLD.exact(OLD.sealed(PREVIOUS_SLOT, PREVIOUS_SLOT_SHA))
    signed_names = {key: Path(ref["path"]).name for key, ref in prior_slot["current_bookkeeping"].items()}
    book_refs = {key: result["current_books"][name] for key, name in signed_names.items()}
    authority = result.get("actual_fiscal142_predecessor")
    if authority is None:
        # The waiting branch supplies only observed metadata and missing paths.
        predecessors = {"status": result["status"], "missing_actual_receipts": result["still_required_real_receipts"]}
    else:
        status = FISCAL_READY if rc == 0 else result["status"]
        predecessors = {"status": status, "observed_open_pids": result["observed_openers"],
                        "refs": {"same_inode_release": authority["same_inode_release"], "fiscal142": authority},
                        "actual_formal_wait": authority["actual_formal_wait"], "original_AB": authority["actual_AB"],
                        "released_at": authority["released_at"], "formal_at": authority["formal_at"]}
    owner = result["owner_check"]
    return {"scope": SCOPE, "segment": SEGMENT, "status": result["status"],
            "issued": False, "production_started": False, "production_lock_opened": False, "formal_write": False,
            "raw_or_prepared_numeric_body_opened": result["raw_or_prepared_numeric_body_opened"], "formal_credit": 0,
            "exact_segment": frozen["exact_segment"], "original_queue": frozen["original_queue"],
            "original_release": frozen["original_release"], "native_template": frozen["native_template"],
            "actual_cross26_previous": result["seven_actual_prefix"], "fiscal54_actual_launch": result["fiscal54_actual_launch"],
            "production_inode_metadata": result["production_inode_metadata"], "current_bookkeeping": book_refs,
            "formal_axis": result["formal_axis"], "capacity": {"free_bytes": result["capacity"]["free_bytes"],
            "minimum_bytes": result["capacity"]["original_minimum"]}, "owner_check": owner,
            "historical_owners": {"suspect": [], "future_owner_exists": Path(owner["expected_owner"]).exists()},
            "wave33_priority_predecessors": predecessors}, rc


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
