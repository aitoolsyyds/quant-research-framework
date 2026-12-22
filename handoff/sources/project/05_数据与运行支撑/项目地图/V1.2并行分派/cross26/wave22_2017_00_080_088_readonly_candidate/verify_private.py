"""Check original-row scope, real prior receipts and rejection paths without production."""
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight as P


def refused(names, name, function, message):
    try:
        function()
    except (ValueError, OSError) as issue:
        P.need(message in str(issue), "UNEXPECTED_REFUSAL:" + name)
        names[name] = str(issue)
    else:
        raise AssertionError("PRIVATE_REFUSAL_MISSING:" + name)


if __name__ == "__main__":
    P.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATED_READ_ONLY_REQUIRED")
    sys.addaudithook(P.fence)
    report, code = P.assessment()
    P.need(code in (0, 75) or code == 2 and report["status"] == "HOLD_WAVE31_ACTUAL_PARENT_NONZERO_PRESERVE",
           "ORIGINAL_PREDECESSOR_READBACK_FAILED")
    scope = report["frozen"]
    P.need((scope["ordinal_in_original_queue"], scope["prior_keys"], scope["prior_HELD"]) == (6, 80964, 104),
           "ORIGINAL_FIVE_SEGMENT_PREFIX_CHANGED")
    fiscal, value, cross, prior, released, inode = P.C.upstream()
    old = P.W21.with_name("wave20_2017_00_048_056_readonly_candidate")
    old_receipt = P.pin(old / "controller_live_wait_001/TERMINAL.stdout")
    result = {}
    refused(result, "older_actual_cross_readback", lambda: P.actual_cross(
        fiscal, value, old_receipt, P.exact(old_receipt), released, inode), "ORIGINAL_064_V2_OR_FORMAL_ANCESTRY_CHANGED")
    refused(result, "wrong_retained_digest", lambda: P.sealed(
        Path(cross["path"]), "0" * 64), "EXACT_RETAINED_SOURCE_HASH_REQUIRED")
    refused(result, "raw_market_body", lambda: P.fence("open", (P.HERE / "market.parquet", "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN")
    refused(result, "production_lock", lambda: P.fence("open", (P.O.LOCK, "r", 0)),
            "LOCK_OR_MARKET_BODY_FORBIDDEN")
    refused(result, "scheduler", lambda: P.fence("subprocess.Popen", ()),
            "WAVE22_NO_PROCESS_START_IN_READONLY_PREVIEW")
    print(json.dumps({"status": "READONLY_ORIGINAL_080_PLAN_AND_REFUSALS_VERIFIED",
                      "cases": result, "observed_status": report["status"],
                      "production_lock_opened": False, "formal_credit": 0}, ensure_ascii=False, indent=2))
