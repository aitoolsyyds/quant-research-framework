"""Identify the real prior transaction donor while keeping the new pair's formal paths inactive."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from contract import HERE, MONTHLY, PAIR, need, pin, read_pin
from fiscal_gate import no_shared_access

DONOR = MONTHLY / "after_day906_month664_original_queue_candidate/managed_wiring/adoption_candidate"
DONOR_RELEASE_SHA = "4651e30790c7876bce5a6130de839663a41015885dd3ff94ef6d0436bf423cc7"
JOB = HERE / "controller_runs/day05-month29-after-cross064-072-retry002"


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_FORMAL_PREVIEW_REQUIRED")
    no_shared_access()
    previous = pin(DONOR / "RELEASE.json")
    release = read_pin(previous)
    need(previous["sha256"] == DONOR_RELEASE_SHA
         and release["scope"] == ["other39-daily6.04.2024", "month61.43.2018"],
         "EXACT_PRIOR_FORMAL_TRANSACTION_DONOR_CHANGED")
    for name, ref in release["members"].items():
        need(pin(DONOR / name) == ref, "ORIGINAL_FORMAL_DONOR_MEMBER_CHANGED")
    expected = {name: JOB / f"{name}.json" for name in ("WAIT", "SAME_INODE_RELEASE", "NATIVE_TERMINAL_READBACK")}
    flags = {name: path.is_file() for name, path in expected.items()}
    return {"status": "WAIT_ACTUAL_DAILY05_MONTH29_TERMINAL_BEFORE_NEW_FORMAL_REVIEW" if not all(flags.values())
                      else "ACTUAL_PAIR_RECEIPT_PATHS_PRESENT_AWAIT_INDEPENDENT_NEW_FORMAL_REVIEW",
            "pair": PAIR, "actual_receipt_paths_present": flags, "donor": previous,
            "donor_supported_order": ["gate", "review", "plan", "post-once", "final-readback"],
            "donor_supports_recovery_only_after_actual_failed_post": "post-resume",
            "formal_event_order": [PAIR[1], PAIR[0]], "new_formal_scope_rebinding_required": True,
            "formal_outputs_created": False, "formal_write": False, "production_lock_opened": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
    raise SystemExit(75)
