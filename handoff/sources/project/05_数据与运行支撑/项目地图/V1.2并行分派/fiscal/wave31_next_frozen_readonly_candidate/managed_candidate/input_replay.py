"""Run the same original D111 task-52 no-write checks against 136/908/666."""

import importlib.util
import json
from hashlib import sha256
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
INPUT = HERE.parent / "preflight.py"
INPUT_SHA = "11f7d3be6802abc9522c4c71ea308d182ea2620cfedf1dd49efeee299d73e50f"
FROZEN_SHA = "bb1a6690d1511df34be8e894aad87655f25c4914cd0938bab633aaf222a63a45"


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    assert INPUT.resolve() == INPUT and sha256(INPUT.read_bytes()).hexdigest() == INPUT_SHA
    spec = importlib.util.spec_from_file_location("_wave31_frozen_native_metadata", INPUT)
    scope = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(scope)
    scope.AXES |= {"OTHER39_daily6_formal_axis_current": (908, 54214608),
                   "MONTH61_formal_axis_current": (666, 19173093)}
    donor = scope.bind(scope.BATCH / "preflight.py", "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1",
                       "_wave31_donor_readonly")
    frozen = donor.exact(donor.pin(HERE.parent / "ACTUAL_PREFLIGHT_V2.json", FROZEN_SHA))
    draft = donor.exact(frozen["original_Wave29_manifest_and_licenses"])
    donor.metadata_guard({Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]})
    checker_ref = frozen["original_checker"]
    checker, _ = donor.load(Path(checker_ref["path"]), checker_ref["sha256"], "_actual_task52_readonly")
    checker.check_bookmarks = scope.bookmarks
    checked = checker.record(scope.TASK)
    refs = checked["formal_books_unchanged"]
    accepted = scope.bookmarks(donor.exact(refs[scope.BOOKS["progress"]]))
    task, queue = scope.verify_queue(donor, checker, draft, checked, accepted)
    native = scope.original_months(donor, checker, draft, checked, task)
    for field in ("queue", "native", "scheduler", "existing_output_absent", "existing_attempt_absent"):
        observed = {"queue": queue, "native": native, "scheduler": checked["scheduler"],
                    "existing_output_absent": checked["original_output_absent"],
                    "existing_attempt_absent": checked["original_attempt_absent"]}[field]
        assert observed == frozen[field], f"TASK52_FROZEN_PREVIEW_DRIFT:{field}"
    print(json.dumps(checked, ensure_ascii=False))


if __name__ == "__main__":
    main()
