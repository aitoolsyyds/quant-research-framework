"""Re-run the accepted supervisor's private real-process tests for Wave24."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json

import managed as gate

ORIGINAL = gate.frozen.W23 / "verify_managed_private.py"
SHA = "1558f9763295aa8818d7ba52fac9e08dd0ba7aa6a2805e86518d781dbc1feb85"
raw = ORIGINAL.read_bytes()
gate.need(sha256(raw).hexdigest() == SHA, "WAVE23_ACCEPTED_PRIVATE_RUNNER_DRIFT")
text = raw.decode()
gate.need(text.count("import managed as gate") == 1 and text.count('if __name__ == "__main__":') == 1,
          "WAVE23_PRIVATE_TEMPLATE_CONTEXT_DRIFT")
text = text.replace('if __name__ == "__main__":', "if False:").replace("WAVE23_", "WAVE24_").replace("technical_both_complete", "actual_cross16_release")
exec(compile(text, str(ORIGINAL), "exec"))


if __name__ == "__main__":
    with TemporaryDirectory(dir=gate.HERE, prefix="wave24-managed-private-") as tmp:
        folder = Path(tmp).resolve()
        private = run(folder)
        native = gate.runtime()
        gate.need(native["BASELINE"] == (122, 46961532) and native["SAMPLES"] == 5832
                  and native["PERIODS"] == ["202002", "202003"]
                  and native["predecessor"].CHAIN == ["fiscal162.201912.202001",
                       "cross26.00.2016.segment.176_184", "fiscal162.202002.202003"],
                  "WAVE24_REBOUND_ACTUAL_A_B_SCOPE_DRIFT")
        note = folder / "private_final.json"
        note.write_text(json.dumps({"formal_books": {"fixture": "metadata"}}))
        ref = gate.staged_source.pin(note)
        fresh = {"official": {"months": 122, "keys": 46961532}, "capacity": {"headroom_passed": True},
                 "fiscal_predecessor": {"status": "WAVE23_FORMAL122_READBACK_OBSERVED", "final": ref,
                                         "formal_at": "2026-12-08T17:00:00+00:00"},
                 "cross_predecessor": {"status":"CROSS16_ACTUAL_PARENT_A_B_AND_SAME_INODE_CLOSED",
                                         "closed_at": "2026-12-08T16:59:00+00:00"},
                 "inode_observation": {"current_open_pids": [], "same_inode": {}},
                 "formal_books": {"fixture": "metadata"}}
        data = gate.staged_source.read(note) | {
            "formal_receipt": ref, "native_readback": ref, "same_inode_release":ref}
        note.write_text(json.dumps(data))
        fresh["fiscal_predecessor"].update(final=gate.staged_source.pin(note), formal_wait=ref)
        mark(lambda: gate.exact_prior_sequence(fresh), "WAVE24_RECEIPT_TIME_ORDER")
        busy = fresh | {"inode_observation": fresh["inode_observation"] | {"current_open_pids": [123]}}
        mark(lambda: gate.exact_prior_sequence(busy), "WAVE24_ACTUAL_FORMAL122_CROSS16_RELEASE_AND_HEADROOM_REQUIRED")
        foreign = fresh | {"formal_books": {"fixture": "unexpected"}}
        mark(lambda: gate.exact_prior_sequence(foreign), "WAVE24_THREE_BOOK_BASELINE_MOVED_AFTER_WAVE23_HOLD_FOR_COORDINATOR")
        fresh["cross_predecessor"]["closed_at"] = "2026-12-08T17:01:00+00:00"
        ready = gate.exact_prior_sequence(fresh)
        gate.need(ready["cross_release_at"] == fresh["cross_predecessor"]["closed_at"],
                  "WAVE24_CROSS16_RELEASE_MUST_BOUND_ORDER_START")
        private["testcases"] = {"correct_order": True, "reversed": "refused",
                                "different_formal_books": "refused", "live_lease": "refused"}
    print(json.dumps(private, indent=2))
