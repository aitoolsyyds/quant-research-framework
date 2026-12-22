"""Replay the legacy score handoff verification without rewriting its archived receipts."""

import json
from pathlib import Path
import sys


def main():
    source, destination = map(Path, sys.argv[1:])
    if source.resolve(strict=True) != destination.resolve(strict=True):
        raise ValueError("The old batch path is not bound to the verified copy")
    handoff = source.parent.parent
    sys.path.insert(0, str(handoff))
    import verify_handoff

    old_result = json.loads((handoff / "verification_run.json").read_text())
    assert verify_handoff.sha(handoff / "verify_handoff.py") == old_result["verification_code_sha256"]
    writes = {}

    def collect(path, data):
        if path.parent not in (handoff, handoff / "audit") or path in writes:
            raise ValueError(f"Unexpected legacy verifier output {path}")
        writes[path] = data

    verify_handoff.dump = collect
    verify_handoff.verify(handoff / "export")
    batch = writes[handoff / "audit/batch_readback.json"]
    labels = writes[handoff / "audit/label_independence_audit.json"]
    examples = writes[handoff / "audit/real_score_crosschecks.json"]
    old_summary = json.loads(old_result["stdout_summary"])
    assert len(batch["batches"]) == old_summary["batches"] == 384
    assert batch["rows"] == old_summary["rows"] == 865408
    assert labels["score_horizon_pairs_with_nonvalid_future_labels_preserved"] == old_summary["retained_nonvalid_label_score_horizon_pairs"]
    assert len(examples["examples"]) == old_summary["real_score_examples"] == 12
    assert batch["consumer_acceptance"] == "WAIT"


if __name__ == "__main__":
    main()
