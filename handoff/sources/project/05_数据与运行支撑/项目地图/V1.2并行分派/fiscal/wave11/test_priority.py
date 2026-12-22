"""Exercise the reservation gate with private later-lane fixtures and the real daily proof."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import run_pair as pair

A = pair.A


def wire(path, data):
    path.write_text(json.dumps(data) + "\n")
    return A.pin(path)


def main():
    private = Path(tempfile.mkdtemp(prefix="priority-check-", dir=pair.HOME))
    tech, cross = private / "tech", private / "cross"
    tech.mkdir()
    cross.mkdir()
    lock = A.HEAVY.stat()
    start = datetime.now(timezone.utc)
    timestamp = lambda seconds: (start + timedelta(seconds=seconds)).isoformat()
    tech_events = [{"event": "LOCK_ACQUIRED", "pid": pair.TECH_PID, "at": timestamp(0),
                    "device": lock.st_dev, "inode": lock.st_ino}]
    tech_events.append({"event": "ALL_READ_BACK", "at": timestamp(60)})
    tech_events.append({"event": "LEAVING_LOCK_CONTEXT", "at": timestamp(61)})
    for native in (186819, 188803):
        out = tech / f"2010_03_{native}"
        out.mkdir()
        wire(out / "READBACK.json", {"record": {"native": native},
                                     "structure_differences": 0, "numeric_differences": 0})
        tech_events.append({"event": "CANDIDATE_READBACK", "native": native})
    trace = tech / "TRIALS.jsonl"
    trace.write_text("".join(json.dumps(event) + "\n" for event in tech_events))
    cross_admit = cross / "LOCK_ACQUIRED.json"
    admission = {"pid": pair.CROSS_PID, "scope": pair.CROSS_SCOPE, "device": lock.st_dev, "inode": lock.st_ino}
    exits = {phase: {"exit": wire(cross / f"{phase}.exit.json",
             {"native_exit": 0, "source": "OWN_SUBPROCESS_WAIT"})} for phase in ("compute","check")}
    report = cross / "RESULT.json"

    def completion(second):
        ref = wire(cross_admit, admission | {"at":timestamp(second)})
        wire(report, {"task":pair.CROSS_SCOPE, "status":"ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED",
                      "formal_ledger_writes":0,"evidence":{"new_keys":15808,"new_samples":16,
                      "admission":ref,"native":exits}})

    with patch.multiple(pair, TECH=tech, CROSS=cross):
        with patch.object(A,"process_identity",return_value=None):
            assert pair.prerequisites()["ready"] is False
            completion(45)
            try:
                pair.prerequisites()
            except AssertionError:
                pass
            else:
                raise AssertionError("accepts cross acquisition before technical release")
            completion(66)
            assert pair.prerequisites()["ready"] is True
        with patch.object(A,"process_identity",side_effect=lambda pid: (pid,"fixture") if pid==pair.CROSS_PID else None):
            assert pair.prerequisites()["ready"] is False
    print("PRIVATE_PRIORITY_FIXTURES_PASSED_NO_PRODUCTION_LOCK",private)


if __name__ == "__main__":
    main()
