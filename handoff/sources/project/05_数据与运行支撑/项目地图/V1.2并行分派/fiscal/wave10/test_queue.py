"""Exercise scope and order checks against private synthetic receipts."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import run_pair as pair


def wire(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False) + "\n")
    return pair.A.pin(path)


def trace(path, rows):
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))


def main():
    home = Path(tempfile.mkdtemp(prefix="queue-test-", dir=pair.HOME))
    tech, month = home / "technical", home / "monthly"
    run = month / pair.MONTH_SCOPE
    tech.mkdir()
    run.mkdir(parents=True)
    fixture_lock = home / "fixture.lock"
    fixture_lock.touch()
    props = fixture_lock.stat()
    stamp = datetime.now(timezone.utc)
    acquired = {"event": "LOCK_ACQUIRED", "at": stamp.isoformat(), "pid": pair.TECH_PID,
                "identity": [pair.TECH_PID, "fixture"], "device": props.st_dev, "inode": props.st_ino}
    left = {"event": "LEAVING_LOCK_CONTEXT", "at": (stamp + timedelta(seconds=10)).isoformat()}
    native_rows = []
    for native in (123971, 124483):
        ref = wire(tech / f"{native}.json", {"record": {"native": native, "keys": 79632}})
        native_rows.append({"event": "CANDIDATE_READBACK", "native": native, "evidence": ref})
    activity = month / "ACTIVITY.jsonl"
    monthly = {"event": "SHARED_HEAVY_LOCK_ACQUIRED", "scope": pair.MONTH_SCOPE,
               "at": (stamp + timedelta(seconds=12)).isoformat(), "device": props.st_dev,
               "inode": props.st_ino}
    monthly_refs = {key: wire(run / f"{key}.json", {"fixture": key})
                    for key in ("B_receipt", "B_report", "year_readset")}
    verified = {"status": "PASS", "scope": pair.MONTH_SCOPE, "B_summary": {"full_keys": 22631,
                "sample_keys": 1464, "differences": {"structure": 0, "sample": 0}}, **monthly_refs}
    tr = tech / "TRIALS.jsonl"
    with patch.multiple(pair, TECH=tech, MONTH=month, MONTH_RUN=run), patch.multiple(
        pair.A, HEAVY=fixture_lock, process_identity=lambda _pid: None
    ):
        trace(tr, [acquired])
        assert pair.prerequisites()["ready"] is False
        trace(tr, [acquired, *native_rows, {"event": "ALL_READ_BACK"}, left])
        assert pair.prerequisites()["ready"] is False
        wire(run / "VERIFIED.json", verified)
        assert pair.prerequisites()["ready"] is False
        trace(activity, [monthly | {"at": stamp.isoformat()}])
        try:
            pair.prerequisites()
        except AssertionError:
            pass
        else:
            raise AssertionError("accepted monthly receipt from before technical lock release")
        trace(activity, [monthly])
        assert pair.prerequisites()["ready"] is True
    print("FIVE_QUEUE_CASES_PRIVATE_FIXTURE_ONLY", home)


if __name__ == "__main__":
    main()
