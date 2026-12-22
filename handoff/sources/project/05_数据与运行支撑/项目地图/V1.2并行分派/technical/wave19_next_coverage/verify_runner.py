"""Verify the live pending handoff and original cold execution without starting a worker."""
from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import run

P, WORK = run.P, run.WORK
old = WORK.with_name("wave18_next_coverage")
protected = [run.PROTOCOL, old / "TRIALS.jsonl", run.prepare.RESULT, run.prepare.PLAN, *[
    run.launch.configure(native) / "PREFLIGHT.json" for native in run.launch.CANDIDATES]]
hashes = [P.pin(path) for path in protected]


def read_only(event, args):
    if event == "open":
        path, _, flags = args
        if isinstance(path, (str, bytes)):
            assert Path(os.fsdecode(path)).resolve() != P.LOCK, "AUDIT_PRODUCTION_LOCK_OPEN"
        if flags is not None:
            assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND), "AUDIT_WRITE_OPEN"
    assert event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink", "fcntl.flock"}, event


def cli(*args):
    with patch.object(sys, "argv", [str(run.ENTRY), *args]), redirect_stdout(StringIO()) as output:
        code = run.main()
    return code, json.loads(output.getvalue())


sys.addaudithook(read_only)
protocol, pinned = run.runtime()
staged = run.staged_binding()
assert [record["native"] for record in staged["candidates"]] == [195587, 195971]
prior = run.fiscal_gate(protocol, run.FISCAL.with_name("wave19"), ("201904", "201905"), 773226, (114, 43845462))
try:
    run.fiscal_gate(protocol, run.FISCAL.with_name("wave19"), ("201904", "201905"), 773226, (116, 44623548))
except ValueError as error:
    assert str(error) == "FISCAL_EXACT_OFFICIAL_COVERAGE_REQUIRED"
else:
    raise AssertionError("STALE_FISCAL_TOTALS_ACCEPTED")

journal = [json.loads(line) for line in (old / "TRIALS.jsonl").read_bytes().splitlines()]
cold_history = []
for native in (195267, 195523):
    owner = old / f"2010_03_{native}"
    manifest = P.read(owner / "PREFLIGHT.json")
    rows = [row for row in journal if row["event"] == "COMPUTE_COMPLETE" and row["native"] == native]
    assert len(rows) == 6 and [r["published"] for r in rows] == [12, 12, 12, 12, 12, 3]
    assert [r["opened_prepared"] for r in rows] == [12, 0, 0, 0, 0, 0]
    for index, row in enumerate(rows):
        phase = run.launch.E.original.phase(owner, row["task"], "compute")
        assert phase["exit"] == row["exit"]
        ended = P.read(Path(row["exit"]["path"]))
        assert ended["native_exit"] == 0 and ended["reason"] is None
        record = P.read(owner / "segments" / (row["task"] + ".json"))
        assert record["pid"] == phase["pid"] and record["result"]["opens"] == (manifest["price_parts"] if index == 0 else [])
    readback = protocol.checked_candidate(native, owner, manifest)
    assert readback is not None
    cold_history.append({"native": native, "compute_actual_waits": [r["exit"] for r in rows],
                         "prepared_parts_open_counts": [r["opened_prepared"] for r in rows],
                         "readback": readback})

assert cli("preflight") == (75, {"status": "PENDING_NO_COMPUTE", "reason": "WAITING_FOR_FISCAL_SAME_INODE_RELEASE"})
assert cli("slot-template") == (75, {"status": "PENDING_NO_COMPUTE", "reason": "WAITING_FOR_FISCAL_SAME_INODE_RELEASE"})
assert cli("run") == (2, {"status": "REJECTED_OR_FAILED", "reason": "EXACT_WAVE19_COORDINATOR_SLOT_REQUIRED"})
assert not any(path.exists() for path in (run.SLOT, run.RESULT, WORK / "TRIALS.jsonl"))
assert hashes == [P.pin(path) for path in protected]
print(json.dumps({"status": "PASS_STANDALONE_ASSURANCE_CURRENT_PENDING", "checked_at_utc": datetime.now(timezone.utc).isoformat(),
                  "runner": P.pin(run.ENTRY), "pinned_runtime": pinned, "staged": staged,
                  "authentic_prior_fiscal": prior, "prior_cold_native": cold_history,
                  "negative_checks": ["stale_fiscal_totals", "actual_wave20_pending_preflight",
                                      "actual_wave20_pending_slot_template", "unsigned_run"],
                  "wave20_required": {"scope": run.FISCAL_SCOPE, "keys": run.KEYS, "fixed_samples": 5832,
                                      "official_months": run.TOTALS[0], "official_keys": run.TOTALS[1]},
                  "production_lock_opened": False, "slot_written": False, "native_started": False,
                  "formal_writes": False}, ensure_ascii=False, indent=2))
