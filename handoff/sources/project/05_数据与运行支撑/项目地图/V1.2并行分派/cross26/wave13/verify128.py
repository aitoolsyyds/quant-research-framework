"""Read-only verification against genuine Wave29 evidence and the live Wave30 queue."""
from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import board128 as board

lock = board.prior.LOCK
owner, native = board.OWNER, board.NATIVE
protected = [board.PLAN, board.frozen.EVIDENCE, board.previous.RESULT]
before = [board.pin(path) for path in protected]


def read_only(event, args):
    if event == "open":
        path, _, flags = args
        if isinstance(path, (str, bytes)):
            assert Path(os.fsdecode(path)).resolve() != lock, "AUDIT_PRODUCTION_LOCK_OPEN"
        if flags is not None:
            assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND), "AUDIT_WRITE_OPEN"
    assert event not in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink", "fcntl.flock"}, event


def cli(*args):
    with patch.object(sys, "argv", [str(board.ENTRY), *args]), redirect_stdout(StringIO()) as output:
        code = board.main()
    return code, json.loads(output.getvalue())


def denied(call, text):
    try:
        call()
    except (AssertionError, ValueError, RuntimeError, board.prior.NotReady) as error:
        assert text in str(error), str(error)
    else:
        raise AssertionError(text)


sys.addaudithook(read_only)
plan, frozen = board.frozen.prepare()
assert plan == board.doc(board.pin(board.PLAN))
scopes = {"daily": "other39-daily6.60.2023", "month": "month61.43.2016"}
counts = {"daily": (70614, 72), "month": (25681, 1464)}
wave29 = board.prior.PARALLEL / "monthly/wave29"
job = wave29 / "pair_controller_candidate_v2/controller_runs/moderator-20261208-2133-recovery"
release = wave29 / "MODERATOR_V2_SAME_INODE_RELEASE.json"
live = board.prior.lock_state()
pair, lease, phases, refs = board.native_and_release(job, scopes, counts, release, live)
assert set(phases) == {"daily", "month"} and all(set(value) == {"compute", "check"} for value in phases.values())
formal_ref = board.pin(wave29 / "MODERATOR_RECOVERED_PAIR_FORMAL_POST.json")
events = board.doc(formal_ref)["events"]
gate = board.doc(board.pin(board.WAVE30 / "MODERATOR_ACTUAL_FISCAL114_GATE.json"))["gate"]
raw = Path(gate["events"]["path"]).read_bytes()
closing = board.doc(refs["release"])
board.posted_events(events, scopes, raw, closing)
denied(lambda: board.native_and_release(job, scopes, counts, release, live | {"inode": live["inode"] + 1}),
       "PAIR_REAL_SAME_INODE_RELEASE_REQUIRED")
denied(lambda: board.native_and_release(job, {"daily": board.PAIR[0], "month": scopes["month"]}, counts, release, live),
       "ORIGINAL_WAVE30_NATIVE_ACCEPTOR_REJECTED")
denied(lambda: board.posted_events(events, scopes, raw + json.dumps(events[0]).encode() + b"\n", closing),
       "PAIR_ATOMIC_OFFICIAL_EVENTS_NOT_PROVED")
lines = raw.splitlines(keepends=True)
index = next(i for i, line in enumerate(lines) if json.loads(line) == events[0])
split = b"".join(lines[:index+1] + [b'{"event":"TEST_INTERLEAVING"}\n'] + lines[index+1:])
denied(lambda: board.posted_events(events, scopes, split, closing), "PAIR_ATOMIC_OFFICIAL_EVENTS_NOT_PROVED")
pending = cli("preflight")
assert pending == (75, {"status": "REFUSED_OR_FAILED", "reason": "WAVE30_NATIVE_PAIR_PENDING"}), pending
unsigned = cli("run")
assert unsigned == (75, {"status": "REFUSED_OR_FAILED", "reason": "EXACT_WAVE13_COORDINATOR_SLOT_REQUIRED"}), unsigned
assert not any(path.exists() for path in (owner, native, board.CONTRACT, board.SLOT, board.RESULT))
assert before == [board.pin(path) for path in protected]
print(json.dumps({"status": "PASS_FROZEN_AND_AUTHENTIC_PRIOR_NEGATIVE_CURRENT",
                  "verified_at_utc": datetime.now(timezone.utc).isoformat(),
                  "target": board.TASK, "frozen_plan": board.pin(board.PLAN),
                  "source_pins": frozen["source_hashes"], "retained_segments": frozen["prefix_segments"],
                  "expected_keys": board.KEYS, "prespecified_held_states": board.SAMPLES,
                  "positive_wave29": {**refs, "formal": formal_ref, "actual_parent": lease["pid"],
                                      "both_compute_and_check_confirmed": True, "atomic_events": len(events)},
                  "negative": ["wrong_inode", "wrong_branch_scope", "duplicate_formal_event", "split_formal_events",
                               pending[1]["reason"], unsigned[1]["reason"]],
                  "lock_observation": live, "production_lock_opened": False, "production_started": False,
                  "controller_slot_written": False, "formal_credit": 0,
                  "launcher": board.pin(board.ENTRY)}, indent=2))
