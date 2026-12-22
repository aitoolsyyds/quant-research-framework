"""Verify recovery of the original daily-close schedule after a partial host run."""
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys


OUT = Path(__file__).resolve().parent
ENTRY = OUT.parent
ARCHIVE_READY = "2021-12-03T21:16:00Z"
SECOND_CUT = "2021-11-26T18:15:00Z"
UNBOUND = "2021-12-03T21:15:30Z"
EVENTS = (
    "thanksgiving-non-trading", "half-day-price-overdue", "following-monday-missing-anchor",
    "following-full-week-overdue", "historical-archive-restored",
)


def sql(path, query):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as database:
        return database.execute(query).fetchall()


def receipts(state):
    return dict(
        worker=sql(state / "worker_state/worker.sqlite3",
                   "SELECT event_key,published_at,digest FROM worker_receipts ORDER BY ordinal"),
        inbox=sql(state / "inbox.sqlite3", "SELECT event_id,delivered_at,digest FROM inbox ORDER BY event_id"),
    )


def verify(target):
    target.mkdir()
    commands = []

    def call(label, name, arguments, expected=0):
        argv = [sys.executable, "-B", str(ENTRY / name), *arguments]
        proc = subprocess.run(argv, timeout=35, capture_output=True, text=True)
        trace = target / (label + ".json")
        trace.write_text(json.dumps(dict(command=argv, exit=proc.returncode, stdout=proc.stdout,
                                         stderr=proc.stderr), ensure_ascii=False, indent=2) + "\n")
        commands.append({"label": label, "trace": str(trace), "exit": proc.returncode})
        assert proc.returncode == expected, (label, proc.returncode, proc.stderr)
        return [json.loads(line) for line in proc.stdout.splitlines()]

    def run_host(label, state, through, delivery_limit):
        return call(label, "close_host.py", [
            "run-once", "--state", str(state), "--through", through, "--worker-limit", "1",
            "--delivery-limit", str(delivery_limit),
        ])[0]

    def schedule(label, state, through, expected=0):
        return call(label, "close_schedule.py", [
            "run", "--state", str(state), "--historical-start", through, "--through", through, "--rate", "86400",
        ], expected)

    results = {}
    for mode, limit in (("fully_relayed", 48), ("local_backlog", 1)):
        state = target / mode
        manual = run_host(mode + "_manual", state, ARCHIVE_READY, limit)
        initial = receipts(state)
        assert manual["worker"]["remaining_due"] == 4 and manual["more_work_due"] is True
        assert manual["inbox"]["received"] == len(initial["inbox"]) == min(21, limit)
        assert manual["inbox"]["pending"] == 21 - min(21, limit)
        assert [row[0] for row in initial["worker"]] == list(EVENTS[:1])
        limited = schedule(mode + "_next_only", state, SECOND_CUT)
        assert limited[-1]["status"] == "cutoff_reached" and limited[-1]["completed"] == 2
        dispatch = [row for row in limited if row["event"] == "dispatch_due"]
        assert [(row["key"], row["verb"]) for row in dispatch] == [(EVENTS[1], "run-once")]
        midway = receipts(state)
        assert midway["worker"][:1] == initial["worker"]
        assert set(initial["inbox"]).issubset(midway["inbox"])
        remaining = schedule(mode + "_finish", state, ARCHIVE_READY)
        assert remaining[-1]["status"] == "plan_completed" and remaining[-1]["completed"] == 5
        assert [row["key"] for row in remaining if row["event"] == "dispatch_due"] == list(EVENTS[2:])
        final = receipts(state)
        assert final["worker"][:2] == midway["worker"]
        assert [row[0] for row in final["worker"]] == list(EVENTS)
        assert len(final["inbox"]) == len({row[0] for row in final["inbox"]}) == 33
        assert set(midway["inbox"]).issubset(final["inbox"])
        assert all(row["result"]["inbox"]["external_delivered"] == 0
                   for row in limited + remaining if row["event"] == "checkpoint_readback")
        reopened = schedule(mode + "_reopen", state, ARCHIVE_READY)
        assert reopened[-1]["status"] == "plan_completed" and reopened[-1]["invocations"] == 0
        assert receipts(state) == final
        results[mode] = {"checkpoints": 5, "unique_local_receipts": 33, "reopen_invocations": 0}

    state = target / "unbound_cutoff"
    manual = run_host("unbound_manual", state, UNBOUND, 48)
    assert manual["worker"]["remaining_due"] == 3
    prior = receipts(state)
    refused = schedule("reject_unbound_handoff", state, ARCHIVE_READY, expected=1)
    assert refused[-1]["reason"] == "SCHEDULE_CANNOT_RESUME_UNBOUND_CUTOFF"
    assert receipts(state) == prior
    result = {"at": datetime.now(timezone.utc).isoformat(), "status": "PASS",
              "checked": results, "unbound_handoff": "refused", "external_delivery": 0, "commands": commands}
    path = target / "VERIFICATION.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    assert json.loads(path.read_bytes()) == result
    print(path)


if __name__ == "__main__":
    output = OUT / sys.argv[1]
    assert output.resolve().parent == OUT
    verify(output)
