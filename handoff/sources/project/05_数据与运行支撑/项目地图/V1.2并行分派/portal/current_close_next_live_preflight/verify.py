"""Save independent read-only runs of the canonical next-session and receipt boundaries."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check


def run(*tail, expected):
    argv = [sys.executable, "-I", "-B", str(HERE / "check.py"), *tail]
    p = subprocess.run(argv, text=True, capture_output=True, timeout=16)
    check.need(p.returncode == expected and not p.stderr, (argv, p.returncode, p.stderr, p.stdout))
    return {"argv": argv, "exit": expected, "raw_result": json.loads(p.stdout)}


def main():
    destination = HERE / "RESULT.json"
    files = [check.quotes.AUTHORITY, check.quotes.LICENSE, check.quotes.IDENTITY, check.official03.REGISTRY,
             check.STATE05 / "quote_batches.sqlite3", check.LOCAL / "policies.sqlite3",
             check.ENGINE / "domains/data_support/close_batches.py", HERE / "check.py"]
    before = [check.brief(path) for path in files]
    check_target = "--session", "2026-12-08"
    first = run("status", *check_target, expected=75)
    second = run("status", *check_target, expected=75)
    past_a = run("past-receipt-boundaries", expected=0)
    past_b = run("past-receipt-boundaries", expected=0)
    ready_separately = run("status", "--session", "2026-12-07", "--required-security-id", "SHARADAR:198508", expected=0)
    refused = run("status", *check_target, "--required-security-id", "SHARADAR:000000", expected=2)
    deadline = (datetime.now(timezone.utc)+timedelta(seconds=2)).isoformat()
    waiting = run("watch", *check_target, "--until", deadline, "--poll-seconds", "1", expected=75)
    a, b, c = [v["raw_result"] for v in (first, second, waiting)]
    check.need(all(v["status"] == "WAIT_OFFICIAL_MARKET_CLOSE" and v["05"]["actual_candidate_batch_proofs"] == {}
                   and v["05"]["native_registered_session"]["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
                   and v["03"]["approved_count"] == 0 for v in (a, b, c)),
               "EXPECTED_GENUINE_LIVE_CLOCK_WITH_NO_NEW_INPUTS")
    check.need(a["05"]["latest_already_closed_session"] == b["05"]["latest_already_closed_session"]
               == c["05"]["latest_already_closed_session"]
               and past_a["raw_result"]["native_registered_rows"] == past_b["raw_result"]["native_registered_rows"]
               and waiting["raw_result"]["watch_stopped_at_deadline"] == deadline,
               "INDEPENDENT_READBACK_CHANGED_AT_SAME_ACTUAL_BOUNDARY")
    check.need(refused["raw_result"]["reason"] == "REQUESTED_MARKS_OUTSIDE_CURRENT_LOCAL_LICENSE"
               and [check.brief(path) for path in files] == before, "EXISTING_STATE_OR_LICENSE_CHANGED")
    result = {"status": "NEXT_REAL_SESSION_STILL_TRADING_PRIOR_SOURCE_AND_RECEIPTS_REOPENED",
              "verified_at": datetime.now(timezone.utc).isoformat(), "protected_file_pins": before,
              "canonical_next_market": a["session"], "prior_05_boundary": [past_a, past_b],
              "pending_current_readbacks": [first, second], "watch_real_timeout": waiting,
              "single_in_scope_mark_query": ready_separately, "out_of_scope_mark_refused": refused,
              "next_calendar_receipt_already_exists": False, "current_approved_run_count": 0,
              "actual_current_03_04_writes": 0}
    with destination.open("x") as stream:
        json.dump(result, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
    print(json.dumps(check.brief(destination), ensure_ascii=False))


if __name__ == "__main__":
    main()
