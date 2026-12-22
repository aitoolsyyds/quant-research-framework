"""Replay only the approved old 05 payload into an isolated store and test handoff refusals."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import check

ENGINE = check.ENGINE
STATE = check.STATE05
QUOTES = check.quotes
REGISTRY = check.official03.REGISTRY
MODULE = "domains.data_support.close_batches"
DAY = "2026-12-08"
PRIOR = "2026-12-07"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def write(path, body):
    with path.open("x") as stream:
        json.dump(body, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
    return check.brief(path)


def launch(*arguments):
    argv = [sys.executable, "-B", "-m", MODULE, *map(str, arguments)]
    proc = subprocess.Popen(argv, cwd=ENGINE, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return proc, argv


def collect(child, *, exit=0, reason=None):
    proc, argv = child
    stdout, stderr = proc.communicate(timeout=35)
    require(proc.returncode == exit and not stderr, (argv, proc.returncode, stdout, stderr))
    result = json.loads(stdout)
    require(reason is None or result.get("reason") == reason, (argv, reason, result))
    return {"command": argv, "pid": proc.pid, "exit": proc.returncode, "original_result": result}


def local05(*arguments, exit=0, reason=None):
    return collect(launch(*arguments), exit=exit, reason=reason)


# Change negative test descriptors only. The original approved receipt, CSV, code and remaining scopes stay bound.
NEGATIVE_CATALOG_PROBE = """
from hashlib import sha256
from pathlib import Path
import sys
from domains.data_support import close_batches
candidate = Path(sys.argv.pop(1)).resolve()
root = Path(sys.argv.pop(1)).resolve()
assert candidate.is_relative_to(root) and candidate.name.startswith('negative_')
close_batches.AUTHORITY = candidate
close_batches.AUTHORITY_SHA = sha256(candidate.read_bytes()).hexdigest()
close_batches.main()
"""


def private_negative(path, out, *arguments, reason):
    argv = [sys.executable, "-B", "-c", NEGATIVE_CATALOG_PROBE, str(path), str(out), *map(str, arguments)]
    proc = subprocess.Popen(argv, cwd=ENGINE, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    result = collect((proc, argv), exit=2, reason=reason)
    result["isolated_negative_source_descriptor"] = check.brief(path)
    return result


def rejection(call, message):
    try:
        call()
    except ValueError as error:
        require(str(error) == message, (message, str(error)))
        return str(error)
    raise ValueError("DISALLOWED_INPUT_PASSED:" + message)


def private_replay(out, authority, batch):
    local = out / "isolated_valuation"
    local.mkdir()
    local_db = local / "quote_batches.sqlite3"
    proven = local05("inspect", "--batch-id", batch, "--as-of", utc_now())
    raw = proven["original_result"]
    source_received = check.at(raw["source_received_at"])
    before = local05("read-session", "--state", local, "--session", PRIOR, "--as-of", utc_now(),
                     exit=2, reason="CLOSE_BATCH_NOT_VISIBLE")
    require(not local_db.exists(), "READ_ONLY_FRESH_STATE_CREATED_ORIGINAL_FILE")
    stamp = utc_now()
    arguments = ("register", "--state", local, "--batch-id", batch, "--as-of", stamp)
    registrations = [launch(*arguments), launch(*arguments)]
    same = [collect(child) for child in registrations]
    pids = {receipt["pid"] for receipt in same}
    accepted = same[0]["original_result"]
    require(len(pids) == 2 and accepted == same[1]["original_result"] and accepted["append_seq"] == 1
            and accepted["proof"] == raw and len(accepted["revisions"]) == 4,
            "COMPETING_SAME_RECEIPT_DID_NOT_SERIALIZE")
    registered = check.at(accepted["registered_at"])
    launch_time = check.at(stamp)
    require(source_received < launch_time <= registered <= check.now(),
            "PRIVATE_REGISTRATION_MUST_USE_ITS_ACTUAL_ARRIVAL_CLOCK")
    database = check.brief(local_db)
    with sqlite3.connect(local_db.as_uri()+"?mode=ro", uri=True) as conn:
        counts = dict(conn.execute("SELECT kind, count(*) FROM portal_records GROUP BY kind"))
    require(counts == {"05_close_batch": 1}, "RACE_CREATED_MORE_THAN_ONE_OFFICIAL_SHAPED_RECORD")
    idempotent = local05(*arguments)
    require(idempotent["original_result"] == accepted and check.brief(local_db) == database,
            "RETRY_REWROTE_PROTECTED_ORIGINAL_TIMES_OR_CONTENT")
    just_before = (registered - timedelta(microseconds=1)).isoformat()
    old_native = local05("read-batch", "--state", STATE, "--batch-id", batch, "--as-of", stamp)["original_result"]
    archived_cut = local05("read-batch", "--state", local, "--batch-id", batch, "--as-of", old_native["registered_at"],
                           exit=2, reason="CLOSE_BATCH_NOT_VISIBLE")
    not_yet = local05("read-batch", "--state", local, "--batch-id", batch, "--as-of", just_before,
                       exit=2, reason="CLOSE_BATCH_NOT_VISIBLE")
    first = local05("read-batch", "--state", local, "--batch-id", batch, "--as-of", registered.isoformat())
    reopened = local05("read-session", "--state", local, "--session", PRIOR, "--as-of", utc_now())
    rerun = local05("read-session", "--state", local, "--session", PRIOR, "--as-of", reopened["original_result"]["known_as_of"])
    require(first["original_result"] == accepted and reopened["original_result"] == rerun["original_result"]
            and len(reopened["original_result"]["revisions"]) == 2 and check.brief(local_db) == database
            and reopened["original_result"]["authorized_03_run_id"] is None
            and reopened["original_result"]["operational_04_publication"] is None, "REOPEN_MIXED_05_WITH_ACCOUNT_SCOPE")

    original = authority["batches"][batch]
    bad_day = out / "negative_old_payload_for_wrong_session.json"
    write(bad_day, authority | {"batches": {batch: original | {"dates": [DAY]}}})
    wrong_day = private_negative(bad_day, out, "inspect", "--batch-id", batch, "--as-of", utc_now(),
                                 reason="CLOSE_BATCH_COVERAGE_OR_CLOCK_MISMATCH")
    bad_symbol = out / "negative_actual_two_symbols_bound_as_one.json"
    write(bad_symbol, authority | {"batches": {batch: original | {"tickers": ["MSFT"]}}})
    wrong_symbol = private_negative(bad_symbol, out, "inspect", "--batch-id", batch, "--as-of", utc_now(),
                                    reason="CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH")
    missing_old_batch = out / "negative_drop_old_pins.json"
    write(missing_old_batch, authority | {"batches": {}})
    rotate_loss = private_negative(missing_old_batch, out, "read-session", "--state", local, "--session", PRIOR,
                                   "--as-of", utc_now(), reason="CLOSE_BATCH_UNKNOWN")
    require(check.brief(local_db) == database, "NEGATIVE_CHECKS_WROTE_SOURCE_LEDGER")

    prior = {(r["security_id"], r["session_date"]): r for r in accepted["revisions"]}
    unchanged = QUOTES.derive_revisions(raw, prior)
    require(unchanged == [], "IDENTICAL_ORIGINAL_PRICES_INVENTED_A_REVISION")
    one = next(r for r in raw["rows"] if r["session_date"] == PRIOR)
    wrong_parent = raw | {"rows": [one | {"revision": 2, "previous_batch_id": "NOT_THE_ORIGINAL"}]}
    wrong_clock = raw | {"rows": [one | {"revision": 2, "previous_batch_id": batch}]}
    rejected_revision = {"incorrect_prior_batch": rejection(lambda: QUOTES.derive_revisions(wrong_parent, prior),
                                                            "CLOSE_BATCH_REVISION_CONFLICT"),
                         "old_receipt_reused_as_new_revision": rejection(lambda: QUOTES.derive_revisions(wrong_clock, prior),
                                                                        "CLOSE_BATCH_REVISION_CLOCK_CONFLICT"),
                         "actual_approved_new_correction": None, "unchanged_real_payload_new_revisions": unchanged,
                         "no_provider_payload_or_market_observation_substituted": True}
    return {"native_canonical_inspect": proven, "original_05_before_private_write": before, "private_store": database,
            "count_by_kind": counts, "two_actual_subprocesses": same, "same_approved_batch_replay": idempotent,
            "rejected_original_store_cutoff_in_fresh_private": archived_cut, "new_registration_isolated_boundary": [not_yet, first],
            "native_reopen": [reopened, rerun], "original_05_wrong_trade_session": wrong_day,
            "original_05_wrong_instrument_coverage": wrong_symbol, "drop_existing_catalog_bindings": rotate_loss,
            "original_05_revision_negative_checks": rejected_revision}


def main():
    label, = sys.argv[1:]
    require(re.fullmatch(r"[a-zA-Z0-9_-]+", label), "NEW_PRIVATE_OUTPUT_BASENAME_REQUIRED")
    out = HERE / label
    out.mkdir()
    authority = QUOTES.authority()
    calendar = check.official03.registry()
    prior_batch = next(name for name, proof in authority["batches"].items() if PRIOR in proof["dates"])
    prior_entry = authority["batches"][prior_batch]
    pinned_files = (QUOTES.AUTHORITY, Path(QUOTES.__file__), QUOTES.LICENSE, QUOTES.IDENTITY,
                    check.PROJECT / prior_entry["receipt"]["path"], check.PROJECT / prior_entry["payload"]["path"],
                    STATE/"quote_batches.sqlite3", check.LOCAL/"policies.sqlite3", REGISTRY, HERE.parent/"check.py")
    before = [check.brief(p) for p in pinned_files]
    fresh = local05("read-session", "--state", STATE, "--session", DAY, "--as-of", utc_now(),
                    exit=2, reason="CLOSE_BATCH_NOT_VISIBLE")
    roles = Counter(row.get("source_scope") for row in calendar["runs"].values())
    target_batches = {name: entry for name, entry in authority["batches"].items() if DAY in entry["dates"]}
    require(not target_batches, "NEW_REAL_CURRENT_BATCH_NEEDS_ITS_OWN_INDEPENDENT_READBACK")
    watch = subprocess.run(["/bin/ps", "-p", "39485", "-o", "pid=,ppid=,stat=,lstart=,command="],
                           capture_output=True, text=True, timeout=5)
    require(watch.returncode == 0 and "check.py watch --session 2026-12-08" in watch.stdout,
            "ORIGINAL_READ_ONLY_WATCH_IS_NOT_THE_SAME_PROCESS")
    replay = private_replay(out, authority, prior_batch)
    require([check.brief(p) for p in pinned_files] == before, "PROTECTED_ACTUAL_PRODUCTION_INPUT_CHANGED")
    result = {"status": "PRE_CLOSE_NO_NEW_AUTHORIZED_RECEIPT_PRIOR_REAL_VENDOR_PAYLOAD_REPLAYED_ISOLATED",
              "checked_at_utc": utc_now(), "actual_official_target_close": check.official03.sessions(
                  calendar["calendar"], include_previous=True)[DAY], "current_session_original_05": fresh,
              "existing_watcher_observed": watch.stdout.strip(), "watch_process_mutated": False,
              "canonical_target_batch_entries": target_batches,
              "canonical_real_managed_03_approvals": roles[check.official03.CURRENT],
              "protected_source_pins": before, "rehearsal": replay, "network_calls": 0, "real_account_actions": 0,
              "formal_05_03_04_writes": 0, "private_replay_reason": "existing licensed observed 05 payload only"}
    print(json.dumps(write(out/"RESULT.json", result), ensure_ascii=False))


if __name__ == "__main__":
    main()
