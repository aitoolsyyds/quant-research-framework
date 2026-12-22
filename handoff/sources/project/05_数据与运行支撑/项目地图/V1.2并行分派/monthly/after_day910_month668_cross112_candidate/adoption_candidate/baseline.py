"""Verify the real prior-pair prefix and single subsequent fiscal append."""
from hashlib import sha256
import json

from contract import need, pin, read, read_pin
import fiscal_gate as F
import transaction as T


def check(control, work, before, fiscal):
    ledger = T.journal_module().writers()[0].L
    stage = read(F.STAGE)
    previous = read_pin(stage["previous_pair"])
    formal = read_pin(fiscal["final"])
    need(previous["counts"] == T.BEFORE and previous["formal_books"] == stage["queue_baseline_books"]
         and formal["formal_books"] == before and fiscal["books"] == before,
         "EXACT_PREVIOUS_PAIR_AND_FISCAL_BOOKS_REQUIRED")
    events = (control / ledger.EVENTS).read_bytes()
    prior, staged = previous["formal_books"][ledger.EVENTS], before[ledger.EVENTS]
    need(sha256(events[:prior["bytes"]]).hexdigest() == prior["sha256"]
         and sha256(events[:staged["bytes"]]).hexdigest() == staged["sha256"],
         "EXACT_PREVIOUS_PAIR_AND_FISCAL_EVENT_PREFIX_REQUIRED")
    fiscal_event, = map(json.loads, events[prior["bytes"]:staged["bytes"]].splitlines())
    need(fiscal_event == formal["formal_event"]
         and fiscal_event["task_id"] == "fiscal162.202109.202110"
         and fiscal_event["periods"] == ["202109", "202110"]
         and fiscal_event["added_keys"] == 1_005_696
         and fiscal_event["prespecified_numeric_cases"] == 5_832
         and fiscal_event["effects"] is False,
         "EXACT_SINGLE_NATIVE_FISCAL_142_APPEND_REQUIRED")
    need(pin(control / ledger.INDEX) == before[ledger.INDEX], "FISCAL_142_INDEX_MOVED")
    progress = pin(control / ledger.PROGRESS)
    suffix = [json.loads(line) for line in events[staged["bytes"]:].splitlines()]
    if progress == before[ledger.PROGRESS] and not suffix:
        F.axes(before, ledger.PROGRESS)
        return
    if (work / "active.json").is_file():
        # The caller validates staged and current digests before this check.
        return
    need([(row["event"], row["slots"]) for row in suffix] ==
         list(zip(T.EVENTS, ([scope] for scope in T.ORDER), strict=True)),
         "LIVE_BOOKS_NOT_AT_FISCAL142_OR_THIS_PAIR_COMPLETE")
    now = read_pin(progress)
    fiscal_now = now["FISCAL162_formal_axis_current"]
    need((len(fiscal_now["accepted_periods"]), fiscal_now["accepted_keys"]) == (142, 55_629_828)
         and fiscal_now["accepted_periods"][-2:] == ["202109", "202110"]
         and all([now[name]["accepted_bucket_years"], now[name]["accepted_keys"]] == expected
                 for name, expected in T.AFTER.items()),
         "LIVE_READBACK_AXIS_COUNTS_DRIFT")
