"""Verify the formally published day10/month43 prefix and the one new fiscal event."""
from hashlib import sha256
import json

from contract import LANES, MONTHLY, need, pin, pinned, read_pin
import fiscal_gate as F
import transaction as T


PREVIOUS = MONTHLY / "after_day911_month669_cross128_candidate/adoption_candidate/FINAL_READBACK.json"
PREVIOUS_SHA = "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"
FISCAL = LANES / "fiscal/after_fiscal144_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"


def signed_books():
    previous = pinned(PREVIOUS, PREVIOUS_SHA)
    fiscal = pin(FISCAL)
    return previous, fiscal


def check(control, work, before):
    ledger = T.journal_module().writers()[0].L
    previous_ref, fiscal_ref = signed_books()
    previous, formal = read_pin(previous_ref), read_pin(fiscal_ref)
    need(previous["counts"] == T.BEFORE and formal["formal_books"] == before
         and formal["status"] == "WAVE35_FISCAL146_READBACK", "EXACT_PREVIOUS_PAIR_AND_FISCAL_BOOKS_REQUIRED")
    events = (control / ledger.EVENTS).read_bytes()
    prior, staged = previous["formal_books"][ledger.EVENTS], before[ledger.EVENTS]
    need(sha256(events[:prior["bytes"]]).hexdigest() == prior["sha256"]
         and sha256(events[:staged["bytes"]]).hexdigest() == staged["sha256"],
         "EXACT_PREVIOUS_PAIR_AND_FISCAL_EVENT_PREFIX_REQUIRED")
    fiscal_event, = map(json.loads, events[prior["bytes"]:staged["bytes"]].splitlines())
    need(fiscal_event == formal["formal_event"]
         and fiscal_event["task_id"] == "fiscal162.202201.202202"
         and fiscal_event["periods"] == ["202201", "202202"]
         and fiscal_event["added_keys"] == 1_056_726
         and fiscal_event["prespecified_numeric_cases"] == 5_832
         and fiscal_event["effects"] is False,
         "EXACT_SINGLE_NATIVE_FISCAL_146_APPEND_REQUIRED")
    need(pin(control / ledger.INDEX) == before[ledger.INDEX], "FISCAL_146_INDEX_MOVED")
    progress = pin(control / ledger.PROGRESS)
    suffix = [json.loads(line) for line in events[staged["bytes"]:].splitlines()]
    if progress == before[ledger.PROGRESS] and not suffix:
        F.axes(before, ledger.PROGRESS)
    elif not (work / "active.json").is_file():
        need([(row["event"], row["slots"]) for row in suffix] ==
             list(zip(T.EVENTS, ([scope] for scope in T.ORDER), strict=True)),
             "LIVE_BOOKS_NOT_AT_FISCAL146_OR_THIS_PAIR_COMPLETE")
        now = read_pin(progress)
        fiscal_now = now["FISCAL162_formal_axis_current"]
        need((len(fiscal_now["accepted_periods"]), fiscal_now["accepted_keys"]) == (146, 57_716_226)
             and fiscal_now["accepted_periods"][-2:] == ["202201", "202202"]
             and all([now[name]["accepted_bucket_years"], now[name]["accepted_keys"]] == expected
                     for name, expected in T.AFTER.items()),
             "LIVE_READBACK_AXIS_COUNTS_DRIFT")
    return {"previous_pair": previous_ref, "fiscal_final": fiscal_ref,
            "only_fiscal_append": fiscal_event["task_id"], "fiscal_added_keys": fiscal_event["added_keys"],
            "fiscal_fixed_samples": fiscal_event["prespecified_numeric_cases"]}
