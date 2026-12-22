"""Verify the exact three-book baseline and replay the original Month36 and Daily59 appends."""
from functools import cache
from hashlib import sha256
from types import FunctionType, SimpleNamespace
import json

MONTH_SCOPE = "month61.36.2016"
DAILY_SCOPE = "other39-daily6.59.2023"
MONTH_FORMAL_SHA = "bb1048482f6d8186d971d54490bd406d2eaf994d4b18c4f071c561fba831f174"
DAILY_FORMAL_SHA = "830dc10813109fcbc85e50e4726ef46b092955d029d5a15f5bb9ee681c5b10ea"
MONTH_PUBLISHER_SHA = "cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f"
DAILY_PUBLISHER_SHA = "58f0682fb1e3d861a88e4e5310899036834d4f874e0a45560a8d45b856b8793d"


def hashes(raw):
    return {name: sha256(body).hexdigest() for name, body in raw.items()}


@cache
def verified_prefix(source):
    a, prior = source.A, source.previous
    guard = source.R.publication_baseline
    parallel = source.WAVE17.parents[1]
    month_dir = parallel / "monthly/wave28/formal_receive_candidate"
    daily_dir = parallel / "daily6/wave17/formal_receive_candidate"
    month_path, daily_path = [p / "MODERATOR_FORMAL_ACCEPTANCE.json" for p in (month_dir, daily_dir)]
    month = json.loads(guard.read_pinned(month_path, MONTH_FORMAL_SHA))
    daily = json.loads(guard.read_pinned(daily_path, DAILY_FORMAL_SHA))
    before = {name: (month_dir / "baseline_exact" / name).read_bytes() for name in guard.NAMES}
    guard.need(hashes(before) == month["before"], "PRE_MONTH36_THREE_BOOKS_DRIFT")
    month_record = source.bound(month["actual_evidence"])
    load = source.R.wave17_admission.exact_module
    month_publisher = a.PIPE / "validation/month61_annual_posting_v2/post.py"
    monthly = load("_wave18_month_annual_publisher", month_publisher, MONTH_PUBLISHER_SHA)
    monthly_clock = SimpleNamespace(wire=monthly.L.wire, now=lambda: month_event["at"],
                                   INDEX=guard.INDEX, PROGRESS=guard.PROGRESS, EVENTS=guard.EVENTS)
    month_readback_path = month_dir / "MONTH_OFFICIAL_READBACK_BEFORE_DAILY59.json"
    month_event = a.read(month_readback_path)["event"]
    guard.need(month["scope"] == month_record["scope"] == MONTH_SCOPE and month["repeat_added"] == 0
               and month["unique_formal_events"] == 1 and month_event["slots"] == [MONTH_SCOPE]
               and month_event["evidence"] == month_record
               and (month_record["formal_keys"], month_record["independent_samples"]) == (24949, 1464),
               "MONTH36_FORMAL_EVIDENCE_MISMATCH")
    original = FunctionType(monthly.changes.__code__, monthly.changes.__globals__ | {"L": monthly_clock})
    added, middle = original(prior.CONTROL, {"raw": before}, [month_record], verify_prior=monthly.shared.verify)
    guard.need(added == [MONTH_SCOPE] and hashes(middle) == month["after"] == daily["first"]["before"]["files"],
               "MONTH36_ORIGINAL_APPEND_MISMATCH")
    daily_publisher = parallel / "daily6/wave2/adopt49.py"
    tx = guard.daily_transaction(DAILY_PUBLISHER_SHA,
        "908f4e37dc8f435c1f967474b853e16aaf64c4c06861f23401f871e2e026c5c8")
    daily_event = daily["first"]["event"]
    ref = daily["candidate"]
    candidate = source.bound(ref)
    repeated = daily["actual_repeat"]
    guard.need(a.checked(ref) == daily_dir / "CANDIDATE_59_2023.json"
               and daily["scope"] == daily_event["task_id"] == candidate["task_id"] == DAILY_SCOPE
               and daily_event["evidence"] == ref and daily["first"]["added"] == [DAILY_SCOPE]
               and (daily_event["keys"], daily_event["samples"]) == (67452, 72)
               and daily["repeat_added"] == 0 and daily["unique_formal_events"] == 1
               and repeated["added"] == [] and repeated["event"] == daily_event
               and repeated["before"] == repeated["after"] == daily["first"]["after"], "DAILY59_FORMAL_EVIDENCE_MISMATCH")
    daily_clock = SimpleNamespace(wire=monthly.L.wire, now=lambda: daily_event["at"],
                                  INDEX=guard.INDEX, PROGRESS=guard.PROGRESS, EVENTS=guard.EVENTS)
    scoped = FunctionType(tx.changes_for.__code__, tx.changes_for.__globals__ | {
        "TASK": DAILY_SCOPE, "KEYS": daily_event["keys"], "SAMPLES": daily_event["samples"],
        "ROUTE": daily_event["provenance_route"], "CANDIDATE": a.checked(ref)})
    added, after = scoped(daily_clock, ref)(prior.CONTROL, {"raw": middle}, [ref])
    guard.need(added == [DAILY_SCOPE] and hashes(after) == daily["first"]["after"]["files"]
               and before[guard.INDEX] == middle[guard.INDEX] == after[guard.INDEX]
               and guard.fiscal_progress(before) == guard.fiscal_progress(middle) == guard.fiscal_progress(after),
               "DAILY59_ORIGINAL_APPEND_OR_FISCAL_CHANGE")
    for raw, later, axis, event in ((before, middle, monthly.shared.AXIS, month_event),
                                    (middle, after, tx.S.AXIS, daily_event)):
        old, new = [json.loads(state[guard.PROGRESS]) for state in (raw, later)]
        line = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
        guard.need(later[guard.EVENTS] == raw[guard.EVENTS] + line
                   and {k: v for k, v in old.items() if k != axis} == {k: v for k, v in new.items() if k != axis},
                   "OFFICIAL_APPEND_PREFIX_OR_UNRELATED_AXIS_CHANGED")
    return {
        "before": hashes(before), "after_month36": hashes(middle), "after_daily59": hashes(after),
        "month36_formal": a.pin(month_path), "month36_event_readback": a.pin(month_readback_path), "daily59_formal": a.pin(daily_path),
        "month_original_transaction": a.pin(month_publisher), "daily_original_transaction": a.pin(daily_publisher),
        "month36_event_at": month_event["at"], "daily59_event_at": daily_event["at"],
        "exact_two_appends": [MONTH_SCOPE, DAILY_SCOPE],
    }


def verify(source, live, raw):
    guard = source.R.publication_baseline
    guard.exact_raw(live, raw)
    result = verified_prefix(source)
    guard.need(hashes(raw) == result["after_daily59"], "OFFICIAL_THREE_BOOK_BASELINE_DRIFT")
    return result
