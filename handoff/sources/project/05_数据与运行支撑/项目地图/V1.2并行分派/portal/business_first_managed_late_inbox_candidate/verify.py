"""Verify original managed late and recovered inbox links with private replay states."""
from datetime import datetime, timedelta
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import shutil
import sys
from urllib.parse import parse_qs, urlsplit

HERE = Path(__file__).resolve().parent
EARLIER = HERE.parent / "business_first_managed_local_inbox_candidate/verify.py"
spec = spec_from_file_location("_earlier_managed_inbox_actual_replay", EARLIER)
native = module_from_spec(spec)
spec.loader.exec_module(native)
native.HERE = HERE
native.__file__ = str(Path(__file__).resolve())
LATE = "04.managed-close-local-late-notice.v1"
READY = "04.managed-close-local-notice.v1"
OLD_POLICY = native.PORTAL / "wave2/local_policy_fixture.json"
DEC07_DB = native.PORTAL / "wave33/moderator_bounded_close_FJG9mn/real_marks/data_support/quote_batches.sqlite3"


def shifted(value, **kwargs):
    return (datetime.fromisoformat(value) + timedelta(**kwargs)).isoformat()


def pin_deadline(path, effective_at=None):
    body = native.read(path)
    only, = body["runs"].values()
    if effective_at is None:
        rule = {"receipt_grace_minutes": 120, "effective_at": only["opening_admission"]["authorized_at"]}
    else:
        rule = {"receipt_grace_minutes": native.read(OLD_POLICY)["receipt_grace_minutes"], "effective_at": effective_at}
        assert rule["receipt_grace_minutes"] == 15
    assert "local_inbox_deadlines" not in only
    only["local_inbox_deadlines"] = rule
    path.write_text(json.dumps(body))


def prepare(out, name, scenario, *, deadline=True):
    if scenario == "week":
        state = native.prepare(out, name, native.WEEK)
        registry = state / "isolated_registry.json"
    else:
        state = native.prepare(out, name, native.CURRENT / "state", native.CURRENT / "registry-main.json")
        registry = state / "registry-main.json"
    # Retain genuine source book/market inputs and establish fresh independent report history.
    (state / "admitted_history.sqlite3").rename(state / "prior_report_fixture.sqlite3")
    if deadline:
        pin_deadline(registry, "2021-11-18T00:00:00Z" if scenario == "week" else None)
    return state


def entries(run, schema, day=None, period=None):
    all_rows = run.get("local_inbox_delivery", ())
    return [x for x in all_rows if x.get("receipt", {}).get("notice", {}).get("schema") == schema
            and (day is None or x["receipt"]["notice"]["date"] == day)
            and (period is None or x["receipt"]["notice"]["period"] == period)]


def report_at(origin, route):
    query = dict((k, values[0]) for k, values in parse_qs(urlsplit(route).fragment.partition("?")[2]).items())
    query["strategy"] = query.pop("managed_strategy")
    result = json.loads(native.http(origin, native.REPORT, **query))
    return query["reported_at"], result



def stale_probe(state, observed):
    sys.path.insert(0, str(native.ENGINE))
    from domains.user_config import managed_close
    from domains.historical_performance import managed_close as original_04
    if sys.argv[3] == "native":
        from domains.historical_performance import managed_local_notice as notices
    else:
        name = "domains.historical_performance.managed_late_candidate"
        p = HERE / "managed_local_notice.py"
        spec = spec_from_file_location(name, p)
        notices = module_from_spec(spec)
        notices.__file__ = str(native.ENGINE / "domains/historical_performance/managed_local_notice.py")
        exec(compile(p.read_bytes(), str(p), "exec"), notices.__dict__)
    authority = state / "registry-main.json"
    managed_close.REGISTRY, managed_close.REGISTRY_SHA = authority, native.pin(authority)
    registry = managed_close.registry()
    run, = registry["runs"]
    approval = registry["runs"][run]
    store = managed_close.replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        config, _, _, _ = managed_close.context(store, db, run, approval["policy_id"], approval,
                                               managed_close.sessions(registry["calendar"], include_previous=True))
    key = run, config["strategy_id"], "day", "2026-12-08"
    assert notices.observed_late(state, key, observed) is not None
    assert original_04.read(state, key[0], key[1], key[3], native.now())["report"]
    assert notices.deliver(state, [{"source_run_id": key[0], "strategy": key[1], "session_date": key[3]}],
                           observed_at=observed, isolated=True) == []
    assert not (state / native.DB).exists()
    print(json.dumps({"status": "not_emitted_after_genuine_ready", "as_of": observed}))


def current(out):
    before_deadline, deadline = "2026-12-08T22:59:59.999999Z", "2026-12-08T23:00:00Z"
    state = prepare(out, "actual_05", "current")
    quote_db = state / "data_support/quote_batches.sqlite3"
    available_full_file = quote_db.with_suffix(".retained")
    quote_db.rename(available_full_file)
    shutil.copyfile(DEC07_DB, quote_db)
    before, _ = native.run_due(out, state, "current", "actual_before", at=before_deadline, exit_code=3)
    assert not entries(before, LATE) and not (state / native.DB).exists()
    late, _ = native.run_due(out, state, "current", "actual_at", at=deadline, exit_code=3)
    daily, = entries(late, LATE, "2026-12-08", "day")
    receipt = daily["receipt"]
    assert daily["status"] == "received" and receipt["notice"]["observed_at"] == deadline
    assert receipt["notice"]["deadline_at"] == deadline and receipt["notice"]["session_close_at"] == "2026-12-08T21:00:00Z"
    assert receipt["delivered_at"] > deadline and receipt["notice"]["missing_sessions"] == ["2026-12-08"]
    duplicate, _ = native.run_due(out, state, "current", "actual_duplicate", at=shifted(deadline, minutes=1), exit_code=3)
    replay, = entries(duplicate, LATE)
    assert replay == {"status": "already_received", "receipt": receipt}
    assert native.store_rows(state) == [receipt]
    available_full_file.replace(quote_db)
    restored, _ = native.run_due(out, state, "current", "actual_late_recovery")
    ready, = entries(restored, READY, "2026-12-08", "day")
    assert ready["status"] == "received"
    assert restored["sessions"][0]["week"]["status"] == "not_yet_reported"
    freeze = native.pin(state / native.DB)
    update, _ = native.run_due(out, state, "current", "actual_late_recovery_repeated")
    assert entries(update, READY)[0]["status"] == "already_received"
    assert native.pin(state / native.DB) == freeze
    views = []
    for label in ("actual_reopen_first", "actual_reopen_second"):
        with native.portal(out, state, label, "current") as (origin, pid):
            html, routes = native.inbox(out, origin, label)
            assert "日终逾期" in html and "日终已就绪" in html and len(routes) == 2
            data = {at: {"status": record["status"], "metrics": record["metrics"], "date": record["date"]}
                    for at, record in [report_at(origin, path) for path in routes]}
            assert data[deadline]["metrics"] is None
            assert data[ready["receipt"]["notice"]["report_available_at"]]["status"] == "ready"
            views.append({"pid": pid, "links": routes, "original_04": data})
    assert views[0]["links"] == views[1]["links"] and views[0]["original_04"] == views[1]["original_04"]
    # A late warning must not be newly written merely by replaying a past cutoff after 04 is ready.
    (state / native.DB).rename(state / "prior_inbox.sqlite3")
    postdated, _ = native.run_due(out, state, "current", "actual_old_cutoff_after_ready", action="stale_probe", at=deadline)
    assert postdated["status"] == "not_emitted_after_genuine_ready"
    unconfigured = prepare(out, "no_sla_bound", "current", deadline=False)
    shutil.copyfile(DEC07_DB, unconfigured / "data_support/quote_batches.sqlite3")
    old_guard, _ = native.run_due(out, unconfigured, "current", "without_run_deadline", at=deadline, exit_code=3)
    assert not old_guard.get("local_inbox_delivery") and not (unconfigured / native.DB).exists()
    return {"before_deadline": before["sessions"][0]["status"], "late": daily, "repeated_observation": replay,
            "recovered": ready, "two_http_reopens": views, "no_retroactive_late": True, "no_approved_rule_no_alert": True}


def confirmed_week(out):
    state = prepare(out, "friday_early_close", "week")
    path = state / "synthetic_quotes.json"
    quotes = native.read(path)
    held = quotes.pop("2021-11-26")
    path.write_text(json.dumps(quotes))
    before_deadline, deadline = "2021-11-26T18:14:59.999999Z", "2021-11-26T18:15:00Z"
    before, _ = native.run_due(out, state, "week", "early_friday_before", at=before_deadline, exit_code=3)
    assert not entries(before, LATE, "2021-11-22", "week")
    assert not entries(before, LATE, "2021-11-26", "day")
    after, _ = native.run_due(out, state, "week", "early_friday_exact", at=deadline, exit_code=3)
    late, = entries(after, LATE, "2021-11-22", "week")
    assert late["status"] == "received" and late["receipt"]["notice"]["session_close_at"] == "2021-11-26T18:00:00Z"
    assert late["receipt"]["notice"]["deadline_at"] == deadline
    assert "2021-11-25" not in late["receipt"]["notice"]["missing_sessions"]
    assert "2021-11-26" in late["receipt"]["notice"]["missing_sessions"]
    repeat, _ = native.run_due(out, state, "week", "early_friday_repeat", at=shifted(deadline, minutes=3), exit_code=3)
    hold, = entries(repeat, LATE, "2021-11-22", "week")
    assert hold == {"status": "already_received", "receipt": late["receipt"]}
    quotes["2021-11-26"] = [{"registered_at": native.now(), "price": held[-1]["price"]}]
    path.write_text(json.dumps(quotes))
    after, _ = native.run_due(out, state, "week", "early_friday_recovered", exit_code=3)
    week, = entries(after, READY, "2021-11-22", "week")
    assert week["status"] == "received"
    with native.portal(out, state, "week_reopened", "week") as (origin, pid):
        html, links = native.inbox(out, origin, "week_reopened")
        assert "周汇总逾期" in html and "周汇总已就绪" in html
        weekly = [report_at(origin, route) for route in links if "period=week" in route and "date=2021-11-22" in route]
        assert len(weekly) == 2
        by_time = {at: row for at, row in weekly}
        assert by_time[deadline]["phase"] == "pending" and by_time[deadline]["metrics"] is None
        reopened = by_time[week["receipt"]["notice"]["report_available_at"]]
        assert reopened["status"] == "ready" and reopened["ledger_snapshot_id"] == week["receipt"]["notice"]["ledger_snapshot_id"]
    return {"previous_as_of": before_deadline, "late": late, "repeated": hold, "recovered": week,
            "real_portal_pid": pid, "historical_wmt_inbox_entries_preserved": 33}


if __name__ == "__main__":
    if sys.argv[1] == "child":
        if sys.argv[5] == "stale_probe":
            stale_probe(Path(sys.argv[2]), sys.argv[6])
        else:
            native.bootstrap(Path(sys.argv[2]), *sys.argv[3:6])
    else:
        label = sys.argv[1]
        native.MERGED = sys.argv[2:] == ["--canonical"]
        assert native.MERGED or len(sys.argv) == 2
        out = HERE / label
        assert out.parent == HERE and out.name.startswith("run-")
        out.mkdir()
        inputs = [native.OLD / "inbox.sqlite3", native.WEEK / "admitted_history.sqlite3",
                  native.ENGINE / "local/policies.sqlite3", native.ENGINE / "local/data_support/quote_batches.sqlite3"]
        protected = {str(p): native.pin(p) for p in inputs}
        daily = current(out)
        weekly = confirmed_week(out)
        assert {str(p): native.pin(p) for p in inputs} == protected
        native.write(out / "RESULT.json", {"status": "NATIVE_MANAGED_LATE_AND_READY_INBOX_READ_BACK",
                     "observed_at": native.now(), "daily_with_actual_05": daily, "weekly_isolated_replay": weekly,
                     "historical_policy_fixture_sha": native.pin(OLD_POLICY), "original_files_preserved": protected,
                     "canonical_modules_used": native.MERGED, "canonical_writes": 0, "external_notifications": 0})
        print(out / "RESULT.json")
