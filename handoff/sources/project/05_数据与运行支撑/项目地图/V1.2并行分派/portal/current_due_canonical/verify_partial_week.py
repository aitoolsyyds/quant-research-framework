"""Check the original managed-week consumer with a private run starting midweek."""
from contextlib import closing, contextmanager
from datetime import date, timedelta
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import selectors
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

from verify_due import ENGINE, PROJECT, W33, pin, read, write

sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches
from domains.historical_performance import managed_close_once, managed_week
from domains.user_config import managed_close as native
from performance import instant, timestamp


BASE = W33 / "moderator_canonical_rerun"
FULL = BASE / "synthetic_week"
ORIGINAL_AUTHORITY = FULL / "isolated_registry.json"
QUOTES = FULL / "synthetic_quotes.json"
WEEK = date(2021, 11, 22)
BEFORE_WEEK = date(2021, 11, 15)
BASELINE = "2021-11-23"
HERE = Path(__file__).resolve().parent


@contextmanager
def control(registry, quotes):
    fixture_path = W33.parent / "wave32/isolated_week_entry.py"
    spec = spec_from_file_location("existing_synthetic_week_feed", fixture_path)
    fixture = module_from_spec(spec)
    paths = sys.path[:]
    try:
        spec.loader.exec_module(fixture)
    finally:
        sys.path[:] = paths
    fixture.WAVE = quotes.parent.parent
    with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)["sha256"]), \
            patch.object(close_batches, "valuation_marks"):
        fixture.synthetic_feed(quotes, registry)
        yield


def stage_partial(state):
    state.mkdir()
    (state / "data_support").mkdir()
    shutil.copyfile(QUOTES, state / QUOTES.name)
    shutil.copyfile(FULL / "policies.sqlite3", state / "policies.sqlite3")
    registry = read(ORIGINAL_AUTHORITY)
    run, = registry["runs"]
    origin = registry["calendar"]
    authority = native.reference(origin["authority"])
    rows = native.reference(origin["schedule"])["trading_with_anchors"]
    schedule = {"source_authority": origin["authority"],
                "cash_core_sessions": [row for day, row in sorted(rows.items())
                                       if authority["start"] <= day <= authority["end"]],
                "boundary_anchors": {authority["previous_session"]: rows[authority["previous_session"]]}}
    origin["calendar_rows"] = "cash_core_sessions"
    origin["schedule"] = write(state / "scoped_test_calendar.json", schedule)
    db_path = state / "policies.sqlite3"
    with closing(sqlite3.connect(db_path)) as db, db:
        chain = [json.loads(raw) for raw, in db.execute(
            "SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq<=2 ORDER BY seq", (run,))]
        start, trade, settled = chain
        assert [row["kind"] for row in chain] == ["initial_cash", "rebalance", "settle"]
        settled = {key: value for key, value in settled.items() if key != "ledger_id"}
        settled["as_of"] = timestamp(rows[BASELINE]["close_at"])
        settled["ledger_id"] = native.engine.hash_body(settled)
        db.execute("DELETE FROM portfolio_events WHERE run_id=? AND seq>2", (run,))
        db.execute("DELETE FROM portal_records WHERE kind=?", (native.KIND,))
        db.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=2",
                   (native.engine.encoded(settled), run))
    approval = registry["runs"][run]
    approval["opening_baseline"] = {"session_date": BASELINE, "ledger_snapshot_id": settled["ledger_id"],
                                    "event_upper_seq": 2}
    approval["native_snapshot_ids"] = {str(row["event_upper_seq"]): row["ledger_id"]
                                       for row in (start, trade, settled)}
    path = state / "isolated_registry.json"
    write(path, registry)
    return path, run


def portal_read(out, registry, run, ready, outside):
    with (out / "portal_reopen.stderr").open("w") as errors:
        server = subprocess.Popen([sys.executable, "-B", str(Path(__file__).resolve()), "serve", str(registry)],
                                  cwd=ENGINE, stdout=subprocess.PIPE, stderr=errors, encoding="utf-8")
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(server.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=12), "Portal did not start"
                line = server.stdout.readline().strip()
            assert line.startswith("Investment OS: http://127.0.0.1:"), line
            base = line.removeprefix("Investment OS: ").removesuffix("/apps/web/")
            http = build_opener(ProxyHandler({}))
            for report in (ready, outside):
                query = urlencode({"strategy": report["strategy"], "period": "week", "date": report["date"],
                                    "managed_run": run, "reported_at": report["reported_at"]})
                with http.open(base + "/api/research-close?" + query, timeout=10) as reply:
                    assert reply.status == 200 and json.load(reply) == report
            with http.open(base + "/apps/web/research-close.js", timeout=10) as reply:
                assert "（部分交易日）" in reply.read().decode()
        finally:
            if server.poll() is None:
                server.terminate()
            server.communicate(timeout=10)
    assert server.returncode == -signal.SIGTERM


def verify(out):
    baseline = read(BASE / "full_week_original_portal_at_first_complete_time.json")
    trusted = [pin(path) for path in (ORIGINAL_AUTHORITY, QUOTES, FULL / "policies.sqlite3",
                                    FULL / "admitted_history.sqlite3")]
    run, = read(ORIGINAL_AUTHORITY)["runs"]
    with control(ORIGINAL_AUTHORITY, QUOTES):
        reread = managed_week.read(FULL, run, baseline["strategy"], WEEK, baseline["reported_at"])
    assert reread == baseline, "FULL_HISTORICAL_WEEK_CHANGED"
    state = out / "partial"
    registry, run = stage_partial(state)
    with control(registry, state / QUOTES.name):
        mark_clock = read(state / QUOTES.name)["2021-11-24"][0]["registered_at"]
        source = close_batches.authority()["source_id"]
        outside = managed_week.read(state, run, "mom12m", BEFORE_WEEK, mark_clock)
        assert outside["status"] == "outside_run_coverage"
        assert outside["metrics"] is None and outside["missing_sessions"] == []
        pending = managed_week.read(state, run, "mom12m", WEEK, mark_clock)
        assert pending["missing_sessions"] == ["2021-11-24", "2021-11-26"] and pending["metrics"] is None
        wed = managed_close_once.run_once(state, run, date(2021, 11, 24), source, mark_clock, isolated=True)
        assert wed["status"] == "completed" and wed["week"]["missing_sessions"] == ["2021-11-26"]
        fri = managed_close_once.run_once(state, run, date(2021, 11, 26), source, mark_clock, isolated=True)
        assert fri["status"] == "completed" and fri["week"]["status"] == "ready"
        at = fri["daily_report"]["registered_at"]
        prior = timestamp((instant(at) - timedelta(microseconds=1)).isoformat())
        before_publication = managed_week.read(state, run, "mom12m", WEEK, prior)
        ready = managed_week.read(state, run, "mom12m", WEEK, at)
    assert before_publication["missing_sessions"] == ["2021-11-26"]
    info = ready["managed_week"]
    assert ready["phase"] == "ready" and info["coverage"] == {
        "included_sessions": ["2021-11-24", "2021-11-26"],
        "before_run_sessions": ["2021-11-22", "2021-11-23"],
    }
    assert info["opening_session"] == BASELINE and info["holidays"][0]["date"] == "2021-11-25"
    assert info["sessions"][-1]["close_type"] == "early"
    assert info["opening_snapshot_id"] == wed["native_close"]["previous_close_ledger_id"]
    assert ready["ledger_snapshot_id"] == fri["native_close"]["ledger_snapshot_id"]
    assert [part["date"] for part in info["daily_dependencies"]] == ["2021-11-24", "2021-11-26"]
    portal_read(out, registry, run, ready, outside)
    assert trusted == [pin(path) for path in (ORIGINAL_AUTHORITY, QUOTES, FULL / "policies.sqlite3",
                                               FULL / "admitted_history.sqlite3")]
    write(out / "RESULT.json", {"status": "PASS", "quote_scope": "isolated_synthetic_week_feed",
                               "archived_full_week_unchanged": True, "original_portal_http_readback": True,
                               "outside": outside, "pending": pending,
                               "before_publication": before_publication, "ready_partial_week": ready,
                               "unchanged_fixture_pins": trusted})


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "serve":
        from serve import main

        registry = Path(sys.argv[2]).resolve()
        assert registry.is_relative_to(HERE)
        source = HERE.parents[1] / "execution/wave9/source_manifest.json"
        sys.argv = ["serve.py", "--port", "0", "--state-dir", str(registry.parent),
                    "--research-close-source", str(source)]
        with control(registry, registry.parent / QUOTES.name):
            main()
    else:
        output = Path(mkdtemp(prefix="partial-week-", dir=HERE))
        verify(output)
        print(output / "RESULT.json")
