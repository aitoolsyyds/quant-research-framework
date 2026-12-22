"""Exercise the canonical due CLI with private copies of existing approved controls."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import selectors
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
W33 = HERE.with_name("wave33")
ANCHOR_BOOK = W33 / "moderator_current_status_d0e71lkc"
CHAIN_BOOK = W33 / "moderator_canonical_rerun/actual_delayed"
MODULE = "domains.historical_performance.managed_close_due"
SEEN = "2026-12-08T05:57:34.992972Z"
NOT_SEEN = "2026-12-08T05:57:34.992971Z"
NOT_CLOSED = "2026-12-07T20:59:59.999999Z"


def pin(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha256(path.read_bytes()).hexdigest()}


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    return pin(path)


def read(path):
    return json.loads(path.read_text())


def counts(state):
    def count(file, kind):
        path = state / file
        if not path.is_file():
            return 0
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute("SELECT COUNT(*) FROM portal_records WHERE kind=?", (kind,)).fetchone()[0]

    return {"native_03": count("policies.sqlite3", "03_managed_daily_close"),
            "reports_04": count("admitted_history.sqlite3", "managed_day_close_report"),
            "sources_04": count("admitted_history.sqlite3", "managed_day_close_source")}


def fixture(state, origin, *, midcalendar=False):
    anchored = origin == ANCHOR_BOOK
    registry_source = origin / ("test_registry.json" if anchored else "isolated_03_registry.json")
    source = origin / "private" if anchored else origin
    registry = read(registry_source)
    state.mkdir()
    shutil.copy2(source / "policies.sqlite3", state)
    shutil.copytree(source / "data_support", state / "data_support")
    with closing(sqlite3.connect(state / "policies.sqlite3")) as db, db:
        # Roll the isolated control to its already registered native pre-close prefix.
        db.execute("DELETE FROM portfolio_events WHERE json_extract(snapshot, '$.kind')='daily_close'")
        db.execute("DELETE FROM portal_records WHERE kind='03_managed_daily_close'")
        if anchored:
            sys.path.insert(0, str(ENGINE))
            from domains.user_config import managed_close as native

            for run, approval in registry["runs"].items():
                raw, = db.execute("SELECT config FROM portfolio_runs WHERE run_id=?", (run,)).fetchone()
                config = json.loads(raw)
                assert approval["source_scope"] == config["scope"] == native.CURRENT
                config["scope"] = approval["source_scope"] = native.CONTROL
                encoded, digest = native.document(config)
                approval["config_sha256"] = digest
                db.execute("UPDATE portfolio_runs SET config=? WHERE run_id=?", (encoded, run))
    if midcalendar:
        refs = registry["calendar"]
        schedule = read(PROJECT / refs["schedule"]["path"])
        authority = read(PROJECT / refs["authority"]["path"])
        prior_fourth = schedule["boundary_anchors"]["2026-12-04"]
        legacy = read(CHAIN_BOOK / "isolated_03_registry.json")
        prior_third = read(PROJECT / legacy["calendar"]["schedule"]["path"])["trading_with_anchors"]["2026-12-03"]
        authority.update(start="2026-12-04", previous_session="2026-12-03", scope="isolated_calendar_control")
        refs["authority"] = write(state / "calendar_authority.json", authority)
        schedule["source_authority"] = refs["authority"]
        schedule["cash_core_sessions"].insert(0, prior_fourth)
        schedule["boundary_anchors"]["2026-12-03"] = prior_third
        refs["schedule"] = write(state / "calendar_schedule.json", schedule)
        assert next(iter(registry["runs"].values()))["opening_baseline"]["session_date"] == "2026-12-04"
    path = state / "registry.json"
    write(path, registry)
    assert counts(state) == {"native_03": 0, "reports_04": 0, "sources_04": 0}
    return path


def execute(out, name, cutoff, state=None, registry=None, *, code=0, kill=False):
    command = [sys.executable, "-B"]
    if registry:
        command += [str(__file__), "--child-registry", str(registry)]
        if kill:
            command += ["--kill-after-03"]
        command += ["--"]
    else:
        command += ["-m", MODULE]
    command += ["--as-of", cutoff]
    if state:
        command += ["--state-dir", str(state)]
    if registry:
        command += ["--isolated-batch-control"]
    job = subprocess.run(command, cwd=ENGINE, capture_output=True, text=True, timeout=40, check=False)
    assert job.returncode == code, (name, job.returncode, job.stdout, job.stderr)
    result = json.loads(job.stdout) if job.stdout else None
    write(out / f"{name}.json", {"returncode": job.returncode, "command": command,
                               "result": result, "stderr": job.stderr, "counts": counts(state) if state else None})
    return result


def child(registry, kill, serve, args):
    import os

    sys.path.insert(0, str(ENGINE))
    from domains.historical_performance import managed_batch_close, managed_close_due
    from domains.user_config import managed_close

    registry = registry.resolve()
    assert registry.is_relative_to(HERE)
    managed_close.REGISTRY = registry
    managed_close.REGISTRY_SHA = pin(registry)["sha256"]
    if serve:
        import serve as portal

        sys.argv = ["serve.py", *args]
        portal.main()
        return
    if kill:
        def die(*args, **kwargs):
            os.kill(os.getpid(), signal.SIGKILL)

        managed_batch_close.publish = die
    sys.argv = [MODULE, *args]
    managed_close_due.main()


def portal_read(out, state, registry, report):
    source = HERE.parents[1] / "execution/wave9/source_manifest.json"
    args = [sys.executable, "-B", str(__file__), "--child-registry", str(registry), "--serve", "--",
            "--port", "0", "--state-dir", str(state), "--research-close-source", str(source)]
    rows = {}
    with (out / "portal_reopened.stderr").open("w") as log:
        process = subprocess.Popen(args, cwd=ENGINE, stdout=subprocess.PIPE, stderr=log, encoding="utf-8")
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=12), "Portal native port not returned"
                line = process.stdout.readline().strip()
            assert line.startswith("Investment OS: http://127.0.0.1:"), line
            base = line.removeprefix("Investment OS: ").removesuffix("/apps/web/")
            with build_opener(ProxyHandler({})).open(base + "/apps/web/", timeout=10) as response:
                assert response.status == 200
            query = {"strategy": report["strategy"], "date": report["session_date"],
                     "managed_run": report["source_run_id"], "reported_at": report["daily_report"]["registered_at"]}
            for period in ("day", "week"):
                url = base + "/api/research-close?" + urlencode({**query, "period": period})
                with build_opener(ProxyHandler({})).open(url, timeout=10) as response:
                    assert response.status == 200
                    rows[period] = json.load(response)
        finally:
            if process.poll() is None:
                process.terminate()
            process.communicate(timeout=10)
    assert process.returncode == -signal.SIGTERM
    assert rows["day"]["ledger_snapshot_id"] == report["native_close"]["ledger_snapshot_id"]
    assert rows["day"]["ledger_event_upper_seq"] == report["native_close"]["event_upper_seq"]
    assert rows["week"]["missing_sessions"] == report["week"]["missing_sessions"]
    return write(out / "portal_reopened.json", rows)


def run(out):
    out.mkdir()
    canonical = [ENGINE / "local/policies.sqlite3", ENGINE / "local/data_support/quote_batches.sqlite3",
                 ENGINE / "domains/user_config/managed_close_registry.json"]
    original = [pin(path) for path in canonical]
    assert execute(out, "canonical_no_authorized_run", SEEN)["status"] == "no_approved_run"
    unknown = execute(out, "canonical_cannot_override_scope", SEEN, out / "nonexistent", code=2)
    assert unknown["reason"] == "MANAGED_CLOSE_DUE_STATE_SCOPE_MISMATCH"
    assert not (out / "nonexistent").exists()

    state = out / "anchor"
    reg = fixture(state, ANCHOR_BOOK)
    assert execute(out, "before_market_close", NOT_CLOSED, state, reg)["status"] == "not_due"
    assert counts(state)["native_03"] == 0
    before = execute(out, "before_quote_registration", NOT_SEEN, state, reg, code=3)
    assert before["status"] == "awaiting_inputs" and len(before["sessions"]) == 1
    pending = before["sessions"][0]
    assert pending["status"] == "awaiting_05_quote_receipt" and pending["native_close"]["status"] == "closed"
    assert counts(state) == {"native_03": 1, "reports_04": 0, "sources_04": 0}
    after = execute(out, "quote_arrival", SEEN, state, reg)["sessions"][0]
    assert after["status"] == "completed" and after["week"]["missing_sessions"] == [
        "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
    assert after["native_close"] == {**pending["native_close"], "status": "replayed"}
    assert execute(out, "repeat_same_quote", SEEN, state, reg)["sessions"][0] == after

    state = out / "legacy_multiple_days"
    reg = fixture(state, CHAIN_BOOK)
    multi = execute(out, "ordered_catchup_existing_legacy_calendar", SEEN, state, reg, code=3)
    assert [row["session_date"] for row in multi["sessions"]] == ["2026-12-04", "2026-12-07"]
    assert [row["status"] for row in multi["sessions"]] == ["awaiting_prior_native_close", "completed"]
    assert counts(state) == {"native_03": 2, "reports_04": 1, "sources_04": 1}

    state = out / "midcalendar"
    reg = fixture(state, ANCHOR_BOOK, midcalendar=True)
    execute(out, "kill_after_03_commit", SEEN, state, reg, code=-signal.SIGKILL, kill=True)
    assert counts(state) == {"native_03": 1, "reports_04": 0, "sources_04": 0}
    resumed = execute(out, "restart_midcalendar_opening", SEEN, state, reg)["sessions"][0]
    assert resumed["native_close"]["previous_session_date"] == "2026-12-04"
    assert resumed["native_close"]["status"] == "replayed" and resumed["daily_report"]
    assert resumed["daily_report"]["ledger_snapshot_id"] == resumed["native_close"]["ledger_snapshot_id"]
    assert counts(state) == {"native_03": 1, "reports_04": 1, "sources_04": 1}
    reopened = portal_read(out, state, reg, resumed)
    assert original == [pin(path) for path in canonical]
    write(out / "RESULT.json", {"status": "PASS", "canonical_current_approved_runs": 0,
                               "authorized_production_operations": 0, "source": "existing licensed Sharadar close marks",
                               "canonical_pins_unchanged": original, "first_session": after,
                               "ordered_recovery": [row["status"] for row in multi["sessions"]],
                               "midcalendar_first_session_after_sigkill": resumed,
                               "original_portal_http_reopened": reopened,
                               "records": sorted(path.name for path in out.glob("*.json"))})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--child-registry", type=Path)
    parser.add_argument("--kill-after-03", action="store_true")
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--out", type=Path)
    args, remainder = parser.parse_known_args()
    if args.child_registry:
        child(args.child_registry, args.kill_after_03, args.serve, remainder[1:])
    else:
        output = args.out.resolve()
        assert output.is_relative_to(HERE)
        run(output)
        print(output / "RESULT.json")
