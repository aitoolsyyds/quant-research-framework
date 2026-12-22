"""Read the canonical 05→03→04→Portal boundaries and reopen existing controls."""

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from functools import partial
from hashlib import file_digest
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Thread
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
LOCAL = ENGINE / "local"
FIXTURE = HERE.parent / "wave33/moderator_current_status_d0e71lkc"
HISTORICAL = LANES / "execution/wave9/source_manifest.json"
COMPLETE_WEEK = HERE.parent / "wave33/moderator_canonical_rerun/full_week_original_portal_at_first_complete_time.json"
CHECKED_WEEK = HERE.parent / "wave33/moderator_canonical_rerun/unchanged_legacy_week.json"
SOURCE_DB = LOCAL / "data_support/quote_batches.sqlite3"
POLICY_DB = LOCAL / "policies.sqlite3"

sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches
from domains.historical_performance import admitted, managed_close, managed_close_once
from domains.user_config import managed_close as native
from domains.user_config.page import template
from domains.user_config.routes import UserConfigRoutes
from domains.user_config.store import REQUIRED, STRATEGIES, SimulationPolicies
from serve import PortalHandler


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_bytes())


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def time(value):
    return datetime.fromisoformat(value)


def pin(path):
    if not path.is_file():
        return {"path": str(path), "exists": False}
    with path.open("rb") as source:
        digest = file_digest(source, "sha256").hexdigest()
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": digest}


def guard(event, args):
    if event == "open" and not isinstance(args[0], int):
        access = args[2] or 0
        require(not access & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
                "AUDIT_READ_ONLY_FILE_WRITE_BLOCKED")
    if event in {"os.rename", "os.remove", "os.rmdir", "os.mkdir", "os.link", "os.symlink", "fcntl.flock"}:
        raise ValueError("AUDIT_FILESYSTEM_MUTATION_OR_LOCK_BLOCKED")
    if event in {"socket.bind", "socket.connect"}:
        require(type(args[1]) is tuple and args[1][0] == "127.0.0.1", "AUDIT_LOOPBACK_ONLY")


def inventory(path):
    if not path.is_file():
        return {"present": False, "table_counts": {}}
    require(not any(Path(str(path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm")),
            "READ_ONLY_DATABASE_SNAPSHOT_NOT_SEALED " + str(path))
    with sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
        names = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")]
        counts = {name: db.execute('SELECT count(*) FROM "' + name.replace('"', '""') + '"').fetchone()[0] for name in names}
        kinds = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind")) if "portal_records" in counts else {}
    return {"present": True, "table_counts": counts, "record_kinds": kinds}


def refuse(action):
    try:
        return {"status": "read", "data": action()}
    except (ValueError, sqlite3.Error, OSError) as error:
        return {"status": "refused", "reason": getattr(error, "code", str(error))}


def quote_session(directory, day, at):
    result = refuse(lambda: close_batches.read(directory, at, False, day=day))
    if result["status"] == "read":
        rows = result.pop("data")["revisions"]
        result |= {"session": day, "security_ids": [row["security_id"] for row in rows],
                   "quote_row_count": len(rows), "registered_at": sorted({r["registered_at"] for r in rows})}
    return result


def quote_evidence(now, current_day, latest_close):
    at = stamp(now)
    source = close_batches.authority()
    batches = []
    for batch_id, spec in source["batches"].items():
        if spec["scope"] != close_batches.ACTUAL:
            continue
        document = close_batches.read(SOURCE_DB.parent, at, False, batch=batch_id)
        proof = document["proof"]
        received = time(proof["source_received_at"])
        registered = time(document["registered_at"])
        day = max(spec["dates"])
        before_receipt = refuse(lambda: close_batches.source_payload(batch_id, stamp(received - timedelta(microseconds=1))))
        at_receipt = close_batches.source_payload(batch_id, stamp(received))
        before_registration = quote_session(SOURCE_DB.parent, day, stamp(registered - timedelta(microseconds=1)))
        at_registration = quote_session(SOURCE_DB.parent, day, stamp(registered))
        require(before_receipt["reason"] == "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED" and at_receipt == proof and
                before_registration["reason"] == "CLOSE_BATCH_NOT_VISIBLE" and at_registration["status"] == "read" and
                received <= registered <= now, "05_PROJECT_RECEIPT_OR_STORE_VISIBILITY_CHANGED")
        batches.append({
            "batch_id": batch_id, "scope": proof["scope"], "calendar_version": proof["calendar_version"],
            "covered_dates": spec["dates"], "covered_symbols": spec["tickers"], "stored_quotes": len(proof["rows"]),
            "project_source_received_at": proof["source_received_at"], "registered_at": document["registered_at"],
            "provider_first_publication_known": proof["vendor_first_published_at"] is not None,
            "payload_seal_sha256": proof["response_sha256"], "source_receipt_seal_sha256": proof["source_receipt_sha256"],
            "before_first_source_receipt": before_receipt, "before_registration": before_registration,
            "at_registration": at_registration,
        })
    return {"source_id": source["source_id"], "valuation_basis": source["valuation_basis"], "batches": batches,
            "latest_ended_session": quote_session(SOURCE_DB.parent, latest_close, at),
            "ongoing_ny_date": quote_session(SOURCE_DB.parent, current_day, at)}


class Application(UserConfigRoutes, PortalHandler):
    def log_message(self, *_):
        return


@contextmanager
def serve(state):
    html = (ENGINE / "apps/web/index.html").read_text()
    handler = partial(Application, directory=str(ENGINE), state_dir=state,
                      opportunities_db=state / "opportunities.sqlite3", policy_store=SimulationPolicies(state / "policies.sqlite3"),
                      policy_template=template(html), csrf="local-get-only-audit", research_close_source=HISTORICAL)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def get(server, path, **params):
    address = server + path + ("?" + urlencode(params) if params else "")
    try:
        with build_opener(ProxyHandler({})).open(address, timeout=15) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def official_chain(now, latest, scheduled):
    at = stamp(now)
    approvals = native.registry()["runs"]
    effective = SimulationPolicies(POLICY_DB)
    policies = {}
    for strategy in STRATEGIES:
        status = effective.state(strategy, at)
        policies[strategy] = {"effective_status": status["effective_status"],
                              "draft_exists": status["draft"] is not None, "versions": len(status["versions"])}
    fake = "0" * 64
    native_refusal = refuse(lambda: native.finish(native.replay.shared_store(POLICY_DB), fake, latest, scheduled,
                                                  "unset", fake, read_only=True))
    once_refusal = refuse(lambda: managed_close_once.run_once(LOCAL, fake, date.fromisoformat(latest),
                                                               close_batches.authority()["source_id"], at))
    require(fake not in approvals and native_refusal.get("reason") == once_refusal.get("reason") ==
            "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN", "ABSENT_RUN_NO_WRITE_CONTRACT_CHANGED")
    with serve(LOCAL) as base:
        current_status, current = get(base, "/api/research-close-observation", view="current")
        no_day_code, no_day = get(base, "/api/research-close", strategy="value", period="day",
                                  date=latest, reported_at=at, managed_run=fake)
        monday = date.fromisoformat(latest) - timedelta(days=date.fromisoformat(latest).weekday())
        no_week_code, no_week = get(base, "/api/research-close", strategy="value", period="week",
                                    date=monday.isoformat(), reported_at=at, managed_run=fake)
        sealed_status, archived_view = get(base, "/api/research-close-observation", date="2026-12-07", reported_at=at)
        require(current_status == sealed_status == 200 and no_day_code == no_week_code == 404 and
                no_day.get("error") == "MANAGED_CLOSE_NOT_REGISTERED" and
                no_week.get("error") == "MANAGED_WEEK_RUN_NOT_APPROVED" and
                archived_view["quotes"]["session_row_count"] == 2 and current["date"] == latest,
                f"PORTAL_BOUNDARY_CHANGED current={current_status}:{current.get('status')} "
                f"day={no_day_code}:{no_day.get('error')} week={no_week_code}:{no_week.get('error')} "
                f"market_observation={sealed_status}:{archived_view.get('error')}")
        baseline = read(CHECKED_WEEK)
        old_status, old = get(base, "/api/research-close", strategy=baseline["strategy"], period="week",
                              date=baseline["date"], reported_at=baseline["reported_at"])
        require(old_status == 200 and old == baseline, "ORIGINAL_SEALED_HISTORICAL_WEEK_CHANGED")
    return {
        "registry_03_approved_runs": len(approvals), "native_current_policy_store": inventory(POLICY_DB),
        "policy_states_by_strategy": policies, "policy_fields_required": list(REQUIRED),
        "registry_04_current_sources": len(managed_close.catalog()["current_sources"]),
        "native_04_current_history_store": inventory(admitted.history_path(LOCAL)),
        "native_03_missing_run_read": native_refusal, "native_04_once_missing_run": once_refusal,
        "portal_current": current, "portal_absent_run_day": {"http": no_day_code, **no_day},
        "portal_absent_run_week": {"http": no_week_code, **no_week},
        "portal_actual_market_receipt_observation": archived_view,
        "historical_positive_week": {"scope": "sealed_historical_replay", "date": old["date"],
                                     "run_id": old["original_report"]["run_id"], "ledger_snapshot_id": old["ledger_snapshot_id"],
                                     "native_04_original_report_id": old["original_report"]["report_id"], "status": old["status"],
                                     "observed_http": old_status, "matches_existing_baseline_exactly": True},
    }


def existing_control(now):
    receipt_file = FIXTURE / "publish_using_real_marks_in_private_state.stdout"
    seeded = read(receipt_file)
    fixture_registry = FIXTURE / "test_registry.json"
    state = FIXTURE / "private"
    run = seeded["source_run_id"]
    closure = seeded["native_close"]
    published = seeded["daily_report"]
    session = seeded["session_date"]
    old_cutoff = published["registered_at"]
    with patch.multiple(native, REGISTRY=fixture_registry, REGISTRY_SHA=pin(fixture_registry)["sha256"]):
        registry = native.registry()
        approval = registry["runs"][run]
        cal = native.sessions(registry["calendar"], include_previous=True)
        store = native.replay.shared_store(state / "policies.sqlite3")
        with store.transaction() as db:
            cfg, _, chain, _ = native.context(store, db, run, approval["policy_id"], approval, cal)
            previous_id = chain[closure["event_upper_seq"]]["previous_ledger_id"]
        reloaded = native.finish(store, run, session, cal[session], approval["policy_id"], previous_id,
                                 read_only=True)["receipt"]
        original = managed_close.read(state, run, cfg["strategy_id"], session, old_cutoff)
        with serve(state) as base:
            params = dict(strategy=cfg["strategy_id"], date=session, managed_run=run)
            early_code, early = get(base, "/api/research-close", **params, period="day",
                                    reported_at=stamp(time(old_cutoff) - timedelta(microseconds=1)))
            day_code, day = get(base, "/api/research-close", **params, period="day", reported_at=old_cutoff)
            week_code, week = get(base, "/api/research-close", **params, period="week", reported_at=stamp(now))
    require(early_code == day_code == week_code == 200 and early["reason"] == "managed_daily_report_not_visible" and
            original == day["managed_close"] and original["source_run_id"] == run and
            day["ledger_snapshot_id"] == reloaded["ledger_snapshot_id"] == closure["ledger_snapshot_id"] and
            original["report"]["source_ledger_id"] == reloaded["ledger_snapshot_id"] and
            day["ledger_event_upper_seq"] == reloaded["event_upper_seq"] == closure["event_upper_seq"] and
            original["report"]["report_id"] == published["report_id"] and original["receipt_id"] == published["receipt_id"] and
            week["managed_week"]["source_run_id"] == run and week["metrics"] is None,
            "SAME_03_04_PORTAL_RUN_LEDGER_OR_CLOCK_MISMATCH")
    synth = read(COMPLETE_WEEK)
    return {
        "scope": "existing_isolated_managed_book_with_licensed_05_marks", "run_id": run, "session": session,
        "ledger_snapshot_id": reloaded["ledger_snapshot_id"], "event_upper_seq": reloaded["event_upper_seq"],
        "previous_session": reloaded["previous_session_date"],
        "previous_snapshot_id": reloaded["previous_close_ledger_id"], "native_03_recorded_at": reloaded["recorded_at"],
        "native_04_quote_cutoff": original["quote_cutoff"], "native_04_registered_at": original["registered_at"],
        "native_04_receipt_id": original["receipt_id"], "native_04_report_id": original["report"]["report_id"],
        "native_03_04_and_portal_same_run_ledger": True, "portal_before_04_publication": early["reason"],
        "portal_daily": day["status"], "portal_weekly": week["status"], "missing_04_daily_sessions": week["missing_sessions"],
        "weekly_sessions": week["managed_week"]["sessions"],
        "complete_week_reference": {"scope": "isolated_managed_book_with_synthetic_quotes_and_official_calendar",
                                    "status": synth["status"], "date": synth["date"], "source_run_id": synth["managed_week"]["source_run_id"],
                                    "ledger_snapshot_id": synth["ledger_snapshot_id"], "file": pin(COMPLETE_WEEK)},
    }


def audit():
    now = datetime.now(timezone.utc)
    ny = now.astimezone(ZoneInfo("America/New_York"))
    schedule = native.registry()["calendar"]
    calendar = native.sessions(schedule)
    official_schedule = native.reference(schedule["schedule"])
    today = ny.date().isoformat()
    latest = next(day for day in reversed(calendar) if time(calendar[day]) <= now)
    todays_core = next((r for r in official_schedule[schedule["calendar_rows"]] if r["date"] == today), None)
    tracked = [
        native.REGISTRY, managed_close.CATALOG, close_batches.AUTHORITY, SOURCE_DB, POLICY_DB, admitted.history_path(LOCAL),
        LOCAL / "opportunities.sqlite3", FIXTURE / "test_registry.json", FIXTURE / "private/policies.sqlite3",
        FIXTURE / "private/admitted_history.sqlite3", FIXTURE / "private/data_support/quote_batches.sqlite3",
        FIXTURE / "publish_using_real_marks_in_private_state.stdout", HISTORICAL, CHECKED_WEEK,
        ENGINE / "serve.py", ENGINE / "domains/historical_performance/managed_close_once.py",
    ]
    protected = [pin(path) for path in tracked]
    evidence = {
        "verified_at_utc": stamp(now), "verified_at_new_york": ny.isoformat(),
        "verified_at_melbourne": now.astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
        "ongoing_ny_date": today, "last_ended_nyse_session": latest, "last_nyse_close_at": calendar[latest],
        "ongoing_session": todays_core, "latest_completed_date_is_current_ny_date": today == latest,
        "canonical_05": quote_evidence(now, today, latest),
        "canonical_03_04_portal": official_chain(now, latest, calendar[latest]),
        "reopened_existing_isolated_case": existing_control(now),
        "input_pins_and_missing_paths": protected,
    }
    require(protected == [pin(path) for path in tracked], "OBSERVED_CANONICAL_OR_CONTROL_FILES_CHANGED_DURING_AUDIT")
    return {"status": "PASS_READ_ONLY_CHAIN_BOUNDARY", **evidence, "shared_writes": 0,
            "new_approvals": 0, "orders": 0, "new_external_requests": 0, "external_notifications": 0}


if __name__ == "__main__":
    sys.addaudithook(guard)
    print(json.dumps(audit(), ensure_ascii=False, indent=2))
