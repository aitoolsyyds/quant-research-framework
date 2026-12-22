"""Drain a bounded historical close plan into durable local work receipts."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import sqlite3

from calendar_adapter import CALENDAR, HERE, SEALED_REPLAY_SOURCE, digest, read, replay, scoped
from worker_status import checked, clock, serialized, view

PLAN = HERE / "historical_plan.json"
DDL = (
    """CREATE TABLE IF NOT EXISTS worker_manifest (
       singleton INTEGER PRIMARY KEY CHECK(singleton=1), body TEXT NOT NULL, digest TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS worker_attempts (
       id INTEGER PRIMARY KEY, ordinal INTEGER NOT NULL, event_key TEXT NOT NULL,
       started_at TEXT NOT NULL, pid INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS worker_receipts (
       ordinal INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE,
       published_at TEXT NOT NULL UNIQUE, body TEXT NOT NULL, digest TEXT NOT NULL)""",
)


def require(condition, why):
    if not condition:
        raise ValueError(why)


def now():
    return clock(datetime.now(timezone.utc).isoformat())


def load_plan(path):
    plan = json.loads(path.read_bytes())
    require(plan["schema"] == "05.historical-close-worker-plan.v1", "PLAN_SCHEMA_INVALID")
    source = SEALED_REPLAY_SOURCE
    accepted_files = {"03.sqlite3", "03_packet.json", "04_input.json", "04_report.json", "calendar.json",
                      "close_bundle.json", "withheld_early_close.json"}
    require(set(plan["archives"]) == accepted_files, "PLAN_SOURCE_FILE_SET_INVALID")
    require(all(digest(source / name) == expected for name, expected in plan["archives"].items())
            and digest(CALENDAR) == plan["calendar_authority_sha256"]
            and digest(source.parent / "verification.json") == plan["independent_acceptance_sha256"]
            and digest(CALENDAR.parent / "run_due_calendar.py") == plan["wave11_worker_sha256"],
            "ACCEPTED_ARCHIVE_PIN_CHANGED")
    events = plan["events"]
    keys = [event["key"] for event in events]
    times = [clock(event["scheduled_market_at"]) for event in events]
    require(bool(events) and len(set(keys)) == len(events) and times == sorted(set(times))
            and all(event["archive"] in {"close_bundle.json", "withheld_early_close.json"} for event in events),
            "PLAN_EVENTS_MUST_BE_ORDERED_AND_UNIQUE")
    report = json.loads((source / "04_report.json").read_bytes())
    manifest = {"plan_id": plan["plan_id"], "plan_sha256": digest(path), "mode": "bounded_historical_replay",
                "04_report_id": report["report_id"], "calendar_authority_sha256": plan["calendar_authority_sha256"],
                "live_vendor_arrived_at_utc": None, "external_delivery": False}
    return plan, manifest


def register_plan(db, manifest):
    with db:
        for ddl in DDL:
            db.execute(ddl)
        db.execute("INSERT INTO worker_manifest VALUES (1,?,?) ON CONFLICT(singleton) DO NOTHING",
                   serialized(manifest))
        accepted = checked(*db.execute("SELECT body,digest FROM worker_manifest WHERE singleton=1").fetchone())
        require(accepted == manifest, "WORKER_ALREADY_BOUND_TO_OTHER_PLAN")


def projected_state(path):
    data = read(path)
    require(data["delivered"] == 0, "LOCAL_WORKER_MUST_NOT_DELIVER_OUTBOX")
    weeks = []
    for key, item in data["latest"].items():
        weekly = item["weekly"]
        periods = {"week": key, "status": weekly["status"],
                   "ready_days": sum(row["status"] == "ready" for row in item["sessions"])}
        if weekly["status"] == "ready":
            periods.update(closing_nav=weekly["closing_nav"], valuation_as_of=weekly["valuation_as_of"])
        weeks.append(periods)
    return {"observations": len(data["observations"]), "weeks": weeks, "local_pending": len(data["outbox"]),
            "external_delivered": 0, "checkpoint_sha256": digest(path)}


def drain(state, through, limit, plan_path=PLAN, *, after_apply=None):
    state = scoped(state)
    require(type(limit) is int and 1 <= limit <= 100, "LIMIT_MUST_BE_1_TO_100")
    through = clock(through)
    plan, manifest = load_plan(plan_path)
    state.mkdir(exist_ok=True)
    outcomes = {"attempted": 0, "completed_now": [], "already_completed": [], "remaining_due": 0}
    with scoped(state / "worker.lock").open("a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("WORKER_STATE_ALREADY_LEASED") from None
        with closing(sqlite3.connect(scoped(state / "worker.sqlite3"))) as journal:
            register_plan(journal, manifest)
            checkpoint_db = scoped(state / "close.sqlite3")
            latest = journal.execute("SELECT body,digest FROM worker_receipts ORDER BY ordinal DESC LIMIT 1").fetchone()
            if latest:
                require(checkpoint_db.is_file(), "WORKER_CHECKPOINT_DB_MISSING")
                previous = checked(*latest)["checkpoint"]
                current = projected_state(checkpoint_db)
                require(current["observations"] > previous["observations"] or current == previous,
                        "WORKER_CHECKPOINT_HISTORY_REGRESSED")
            for ordinal, event in enumerate(plan["events"], 1):
                scheduled = clock(event["scheduled_market_at"])
                if scheduled > through:
                    break
                key = event["key"]
                prior = journal.execute("SELECT body,digest FROM worker_receipts WHERE ordinal=?", (ordinal,)).fetchone()
                if prior:
                    existing = checked(*prior)
                    require(existing["key"] == key and existing["plan_sha256"] == manifest["plan_sha256"],
                            "EXISTING_RECEIPT_EVENT_BINDING_CHANGED")
                    outcomes["already_completed"].append(key)
                    continue
                if outcomes["attempted"] >= limit:
                    outcomes["remaining_due"] += 1
                    continue
                started = now()
                with journal:
                    attempt = journal.execute(
                        "INSERT INTO worker_attempts(ordinal,event_key,started_at,pid) VALUES (?,?,?,?)",
                        (ordinal, key, started, os.getpid()),
                    ).lastrowid
                outcomes["attempted"] += 1
                bundle = SEALED_REPLAY_SOURCE / event["archive"]
                archive = json.loads(bundle.read_bytes())
                replay_result = replay(SEALED_REPLAY_SOURCE, checkpoint_db, scheduled, bundle,
                                       plan["archives"][event["archive"]])
                snapshot = projected_state(checkpoint_db)
                if after_apply:
                    after_apply(key)
                published = now()
                previous = journal.execute("SELECT MAX(published_at) FROM worker_receipts").fetchone()[0]
                require(started <= published and (previous is None or published > previous),
                        "WORKER_WALL_CLOCK_REGRESSION")
                receipt = {
                    "ordinal": ordinal, "key": key, "scheduled_market_at": scheduled,
                    "started_at_utc": started, "published_at_utc": published,
                    "pid": os.getpid(), "attempt_id": attempt,
                    "archive_prepared_at_utc": archive["local_prepared_at_utc"],
                    "archive_sha256": plan["archives"][event["archive"]], "archive_role": archive["input_mode"],
                    "live_vendor_arrived_at_utc": None, "plan_sha256": manifest["plan_sha256"],
                    "checkpoint_outcomes": replay_result["outcomes"], "checkpoint": snapshot,
                }
                with journal:
                    journal.execute("INSERT INTO worker_receipts VALUES (?,?,?,?,?)",
                                    (ordinal, key, published, *serialized(receipt)))
                outcomes["completed_now"].append(key)
    return outcomes


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    verbs = cli.add_subparsers(dest="verb", required=True)
    run = verbs.add_parser("drain")
    run.add_argument("--state", required=True, type=Path)
    run.add_argument("--through", required=True, help="Replay clock cutoff. Requires an explicit time zone.")
    run.add_argument("--limit", required=True, type=int, help="Maximum number of new event attempts (1–100).")
    run.add_argument("--plan", type=Path, default=PLAN)
    reader = verbs.add_parser("read")
    reader.add_argument("--state", required=True, type=Path)
    reader.add_argument("--reported-at", required=True)
    args = cli.parse_args()
    result = (drain(args.state, args.through, args.limit, args.plan) if args.verb == "drain"
              else view(scoped(args.state) / "worker.sqlite3", args.reported_at))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
