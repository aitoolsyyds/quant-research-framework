"""Locate and verify the latest common snapshot in the approved WMT close stream."""
import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[4]
LANES=HERE.parents[1]
NATIVE=LANES/"execution/wave15"
SEALED=NATIVE.parent/"wave11/moderator_recheck/input"
PUBLISHED=NATIVE/"moderator_continuation_run_01"
PORTAL=PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
ACTUAL=PORTAL/"local/policies.sqlite3"
sys.path.insert(0,str(NATIVE))
from calendar_adapter import IDENTITY, calendar, prices
from historical_close import closing_snapshot
from historical_portfolio import load_book
from historical_03_to_04 import report_inputs
from performance import build_report, document
sys.path.insert(0,str(PORTAL))
from domains.historical_performance import close_reports, worker_status


def blob(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def query(path, statement):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
        return db.execute(statement).fetchall()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def latest_common(requested=None):
    plan=blob(NATIVE/"historical_plan.json")
    require(all(digest(SEALED/name)==expected for name,expected in plan["archives"].items()),
            "APPROVED_CLOSE_SOURCE_HASH_MISMATCH")
    public=worker_status.view(PUBLISHED/"worker_state/worker.sqlite3",datetime.now(timezone.utc).isoformat())
    manifest=public["worker"]
    require(manifest["mode"]=="bounded_historical_replay"
            and manifest["plan_sha256"]==digest(NATIVE/"historical_plan.json")
            and manifest["external_delivery"] is False,"APPROVED_WORKER_SCOPE_MISMATCH")
    head=public["events"][-1]
    close_db=PUBLISHED/"worker_state/close.sqlite3"
    close_reports.seal(close_db,head["checkpoint"]["checkpoint_sha256"])
    original=blob(SEALED/"04_report.json")
    bundle=blob(SEALED/"close_bundle.json")
    require(manifest["04_report_id"]==bundle["report_id"]==original["report_id"],"APPROVED_04_REPORT_MISMATCH")
    markets=calendar()
    _, adjusted, price_evidence=prices(markets)
    require(bundle["calendar_sha256"]==document(markets)[1], "APPROVED_PRICE_CALENDAR_MISMATCH")
    packet=blob(SEALED/"03_packet.json")
    book=load_book(SEALED/"03.sqlite3",document(packet)[1])
    frozen_input=blob(SEALED/"04_input.json")
    require(document(book)[1]==bundle["book_sha256"] and book["run_id"]==bundle["run"]["run_id"]
            and frozen_input==report_inputs(book,original["first_input_complete_at"])
            and build_report(frozen_input)==original, "APPROVED_03_04_REBUILD_MISMATCH")
    require(bundle["vendor_historical_arrived_at_utc"] is None,
            "APPROVED_HISTORICAL_SOURCE_CLOCK_CHANGED")

    ready={}
    observations={}
    for seq, observed, payload, seal in query(close_db,"SELECT sequence,as_of,body,digest FROM observations ORDER BY sequence"):
        row=worker_status.checked(payload,seal)
        publisher=next(event for event in public["events"] if seq<=event["checkpoint"]["observations"])
        require(row["run_id"]==book["run_id"] and row["strategy_id"]==book["config"]["strategy_id"]
                and row["as_of"]==observed and worker_status.clock(observed)<=publisher["published_at_utc"]
                and row["weekly"]["report_id"]==original["report_id"],"WORKER_OBSERVATION_SCOPE_MISMATCH")
        observations[(observed,row["week"])]=(row,publisher)
        for day in row["sessions"]:
            if day["status"]=="ready":
                require(day["report_id"]==original["report_id"],"WORKER_DAILY_REPORT_MISMATCH")
                ready[day["key"]]=(row["week"],day)

    inbox_notices={}
    for seq, payload, seal in query(close_db,"SELECT sequence,body,digest FROM outbox ORDER BY sequence"):
        notice=worker_status.checked(payload,seal)
        require(notice["run_id"]==book["run_id"] and notice["evidence"]["report_id"]==original["report_id"]
                and notice["scope"]=="historical_research_only","WORKER_NOTICE_SCOPE_MISMATCH")
        if notice["kind"] in ("session_ready","weekly_ready"):
            period_day=date.fromisoformat(notice["period_key"])
            period_week=(period_day-timedelta(days=period_day.weekday())).isoformat()
            checkpoint,publisher=observations[notice["evaluated_as_of"],period_week]
            point=(checkpoint["weekly"] if notice["period"]=="weekly" else
                   next(item for item in checkpoint["sessions"] if item["key"]==notice["period_key"]))
            require(point==notice["evidence"],"WORKER_NOTICE_CHECKPOINT_MISMATCH")
            inbox_notices[notice["kind"],notice["period_key"]]=(notice,seal,publisher["published_at_utc"])

    aligned=sorted(day for day,(week,point) in ready.items() if day in adjusted
                   and ("session_ready",day) in inbox_notices and ("weekly_ready",week) in inbox_notices
                   and (inbox_notices["weekly_ready",week][0]["evidence"]["valuation_as_of"]
                        == point["valuation_as_of"]))
    if requested is not None:
        require(requested in aligned,"NO_APPROVED_COMMON_SNAPSHOT_FOR_REQUESTED_SESSION")
    day=requested or aligned[-1]
    week, snapshot=ready[day]
    day_notice,day_seal,day_at=inbox_notices["session_ready",day]
    week_notice,week_seal,week_at=inbox_notices["weekly_ready",week]
    session=markets["trading_with_anchors"][day]
    economics=closing_snapshot(session,book,{(IDENTITY,day):adjusted[day]})
    require(economics["status"]=="ready" and all(snapshot[key]==value for key,value in economics.items()),
            "ORIGINAL_CLOSE_RECALCULATION_MISMATCH")
    require(snapshot==day_notice["evidence"],"ORIGINAL_DAY_NOTICE_MISMATCH")
    require(week_notice["evidence"]["valuation_as_of"]==snapshot["valuation_as_of"]
            and week_notice["evidence"]["event_upper_seq"]==snapshot["event_upper_seq"]
            and week_notice["evidence"]["closing_nav"]==snapshot["closing_nav"],"WEEK_LAST_SESSION_MISMATCH")
    event=book["events"][snapshot["event_upper_seq"]]
    require(event["ledger_id"]==snapshot["last_ledger_snapshot_id"]
            and worker_status.clock(event["as_of"])<=worker_status.clock(session["close_at"])
            and event["event_upper_seq"]<original["event_upper_seq"],"PERIOD_03_BOUNDARY_MISMATCH")
    mark=Decimal(adjusted[day]["close"])
    calculation=Decimal(event["cash"])+Decimal(event["positions"][IDENTITY])*mark
    require(calculation==Decimal(snapshot["nav_exact"])
            and str(calculation.quantize(Decimal(".01"),rounding=ROUND_HALF_UP))==snapshot["closing_nav"],
            "INDEPENDENT_NAV_MISMATCH")
    close_reports.seal(close_db,head["checkpoint"]["checkpoint_sha256"])

    return {"status":"available_historical_control","scope":book["config"]["scope"],
            "source_selection":"latest supported by the approved original WMT 03, close marks, 04, worker and outbox",
            "range":{"earliest_aligned":aligned[0],"latest_aligned":aligned[-1],
                     "same_day_and_week_closes":len(aligned),"ready_dailies":len(ready)},
            "calendar":session,"week":week,
            "run_id":book["run_id"],"strategy_id":book["config"]["strategy_id"],
            "security_id":IDENTITY,"mark":str(mark),"cash":event["cash"],"quantity":event["positions"][IDENTITY],
            "nav_exact":str(calculation),"closing_nav":snapshot["closing_nav"],"fees_in_session":snapshot["fees"],
            "ledger_snapshot_id":event["ledger_id"],"event_upper_seq":event["event_upper_seq"],
            "original_04_report_id":original["report_id"],"original_04_terminal_event_upper_seq":original["event_upper_seq"],
            "original_04_terminal_at":original["valuation_as_of"],
            "archive_inputs_verified_at_utc":bundle["local_prepared_at_utc"],
            "historical_provider_first_arrival":bundle["vendor_historical_arrived_at_utc"],
            "first_published_day_utc":day_at,"first_published_week_utc":week_at,
            "day_notice":{"event_id":day_notice["event_id"],"sha256":day_seal},
            "week_notice":{"event_id":week_notice["event_id"],"sha256":week_seal},
            "checkpoint_sha256":head["checkpoint"]["checkpoint_sha256"],"price_evidence":price_evidence}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session",type=lambda v:date.fromisoformat(v).isoformat())
    args=parser.parse_args()
    try:
        print(json.dumps(latest_common(args.session),ensure_ascii=False,indent=2))
    except (ValueError,KeyError,OSError,sqlite3.Error) as error:
        print(json.dumps({"status":"rejected","reason":str(error)}))
        raise SystemExit(2) from error


if __name__=="__main__":
    main()
