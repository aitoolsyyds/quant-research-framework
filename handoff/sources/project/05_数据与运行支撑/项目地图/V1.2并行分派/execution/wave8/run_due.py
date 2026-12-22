"""Run due historical NYSE closes and weekly summaries once and queue local notices."""
import argparse
from collections import Counter
import csv
from datetime import date, timedelta
from gzip import open as gzip_open
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PORTAL = HERE.parents[1] / "portal"
sys.path[:0] = [str(PORTAL / "wave4"), str(PORTAL / "wave2")]
from historical_close import (ACTIONS, CALENDAR, HOLIDAYS, MANIFEST, MASTER, NYSE_PDF, STOCKS, TIMEZONE,
                              clock, corporate_actions, file_sha256, ledger_inputs, prices_for, sourced_week)
from local_portal import Journal, checked, current_time, notices
from performance import document, instant, require, timestamp

POLICY = "nyse_close_week_one_shot_v1"
GRACE = timedelta(minutes=15)
WEEKS = ("2021-05-31", "2021-06-07", "2021-07-05")
CALENDAR_SHA = "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"
NYSE_SHA = "4419cb783586369dc58003e630d81095a23991eec1cb31308c7b2e6099ceeb49"
INPUT_PINS = {
    MANIFEST: "056874418a416ec0c555a162ae124c3ee5ef23b51940ef1a42f11ee6f0dc5ffe",
    MASTER: "d2e27eda5c7ac49ad91d2602a3ab04d79e8f997006d63b4386ae2b3ed5b4d928",
    ACTIONS: "b459202290929acb8f6984251256aa4ba3516d0e04b8d341179958b85f7136eb",
}
QUEUED = {"session_ready", "session_late", "weekly_ready", "weekly_late"}
CALENDAR_AUTHORITIES = {
    "2021_holidays": "https://ir.theice.com/press/news-details/2020/NYSE-Group-Announces-2021-2022-and-2023-Holiday-and-Early-Closings-Calendar/default.aspx",
    "regular_hours": "https://www.nyse.com/trade/hours-calendars",
}


def scoped(path):
    resolved = path.resolve()
    require(resolved != HERE and resolved.is_relative_to(HERE), "OUTPUT_MUST_BE_IN_WAVE8")
    return resolved


def save(path, value):
    with scoped(path).open("x") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def calendars():
    require(file_sha256(CALENDAR) == CALENDAR_SHA and file_sha256(NYSE_PDF) == NYSE_SHA, "NYSE_CALENDAR_BINDING_CHANGED")
    with gzip_open(CALENDAR, "rt") as stream:
        rows = {row["session_date"]: {"date": row["session_date"], "open_at": clock(row["open"]),
                                      "close_at": clock(row["close"])} for row in csv.DictReader(stream)
                if "2021-05-25" <= row["session_date"] <= "2021-07-11"}
    checked_holidays = dict(HOLIDAYS)
    result = []
    for monday in WEEKS:
        start = date.fromisoformat(monday)
        dates = [(start + timedelta(days=i)).isoformat() for i in range(5)]
        dates_closed = {day for day in dates if day in checked_holidays}
        require({day for day in dates if day not in rows} == dates_closed, "NYSE_CALENDAR_SCOPE_MISMATCH")
        sessions = [rows[day] for day in dates if day in rows]
        anchor = rows[max(day for day in rows if day < monday)]
        for item in [anchor, *sessions]:
            require(instant(item["open_at"]).astimezone(TIMEZONE).strftime("%Y-%m-%d %H:%M") == item["date"] + " 09:30"
                    and instant(item["close_at"]).astimezone(TIMEZONE).strftime("%Y-%m-%d %H:%M") == item["date"] + " 16:00",
                    "SESSION_HOURS_NOT_VERIFIED_FOR_THIS_SCOPE")
        result.append({"key": monday, "anchor": anchor, "sessions": sessions,
                       "holidays": [{"date": day, "reason": checked_holidays[day]} for day in sorted(dates_closed)],
                       "weekend": [(start + timedelta(days=i)).isoformat() for i in (5, 6)]})
    return result


def source_ids(histories):
    return {key: {"run_id": h["run"]["run_id"], "report_id": h["performance"]["report_id"],
                  "ledger_sha256": document(h["original_ledger"])[1],
                  "publication_at": h["original_publication"]["feedback_available_at"]}
            for key, h in histories.items()}


def prepare(output, *, fixture_gap_output=None):
    dated = calendars()
    for path, digest in INPUT_PINS.items():
        require(file_sha256(path) == digest, "QUOTE_SUPPORT_BINDING_CHANGED:" + path.name)
    histories = ledger_inputs()
    rows, mapping, quote_audit = prices_for(histories, dated, json.loads(MANIFEST.read_bytes()))
    action_evidence = corporate_actions(histories, dated, mapping)
    available_at = current_time()
    header = {"schema": "bound_daily_close_input_v1", "policy": POLICY,
              "source_ready_at_utc": available_at, "calendar_sha256": document(dated)[1],
              "sources": source_ids(histories), "quote_audit": quote_audit, "held_actions": action_evidence}
    require(all(instant(at["publication_at"]) <= instant(available_at) for at in header["sources"].values()),
            "UPSTREAM_HISTORICAL_REPORT_NOT_PUBLISHED")

    def bundle(quote_rows, label):
        return {**header, "input_mode": label,
                "weeks": {week["key"]: {owner: sourced_week(row, week, quote_rows, source_ready_at=available_at, at=available_at)
                                        for owner, row in histories.items()} for week in dated}}

    full = bundle(rows, "verified_local_close_input")
    save(output, full)
    if fixture_gap_output is not None:
        # Withdraw actual quotes for one session, with all other input bytes unchanged.
        withheld = "2021-06-08"
        gap_rows = {key: value for key, value in rows.items() if key[1] != withheld}
        fixture = bundle(gap_rows, "test_withheld_actual_close")
        require(any(row["status"] == "insufficient_close_data"
                    for row in fixture["weeks"]["2021-06-07"].values()), "GAP_CONTROL_DID_NOT_REMOVE_REQUIRED_QUOTES")
        save(fixture_gap_output, {**fixture, "withheld_session": withheld})
    return {"status": "prepared", "source_ready_at_utc": available_at, "source_rows": quote_audit["filtered_price_rows"],
            "complete_research_weeks": {week: [name for name, row in owners.items() if row["status"] == "ready"]
                                       for week, owners in full["weeks"].items()}}


def pinned_bundle(path, digest, dated, sources, wall):
    if path is None:
        require(digest is None, "QUOTE_ID_WITHOUT_BUNDLE")
        return None
    require(digest and file_sha256(path) == digest, "QUOTE_INPUT_HASH_MISMATCH")
    value = json.loads(path.read_bytes())
    require(value["schema"] == "bound_daily_close_input_v1" and value["policy"] == POLICY
            and value["calendar_sha256"] == document(dated)[1] and value["sources"] == sources,
            "QUOTE_INPUT_SOURCE_BINDING_MISMATCH")
    require(instant(value["source_ready_at_utc"]) <= instant(wall), "QUOTE_BUNDLE_NOT_YET_AVAILABLE")
    return value


def due_at(session):
    return timestamp((instant(session["close_at"]) + GRACE).isoformat())


def not_ready(due, cutoff, reason):
    if instant(cutoff) < instant(due):
        return {"status": "awaiting_receipt", "reason": reason}
    return {"status": "receipt_delayed", "reason": reason}


def day_state(session, evidence, market_cutoff, source_at):
    row = {"key": session["date"], "session_open_at": session["open_at"], "session_close_at": session["close_at"],
           "receipt_due_at": due_at(session)}
    if evidence:
        require(evidence["date"] == session["date"] and evidence["valuation_as_of"] == session["close_at"],
                "QUOTE_SESSION_BINDING_MISMATCH")
    if instant(market_cutoff) < instant(session["close_at"]):
        return {**row, "status": "pending_close"}
    if not evidence or evidence["status"] != "ready" or evidence["daily_return_status"] != "ready":
        return {**row, **not_ready(row["receipt_due_at"], market_cutoff, "exact_close_input_missing"),
                "missing_quote_keys": evidence.get("missing_quote_keys", []) if evidence else None}
    return {**row, **evidence, "source_ready_at_utc": source_at,
            "receipt_timing": "late" if instant(source_at) > instant(row["receipt_due_at"]) else "within_deadline",
            "fees": evidence["fees_in_session"], "net_return_pct": evidence["daily_net_return_pct"],
            "event_upper_seq": evidence["last_ledger_event_seq"]}


def checkpoint(week, key, history, evidence, cutoff, wall, source_at):
    report, run = history["performance"], history["run"]
    rows = evidence["session_snapshots"] if evidence else [None] * len(week["sessions"])
    days = [dict(day_state(session, snapshot, cutoff, source_at), report_id=report["report_id"])
            for session, snapshot in zip(week["sessions"], rows, strict=True)]
    absent = [row["key"] for row in days if row["status"] != "ready"]
    last = week["sessions"][-1]
    summary = {"key": week["key"], "missing_sessions": absent, "expected_sessions": len(days),
               "receipt_due_at": due_at(last), "report_id": report["report_id"],
               "holidays": week["holidays"], "weekend": week["weekend"]}
    if instant(cutoff) < instant(last["close_at"]):
        summary["status"] = "pending_close"
    elif absent or not evidence or evidence["status"] != "ready":
        summary.update(not_ready(summary["receipt_due_at"], cutoff, "one_or_more_exact_closes_missing"))
    else:
        value_fields = ("opening_nav", "closing_nav", "fees", "net_return_pct")
        summary.update({field: evidence[field] for field in value_fields},
                       status="ready", valuation_as_of=days[-1]["valuation_as_of"],
                       event_upper_seq=days[-1]["event_upper_seq"], source_ready_at_utc=source_at,
                       valuation_basis=evidence["valuation_basis"])
    return {"status": "evaluated", "scope": "historical_research_only", "run_id": run["run_id"], "strategy": key,
            "account_id": run["account_id"], "strategy_id": run["strategy_id"], "config_id": run["config_id"],
            "policy_id": POLICY, "week": week["key"], "market_cutoff_utc": cutoff, "as_of": wall,
            "last_verified_at": wall, "sessions": days, "weekly": summary}


def meaningful(state):
    values = {key: value for key, value in state.items()
              if key not in {"as_of", "last_verified_at", "market_cutoff_utc"}}
    values["sessions"] = [{key: value for key, value in item.items() if key != "source_ready_at_utc"}
                          for item in state["sessions"]]
    values["weekly"] = {key: value for key, value in state["weekly"].items() if key != "source_ready_at_utc"}
    return values


def persist_if_changed(journal, candidate, before_commit):
    with journal.connect(write=True) as db:
        row = journal.observations(db, candidate["run_id"], candidate["week"]).fetchone()
        prior = checked(row) if row else None
        if prior:
            if instant(candidate["market_cutoff_utc"]) < instant(prior["market_cutoff_utc"]):
                return "stale_market_cutoff", 0, prior
            if meaningful(candidate) == meaningful(prior):
                return "already_checkpointed", 0, prior
            require(instant(candidate["as_of"]) > instant(prior["as_of"]), "CLOCK_REGRESSION_OR_EVALUATION_CONFLICT")
            prior_ready = {day["key"] for day in prior["sessions"] if day["status"] == "ready"}
            new_ready = {day["key"] for day in candidate["sessions"] if day["status"] == "ready"}
            if prior_ready - new_ready or (prior["weekly"]["status"] == "ready" and candidate["weekly"]["status"] != "ready"):
                return "blocked_checkpoint_regression", 0, prior
        db.execute("INSERT INTO observations (run_id,week,as_of,body,digest) VALUES (?,?,?,?,?)",
                   (candidate["run_id"], candidate["week"], candidate["as_of"], *document(candidate)))
        queued = 0
        for notice in notices(candidate, prior, QUEUED):
            queued += db.execute("INSERT INTO outbox (event_id,run_id,body,digest) VALUES (?,?,?,?) "
                                 "ON CONFLICT(event_id) DO NOTHING",
                                 (notice["event_id"], candidate["run_id"], *document(notice))).rowcount
        if before_commit:
            before_commit(candidate)
    return "checkpointed", queued, candidate


def run_due(db, market_cutoff=None, bundle_path=None, bundle_sha=None, *, before_commit=None):
    dated = calendars()
    histories = ledger_inputs()
    wall = current_time()
    cutoff = timestamp(market_cutoff or wall)
    require(instant(cutoff) <= instant(wall), "MARKET_CUTOFF_IN_FUTURE")
    sources = source_ids(histories)
    require(all(instant(row["publication_at"]) <= instant(wall) for row in sources.values()), "SOURCE_NOT_YET_PUBLISHED")
    quotes = pinned_bundle(bundle_path, bundle_sha, dated, sources, wall)
    journal = Journal(scoped(db))
    outcomes, count = [], 0
    for week in dated:
        if instant(cutoff) < instant(week["sessions"][0]["close_at"]):
            continue
        for key, history in histories.items():
            input_week = quotes["weeks"][week["key"]][key] if quotes else None
            state = checkpoint(week, key, history, input_week, cutoff, wall, quotes["source_ready_at_utc"] if quotes else None)
            status, queued, effective = persist_if_changed(journal, state, before_commit)
            count += queued
            outcomes.append({"week": week["key"], "strategy": key, "checkpoint": status,
                             "weekly": effective["weekly"]["status"], "ready_days": sum(
                                 day["status"] == "ready" for day in effective["sessions"])})
    return {"mode":"once_local_only","as_of_utc":wall,"market_cutoff_utc":cutoff,"outcomes":outcomes,"new_local_pending":count}


def read_db(path):
    journal = Journal(scoped(path))
    with journal.connect() as db:
        observations = [checked(row) for row in db.execute("SELECT body,digest FROM observations ORDER BY sequence")]
        pending = [checked(row) for row in db.execute("""
            SELECT o.body,o.digest FROM outbox o LEFT JOIN inbox i ON o.event_id=i.event_id
            WHERE i.event_id IS NULL ORDER BY o.sequence
        """)]
        delivered, = db.execute("SELECT COUNT(*) FROM inbox").fetchone()
    latest = {}
    for state in observations:
        latest[state["strategy"], state["week"]] = state
    return {"checkpoints":list(latest.values()),"observations":len(observations),"pending":pending,"delivered":delivered,
            "notice_counts":dict(Counter(row["kind"] for row in pending))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    p = subs.add_parser("prepare")
    p.add_argument("--out", type=Path, required=True)
    p = subs.add_parser("run-due")
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--market-cutoff")
    p.add_argument("--bundle", type=Path)
    p.add_argument("--bundle-sha256")
    subs.add_parser("read").add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "prepare":
        output = prepare(args.out)
    elif args.action == "run-due":
        output = run_due(args.db, args.market_cutoff, args.bundle, args.bundle_sha256)
    else:
        output = read_db(args.db)
    print(json.dumps(output, ensure_ascii=False))


if __name__ == "__main__":
    main()
