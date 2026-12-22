"""Bind a registered 05 close receipt to 03 and publish 04 in the existing Portal store."""
import argparse
from datetime import date, datetime, timezone
from hashlib import sha256
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3

from domains.data_support import calendar_release
from . import admitted
from performance import BASIS, SCHEMA, build_report, document, instant, require, timestamp


KIND = "managed_day_close_report"
RECEIPT_KIND = "managed_day_close_source"
NATIVE_CLOSE_KIND = "03_managed_daily_close"
CATALOG = Path(__file__).with_name("managed_close_sources.json")
CATALOG_SHA = "054d3cb35969637d3e6be70cf236c5602c6a9cf6636fe7ccae4e36e641f88b29"
CONTROL = "isolated_historical_control"
CURRENT = "managed_current_close"


def sealed(ref):
    project = admitted.CONTROL.resolve().parents[2]
    path = (project / ref["path"]).resolve()
    require(path.is_relative_to(project), "MANAGED_CLOSE_SOURCE_PATH_INVALID")
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "MANAGED_CLOSE_SOURCE_HASH_MISMATCH")
    return json.loads(raw)


def catalog():
    data = CATALOG.read_bytes()
    require(sha256(data).hexdigest() == CATALOG_SHA, "MANAGED_CLOSE_CATALOG_MISMATCH")
    value = json.loads(data)
    base = {"schedule": value.get("calendar_review"), "authority": value.get("calendar_authority"),
            "calendar_rows": "cash_core_sessions"}
    release = calendar_release.active(base)
    if release is not None:
        value["calendar_review"] = release["calendar"]["schedule"]
        value["calendar_authority"] = release["calendar"]["authority"]
    return value


def verified_calendar(registry, *, include_previous=False):
    from domains.user_config import managed_close as ledger_close

    return ledger_close.sessions({"schedule": registry["calendar_review"],
                                  "authority": registry["calendar_authority"],
                                  "calendar_rows": "cash_core_sessions"},
                                 include_previous=include_previous)


def select_source(source_id, run_id, day, historical):
    registry = catalog()
    group, scope = ("historical_controls", CONTROL) if historical else ("current_sources", CURRENT)
    entry = registry[group].get(source_id)
    require(entry is not None, "MANAGED_CLOSE_SOURCE_NOT_REGISTERED")
    require(entry["run_id"] == run_id and entry["session_date"] == day and entry["scope"] == scope,
            "MANAGED_CLOSE_SOURCE_SESSION_OR_RUN_MISMATCH")
    source = sealed(entry["receipt_ref"])
    if historical:
        require(source["input_mode"] == "verified_local_close_input"
                and timestamp(source["source_ready_at_utc"]) == timestamp(entry["received_at"])
                and source["sources"][entry["portal_strategy"]]["report_id"] == entry["archived_source_04_report_id"],
                "MANAGED_CLOSE_ARCHIVE_RECEIPT_MISMATCH")
        archived_points = {p["date"]: p for w in source["weeks"].values()
                           for p in w[entry["portal_strategy"]]["session_snapshots"]}
        for point in entry["points"]:
            archived = archived_points[point["session_date"]]
            require(archived["valuation_as_of"] == point["observed_at"]
                    and archived["quote_binding_sha256"] == document(point["marks"])[1],
                    "MANAGED_CLOSE_ARCHIVED_MARK_MISMATCH")
        closes = {key: timestamp(value["valuation_as_of"]) for key, value in archived_points.items()}
    else:
        require(source == {key: value for key, value in entry.items() if key not in ("receipt_ref", "license_ref")}
                and entry["receipt_clock"] == "original_provider_first_local_receipt_utc",
                "MANAGED_CLOSE_CURRENT_RECEIPT_MISMATCH")
        require(entry["market"] == "XNYS" and entry["currency"] == "USD"
                and entry["valuation_basis"] == "split_normalized_daily_close",
                "MANAGED_CLOSE_MARKET_OR_CURRENCY_MISMATCH")
        sealed(entry["license_ref"])
        closes = verified_calendar(registry, include_previous=True)
    validate_quote_clocks(entry, closes)
    return entry


def validate_quote_clocks(entry, closes):
    earlier, later = entry["points"]
    dates = earlier["session_date"], later["session_date"]
    require(dates[0] < dates[1] == entry["session_date"] and tuple(closes.get(d) for d in dates) ==
            tuple(timestamp(p["observed_at"]) for p in (earlier, later))
            and timestamp(entry["observed_at"]) == timestamp(later["observed_at"]),
            "MANAGED_CLOSE_MARK_NOT_AT_OFFICIAL_CLOSE")
    require(sorted(closes).index(dates[1]) - sorted(closes).index(dates[0]) == 1,
            "MANAGED_CLOSE_MISSING_PRIOR_SESSION")
    require(instant(entry["received_at"]) >= instant(entry["observed_at"]),
            "MANAGED_CLOSE_RECEIPT_BEFORE_QUOTE")


def historical_events(db_path, run_id, entry):
    replay = admitted.replay
    known = replay.read_book(replay.shared_store(db_path), run_id)
    book, approval = known["book"], known["admission"]
    verified = admitted.load_source(db_path, run_id, book["events"][-1]["event_upper_seq"],
                                    book["config"]["strategy_id"], entry["policy_scope"])
    require(verified.book == book and approval["policy_sha256"] == entry["policy_sha256"],
            "MANAGED_CLOSE_POLICY_MISMATCH")
    selected = []
    for point in entry["points"]:
        at = instant(point["observed_at"])
        require(instant(book["events"][0]["as_of"]) <= at <= instant(book["events"][-1]["as_of"]),
                "MANAGED_CLOSE_OUTSIDE_ARCHIVED_RUN")
        selected.append(next(row for row in reversed(book["events"]) if instant(row["as_of"]) <= at))
    require(selected[-1]["positions"] == entry["positions"], "MANAGED_CLOSE_ARCHIVAL_POSITIONS_MISMATCH")
    return book["config"], selected, timestamp(approval["admitted_at"]), None


def current_events(db_path, run_id, entry):
    """Read the 03 close receipt in the same existing policy/portfolio store.

    The 03 writer must append its actual close event and this receipt in one transaction.
    This reader does not create a close event or an admission.
    """
    replay = admitted.replay
    store = replay.shared_store(db_path)
    selected, receipts = [], []
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        for point in entry["points"]:
            at = timestamp(point["observed_at"])
            receipt = store.read_record(db, NATIVE_CLOSE_KIND, f'{run_id}/{point["session_date"]}', required=False)
            require(receipt is not None, "MANAGED_CLOSE_03_NATIVE_CLOSE_RECEIPT_REQUIRED")
            require(receipt["run_id"] == run_id and receipt["session_date"] == point["session_date"]
                    and timestamp(receipt["closed_at"]) == at
                    and instant(receipt["recorded_at"]) >= instant(at)
                    and receipt["policy_scope"] == entry["policy_scope"]
                    and receipt["policy_sha256"] == entry["policy_sha256"], "MANAGED_CLOSE_03_RECEIPT_MISMATCH")
            upper = receipt["event_upper_seq"]
            require(type(upper) is int and upper >= 0, "MANAGED_CLOSE_03_EVENT_UPPER_INVALID")
            chain = []
            for seq, body in db.execute(
                    "SELECT seq,snapshot FROM portfolio_events WHERE run_id=? AND seq<=? ORDER BY seq", (run_id, upper)):
                event = json.loads(body)
                identity = event.pop("ledger_id")
                require(seq == len(chain) == event["event_upper_seq"] and replay.engine.hash_body(event) == identity
                        and event["previous_ledger_id"] == (chain[-1]["ledger_id"] if chain else None),
                        "MANAGED_CLOSE_03_EVENT_CHAIN_INVALID")
                chain.append({**event, "ledger_id": identity})
            require(len(chain) == upper + 1, "MANAGED_CLOSE_03_EVENT_UPPER_INVALID")
            last = chain[-1]
            following = db.execute("SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq>? ORDER BY seq LIMIT 1",
                                   (run_id,upper)).fetchone()
            require(following is None or instant(json.loads(following[0])["as_of"]) > instant(at),
                    "MANAGED_CLOSE_03_EVENT_UPPER_STALE")
            require(last["kind"] == "daily_close" and timestamp(last["as_of"]) == at
                    and last["ledger_id"] == receipt["ledger_snapshot_id"]
                    and (last["cash"], last["positions"], last["fees_to_date"]) ==
                    (receipt["cash"], receipt["positions"], receipt["fees_to_date"]),
                    "MANAGED_CLOSE_03_CLOSE_EVENT_MISMATCH")
            policy = replay.effective(store, db, entry["policy_scope"], at)
            require(policy and policy["config_id"] == receipt["policy_id"]
                    and document(policy)[1] == receipt["policy_sha256"], "MANAGED_CLOSE_03_POLICY_MISMATCH")
            selected.append(last)
            receipts.append(receipt)
        (raw,) = db.execute("SELECT config FROM portfolio_runs WHERE run_id=?", (run_id,)).fetchone()
        config = json.loads(raw)
        require(config["portal_policy"]["sha256"] == entry["policy_sha256"]
                and all(r["policy_id"] == config["portal_policy"]["config_id"] for r in receipts),
                "MANAGED_CLOSE_03_PINNED_POLICY_MISMATCH")
        require(all(r["account_id"] == config["account_id"] and r["strategy_id"] == config["strategy_id"]
                    and r["currency"] == config["currency"] for r in receipts), "MANAGED_CLOSE_03_ACCOUNT_MISMATCH")
    return config, selected, max((timestamp(r["recorded_at"]) for r in receipts), key=instant), receipts[-1]


def close_with_inputs(entry, db_path, historical, *, verified=None, receipt_id=None):
    source = historical_events if historical else current_events
    config, events, ledger_known, close_receipt = (
        verified if verified is not None else source(db_path, entry["run_id"], entry)
    )
    receipt_at = timestamp(entry["received_at"]) if entry["received_at"] is not None else None
    available = max(ledger_known, receipt_at, key=instant) if receipt_at else ledger_known
    valuations = []
    for quote, row in zip(entry["points"], events, strict=True):
        marks = quote["marks"]
        require(set(row["positions"]) == set(marks), "MANAGED_CLOSE_HELD_MARK_COVERAGE_MISMATCH")
        valuations.append({"as_of": quote["observed_at"], "available_at": available, "cash": row["cash"],
                           "fees_to_date": row["fees_to_date"], "event_upper_seq": row["event_upper_seq"],
                           "positions": [{"instrument_id": asset, "quantity": quantity, "mark": {
                               "price": marks[asset], "as_of": quote["observed_at"],
                               "available_at": available, "ref": document(marks)[1],
                           }} for asset, quantity in row["positions"].items()]})
    event = events[-1]
    receipt_id = receipt_id if receipt_id is not None else document(entry)[1]
    ledger = {"schema": SCHEMA, "publisher": "03", "currency": config["currency"], "return_basis": BASIS,
              "cash_flow_policy": "no_external_cash_flows", "scope": entry["scope"], "account_id": config["account_id"],
              "valuation_basis": "split_normalized_daily_close", "cost_policy": "03_cumulative_fees",
              "execution_assumptions": {"receipt_id": receipt_id, "native_close_confirmed": close_receipt is not None},
              "source_ledger_id": event["ledger_id"], "source_ledger_sha256": document(event)[1],
              "valuations": valuations}
    result = {"source_run_id":entry["run_id"], "scope":entry["scope"], "strategy_id":config["strategy_id"],
            "strategy": entry["portal_strategy"], "session_date":entry["session_date"], "account_id":config["account_id"],
            "policy_sha256":entry["policy_sha256"],
            "policy_id":close_receipt["policy_id"] if close_receipt else config["portal_policy"]["config_id"],
            "ledger_snapshot_id":event["ledger_id"],
            "event_upper_seq":event["event_upper_seq"], "cash":event["cash"], "positions":event["positions"],
            "fees_to_date":event["fees_to_date"], "last_native_event_kind":event["kind"],
            "native_close_receipt":close_receipt,"receipt_id":receipt_id,
            "receipt_at":receipt_at,"observed_at":timestamp(entry["observed_at"]),
            "source_ref":entry["receipt_ref"],"archived_source_04_report_id":entry.get("archived_source_04_report_id"),
            "vendor_historical_arrived_at":entry.get("vendor_historical_arrived_at"),
            "provider":entry["provider"],"revision":entry["revision"],"supersedes":entry["supersedes"],
            "report":build_report(ledger)}
    return result, ledger


def build_close(entry, db_path, historical, *, verified=None, receipt_id=None):
    return close_with_inputs(entry, db_path, historical, verified=verified, receipt_id=receipt_id)[0]


def key(run, day):
    return f"{run}/{day}"


def publish(state_dir, source_id, run, day, historical):
    entry = select_source(source_id, run, day, historical)
    prepared = {**build_close(entry, state_dir / "policies.sqlite3", historical), "source_id": source_id}
    store = admitted.PortalHistory(admitted.history_path(state_dir))
    owner = key(run, day)
    with store.transaction(write=True) as db:
        prior = store.read_record(db, KIND, prepared["receipt_id"], required=False)
        if prior:
            require({k:v for k,v in prior.items() if k != "registered_at"} == prepared,
                    "MANAGED_CLOSE_REPORT_REPLAY_CONFLICT")
            return prior
        version = max(store.read_owner(db, KIND, owner), key=lambda row: row["revision"], default=None)
        require((version is None and prepared["revision"] == 1 and prepared["supersedes"] is None) or
                (version is not None and prepared["revision"] == version["revision"] + 1
                 and prepared["supersedes"] == version["receipt_id"]
                 and prepared["provider"] == version["provider"] and prepared["scope"] == version["scope"]
                 and instant(prepared["receipt_at"]) > instant(version["receipt_at"])),
                "MANAGED_CLOSE_REVISION_NOT_APPEND_ONLY")
        now = store.now()
        require(instant(now) >= instant(prepared["report"]["first_input_complete_at"])
                and (version is None or instant(now) > instant(version["registered_at"])),
                "MANAGED_CLOSE_PUBLICATION_CLOCK_INVALID")
        store.put(db, RECEIPT_KIND, prepared["receipt_id"], owner, entry)
        return store.put(db, KIND, prepared["receipt_id"], owner, {**prepared, "registered_at": now})


def selected_daily(store, db, history, strategy, reported):
    require(history and all(row["strategy"] == strategy for row in history), "MANAGED_CLOSE_NOT_REGISTERED")
    visible = [row for row in history if instant(row["registered_at"]) <= instant(reported)]
    if not visible:
        return None, None
    chosen = max(visible, key=lambda row: row["revision"])
    return chosen, store.read_record(db, RECEIPT_KIND, chosen["receipt_id"])


def read(state_dir, run, strategy, day, reported, *, include_ending_valuation=False):
    store = admitted.PortalHistory(admitted.history_path(state_dir))
    require(store.path.is_file(), "MANAGED_CLOSE_NOT_REGISTERED")
    require(instant(reported) <= instant(store.now()), "MANAGED_CLOSE_QUERY_FUTURE")
    with store.transaction() as db:
        history = store.read_owner(db, KIND, key(run, day))
        chosen, entry = selected_daily(store, db, history, strategy, reported)
    if chosen is None:
        return {"status": "not_yet_reported", "phase": "pending", "metrics": None}
    if entry.get("kind") == "05_valuation_marks":
        from . import managed_batch_close

        if include_ending_valuation:
            inputs = managed_batch_close.read_bound_inputs(state_dir, run, day, entry, chosen)
            return {**chosen, "ending_valuation": inputs["valuations"][-1]}
        return managed_batch_close.read_bound(state_dir, run, day, entry, chosen)
    registered = select_source(chosen["source_id"],run,day,chosen["scope"] == CONTROL)
    require(entry == registered and document(entry)[1] == chosen["receipt_id"]
            and chosen["source_run_id"] == run
            and chosen["report"]["source_ledger_id"] == chosen["ledger_snapshot_id"]
            and chosen["report"]["event_upper_seq"] == chosen["event_upper_seq"],
            "MANAGED_CLOSE_STORED_BINDING_MISMATCH")
    return chosen


def day_progress(state_dir, run, strategy, day, reported):
    from domains.user_config import managed_close as native

    registry = native.registry()
    approval = registry["runs"].get(run)
    if approval is None:
        return None
    from . import managed_batch_close as batch

    isolated = approval["source_scope"] == native.CONTROL
    require(approval["source_scope"] == native.CURRENT or (isolated and batch.isolated_folder(state_dir)),
            "MANAGED_CLOSE_RUN_SCOPE_MISMATCH")
    if instant(reported) > datetime.now(timezone.utc):
        raise ValueError("MANAGED_CLOSE_QUERY_FUTURE")
    origin = registry["calendar"]
    calendar = native.sessions(origin, include_previous=True)
    baseline_day = approval["opening_baseline"]["session_date"]
    if day <= baseline_day or day not in calendar:
        return None
    store = native.replay.shared_store(state_dir / "policies.sqlite3")
    with store.transaction() as db:
        config, _, _, closes = native.context(store, db, run, approval["policy_id"], approval, calendar)
    if config["strategy_id"] != strategy:
        return None
    market_close = calendar[day]
    receipt = closes.get(day)
    if instant(reported) < instant(market_close):
        reason = "awaiting_market_close"
    elif receipt is None or instant(receipt["recorded_at"]) > instant(reported):
        reason = "managed_native_close_not_visible"
    else:
        reason = "managed_daily_report_not_visible"
    return {"status": "not_yet_reported", "phase": "pending", "metrics": None, "reason": reason,
            "scheduled_close_at": market_close, "scope": batch.CONTROL if isolated else CURRENT}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--session", type=lambda raw: date.fromisoformat(raw).isoformat(), required=True)
    parser.add_argument("--historical-control", action="store_true")
    parser.add_argument("--export-03", action="store_true", help="Read the exact 03 close inputs without writing 04 state.")
    parser.add_argument("--batch-as-of", help="Use the 05 quotes registered by this fixed cutoff.")
    parser.add_argument("--isolated-batch-control", action="store_true")
    arg = parser.parse_args()
    try:
        require(admitted.RUN_ID.fullmatch(arg.run_id), "INVALID_03_RUN_ID")
        require(not arg.historical_control or arg.state_dir.resolve() != PORTAL_STATE,
                "MANAGED_CLOSE_HISTORY_REQUIRES_ISOLATED_STATE")
        require(not arg.isolated_batch_control or arg.batch_as_of is not None, "MANAGED_CLOSE_BATCH_AS_OF_REQUIRED")
        if arg.batch_as_of is not None:
            from . import managed_batch_close

            require(not arg.historical_control and not arg.export_03, "MANAGED_CLOSE_BATCH_MODE_CONFLICT")
            value = managed_batch_close.publish(arg.state_dir, arg.source, arg.run_id, arg.session,
                                                arg.batch_as_of, isolated=arg.isolated_batch_control)
        elif arg.export_03:
            entry = select_source(arg.source, arg.run_id, arg.session, arg.historical_control)
            reader = historical_events if arg.historical_control else current_events
            config, rows, available_at, receipt = reader(arg.state_dir / "policies.sqlite3", arg.run_id, entry)
            value = {"scope": entry["scope"], "source_run_id":arg.run_id, "available_at":available_at,
                     "account_id":config["account_id"], "strategy_id":config["strategy_id"],
                     "policy_id":config["portal_policy"]["config_id"],"policy_sha256":entry["policy_sha256"],
                     "native_close_receipt":receipt,
                     "points":[{"session_date":quote["session_date"],"close_at":quote["observed_at"],
                                "snapshot":row} for quote,row in zip(entry["points"],rows,strict=True)]}
        else:
            value = publish(arg.state_dir, arg.source, arg.run_id, arg.session, arg.historical_control)
    except admitted.replay.Rejected as error:
        print(json.dumps({"status":"rejected","reason":error.code}))
        raise SystemExit(2) from error
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"status":"rejected","reason":str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(value,ensure_ascii=False,indent=2))


if __name__ == "__main__":
    main()
