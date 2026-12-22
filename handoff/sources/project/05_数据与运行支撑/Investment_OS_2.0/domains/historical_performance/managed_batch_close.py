"""Publish pinned 05 valuations against verified opening and closing 03 snapshots."""
from datetime import datetime, timezone

from domains.data_support import close_batches
from domains.user_config import managed_close as native
from performance import document, instant, require, timestamp

from . import admitted, managed_close as reports


SOURCE_KIND = "05_valuation_marks"
CONTROL = "isolated_05_managed_close_control"
OPENING_SETTLE = "approved_opening_settle"


def isolated_folder(state):
    return state.resolve().is_relative_to(close_batches.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派")


def opening_input(origin, calendar, approval, events, closed, previous, closing):
    if previous in closed:
        return closed[previous]
    baseline = approval["opening_baseline"]
    if (origin["calendar_rows"] != "cash_core_sessions" or baseline["session_date"] != previous
            or closing["previous_session_date"] != previous
            or closing["previous_close_ledger_id"] != baseline["ledger_snapshot_id"]):
        return None
    # 03 has verified the pinned settle in its chain and recorded the first close against it.
    event = events[baseline["event_upper_seq"]]
    return {**baseline, "kind": OPENING_SETTLE, "closed_at": calendar[previous],
            "confirmed_by": {key: closing[key] for key in ("ledger_snapshot_id", "recorded_at")},
            **{key: event[key] for key in native.BALANCES}}


def input_visible_at(row):
    return row["confirmed_by"]["recorded_at"] if row.get("kind") == OPENING_SETTLE else row["recorded_at"]


def native_pair(state, run, session, as_of, isolated):
    if isolated:
        require(isolated_folder(state), "MANAGED_CLOSE_BATCH_ISOLATED_STATE_REQUIRED")
    registry = native.registry()
    approval = registry["runs"].get(run)
    require(approval is not None, "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN")
    expected_scope = native.CONTROL if isolated else native.CURRENT
    require(approval["source_scope"] == expected_scope, "MANAGED_CLOSE_BATCH_RUN_SCOPE_MISMATCH")
    origin = registry["calendar"]
    calendar = native.sessions(origin, include_previous=True)
    days = list(calendar)
    require(session in calendar and days.index(session) > 0, "MANAGED_CLOSE_NOT_TRADING_SESSION")
    previous = days[days.index(session) - 1]
    store = native.replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        config, policy, events, closed = native.context(store, db, run, approval["policy_id"], approval, calendar)
        closing = closed.get(session)
        require(closing is not None, "MANAGED_CLOSE_BATCH_TWO_NATIVE_RECEIPTS_REQUIRED")
        opening = opening_input(origin, calendar, approval, events, closed, previous, closing)
        require(opening is not None, "MANAGED_CLOSE_BATCH_TWO_NATIVE_RECEIPTS_REQUIRED")
        pair = [opening, closing]
        snapshots = [events[row["event_upper_seq"]] for row in pair]
        require(pair[1]["previous_session_date"] == previous
                and pair[1]["previous_close_ledger_id"] == pair[0]["ledger_snapshot_id"],
                "MANAGED_CLOSE_BATCH_NATIVE_RECEIPT_PAIR_MISMATCH")
        for row in pair:
            native.replay.effective(store, db, approval["policy_scope"], row["closed_at"], expected=policy)
            require(instant(input_visible_at(row)) <= instant(as_of), "MANAGED_CLOSE_BATCH_NATIVE_RECEIPT_NOT_YET_VISIBLE")
    return config, snapshots, pair


def quote_points(state, source, pair, cutoff):
    authority = close_batches.authority()
    require(source == authority["source_id"] and authority["market_calendar"] == "XNYS_core",
            "MANAGED_CLOSE_BATCH_SOURCE_MISMATCH")
    points, selected = [], {}
    for receipt in pair:
        day = receipt["session_date"]
        holding = set(receipt["positions"])
        marks = {}
        points.append({"session_date": day, "observed_at": receipt["closed_at"], "marks": marks})
        if not holding:
            continue
        lookup = close_batches.valuation_marks(state, day=day, as_of=cutoff)
        require(lookup["session_date"] == day and lookup["known_as_of"] == cutoff,
                "MANAGED_CLOSE_BATCH_QUOTE_CUTOFF_MISMATCH")
        require(holding <= lookup["marks"].keys() and holding <= lookup["provenance"].keys(),
                "MANAGED_CLOSE_HELD_MARK_COVERAGE_MISMATCH")
        for asset in sorted(holding):
            row = lookup["provenance"][asset]
            mark = lookup["marks"][asset]
            require(row["scope"] == close_batches.ACTUAL and row["security_id"] == asset
                    and row["session_date"] == day and timestamp(row["observed_at"]) == receipt["closed_at"]
                    and instant(row["observed_at"]) <= instant(row["revision_source_received_at"])
                    <= instant(row["registered_at"]) <= instant(cutoff)
                    and document([asset, day, authority["valuation_basis"], mark])[1] == row["mark_sha256"],
                    "MANAGED_CLOSE_BATCH_QUOTE_BINDING_MISMATCH")
            marks[asset] = mark
            selected[f"{day}/{asset}"] = row
    return points, selected


def prepared_with_inputs(state, source, run, session, as_of, isolated, *, native_as_of=None):
    cutoff = timestamp(as_of)
    native_cutoff = timestamp(native_as_of) if native_as_of is not None else cutoff
    require(max(instant(cutoff), instant(native_cutoff)) <= datetime.now(timezone.utc),
            "MANAGED_CLOSE_BATCH_CUTOFF_FUTURE")
    config, snapshots, pair = native_pair(state, run, session, native_cutoff, isolated)
    points, proofs = quote_points(state / "data_support", source, pair, cutoff)
    final = pair[-1]
    scope = CONTROL if isolated else reports.CURRENT
    native_at = max(map(input_visible_at, pair), key=instant)
    available = max([native_at, *(row["registered_at"] for row in proofs.values())], key=instant)
    source_received = max((row["revision_source_received_at"] for row in proofs.values()), key=instant, default=None)
    binding = {"kind": SOURCE_KIND, "scope": scope, "source_id": source, "run_id": run,
               "session_date": session, "native_receipts": pair, "quote_provenance": proofs}
    identity = document(binding)[1]
    entry = {"run_id": run, "session_date": session, "scope": scope, "portal_strategy": config["strategy_id"],
             "policy_sha256": final["policy_sha256"], "observed_at": final["closed_at"], "received_at": source_received,
             "receipt_ref": {"kind": SOURCE_KIND}, "provider": "Sharadar", "points": points,
             "revision": None, "supersedes": None}
    value, ledger = reports.close_with_inputs(entry, state / "policies.sqlite3", False,
                                               verified=(config, snapshots, available, final), receipt_id=identity)
    opening, closing = pair
    if opening.get("kind") == OPENING_SETTLE:
        snapshot_refs = {"opening_baseline_snapshot_id": opening["ledger_snapshot_id"],
                         "native_close_snapshot_ids": [closing["ledger_snapshot_id"]]}
    else:
        snapshot_refs = {"native_close_snapshot_ids": [row["ledger_snapshot_id"] for row in pair]}
    return {**binding, "quote_cutoff": cutoff}, {
        **value, "source_id": source, "batch_valuation": True,
        **snapshot_refs,
    }, ledger


def prepare(state, source, run, session, as_of, isolated, *, native_as_of=None):
    binding, value, _ = prepared_with_inputs(state, source, run, session, as_of, isolated, native_as_of=native_as_of)
    return binding, value


def follows(old, new):
    previous, active = old["quote_provenance"], new["quote_provenance"]
    if (previous.keys() != active.keys() or old["native_receipts"] != new["native_receipts"]
            or old["source_id"] != new["source_id"] or old["scope"] != new["scope"]
            or instant(old["quote_cutoff"]) >= instant(new["quote_cutoff"])):
        return False
    return any(previous[key] != value for key, value in active.items()) and all(
        previous[key] == value or (
            previous[key]["revision"] < value["revision"]
            and instant(previous[key]["registered_at"]) < instant(value["registered_at"])
            and previous[key]["first_source_received_at"] == value["first_source_received_at"])
        for key, value in active.items())


def publication_not_before(binding):
    # Quote cutoff and proof of the 03 snapshots have independent clocks.
    return max([binding["quote_cutoff"], *map(input_visible_at, binding["native_receipts"])], key=instant)


def publish(state, source, run, session, cutoff, *, isolated, native_as_of=None):
    binding, value = prepare(state, source, run, session, cutoff, isolated, native_as_of=native_as_of)
    archive = admitted.PortalHistory(admitted.history_path(state))
    owner = reports.key(run, session)
    receipt_id = value["receipt_id"]
    with archive.transaction(write=True) as db:
        existing = archive.read_record(db, reports.KIND, receipt_id, required=False)
        if existing:
            old = archive.read_record(db, reports.RECEIPT_KIND, receipt_id)
            require({**old, "quote_cutoff": binding["quote_cutoff"]} == binding
                    and existing == {**value, "quote_cutoff": old["quote_cutoff"],
                                     **{k: existing[k] for k in ("registered_at", "revision", "supersedes")}},
                    "MANAGED_CLOSE_REPORT_REPLAY_CONFLICT")
            return existing
        latest = max(archive.read_owner(db, reports.KIND, owner), key=lambda row: row["revision"], default=None)
        if latest:
            previous = archive.read_record(db, reports.RECEIPT_KIND, latest["receipt_id"])
            require(previous.get("kind") == SOURCE_KIND and follows(previous, binding),
                    "MANAGED_CLOSE_BATCH_REVISION_NOT_APPEND_ONLY")
        now = archive.now()
        require(instant(now) >= instant(publication_not_before(binding))
                and (latest is None or instant(now) > instant(latest["registered_at"])),
                "MANAGED_CLOSE_PUBLICATION_CLOCK_INVALID")
        record = {**value, "quote_cutoff": binding["quote_cutoff"], "revision": latest["revision"] + 1 if latest else 1,
                  "supersedes": latest["receipt_id"] if latest else None, "registered_at": now}
        archive.put(db, reports.RECEIPT_KIND, receipt_id, owner, binding)
        return archive.put(db, reports.KIND, receipt_id, owner, record)


def read_bound_inputs(state, run, day, binding, chosen):
    inputs_ready_at = publication_not_before(binding)
    require(instant(inputs_ready_at) <= instant(chosen["registered_at"]), "MANAGED_CLOSE_STORED_BINDING_MISMATCH")
    rebuilt, value, ledger = prepared_with_inputs(
        state, binding["source_id"], run, day, binding["quote_cutoff"], binding["scope"] == CONTROL,
        native_as_of=inputs_ready_at)
    require(binding == rebuilt
            and chosen == {**value, "quote_cutoff": binding["quote_cutoff"],
                           **{k: chosen[k] for k in ("registered_at", "revision", "supersedes")}},
            "MANAGED_CLOSE_STORED_BINDING_MISMATCH")
    return ledger


def read_bound(state, run, day, binding, chosen):
    read_bound_inputs(state, run, day, binding, chosen)
    return chosen
