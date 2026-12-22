"""Close an independently registered, active 03 cash-equity paper run."""
import argparse
from datetime import date
from hashlib import sha256
import json
from domains.t7_storage import STATE as PORTAL_STATE, guard
from pathlib import Path
import re
import sqlite3

from domains.data_support import calendar_release
from . import managed_registry_release, replay
from .replay import document, engine, require
from .store import ACCOUNT, MODE
from performance import instant, timestamp


REGISTRY = Path(__file__).with_name("managed_close_registry.json")
REGISTRY_SHA = "6bc4276e814849a6ad0db7431357e6ca47dc3dbcda1676df160d561716dc6cc6"
REGISTRY_RELEASES = REGISTRY.with_name("managed_close_registry_releases")
# Bind the reviewed immutable release digest at the controlled installation.
REGISTRY_TRUSTED_HEAD_SHA = None
REGISTRY_STATE = PORTAL_STATE / "policies.sqlite3"
REGISTRY_ACTIVATION = "03_managed_registry_activation"
KIND = "03_managed_daily_close"
CURRENT = "managed_current_close"
CONTROL = "isolated_managed_close_control"
DIGEST = re.compile(r"[a-f0-9]{64}")
BALANCES = ("cash", "positions", "fees_to_date")
NATIVE_KINDS = {"initial_cash", "rebalance", "settle"}


def sealed(path, expected):
    body = path.read_bytes()
    require(sha256(body).hexdigest() == expected, "MANAGED_CLOSE_AUTHORITY_HASH_MISMATCH", file=path.name)
    return json.loads(body)


def reference(ref):
    relative = Path(ref["path"])
    require(not relative.is_absolute() and ".." not in relative.parts,
            "MANAGED_CLOSE_AUTHORITY_PATH_INVALID")
    path = (replay.PROJECT / relative).resolve()
    require(path.is_relative_to(replay.PROJECT) or path == guard.ROOT / relative,
            "MANAGED_CLOSE_AUTHORITY_PATH_INVALID")
    return sealed(path, ref["sha256"])


def activation_records(store, db):
    return sorted(store.read_owner(db, REGISTRY_ACTIVATION, ACCOUNT), key=lambda row: row["version"])


def registry_versions(db=None):
    baseline = sealed(REGISTRY, REGISTRY_SHA)
    require(baseline["schema"] == "03.managed_daily_close.registry.v1", "MANAGED_CLOSE_AUTHORITY_SCHEMA_INVALID")
    if db is not None:
        rows = activation_records(replay.SimulationPolicies, db)
    elif REGISTRY_STATE.exists() or REGISTRY_STATE.is_symlink() or REGISTRY_RELEASES.exists():
        store = replay.shared_store(REGISTRY_STATE)
        with store.transaction() as current:
            replay.verify_namespace(store, current)
            rows = activation_records(store, current)
    else:
        rows = []
    activated = rows[-1]["registry"] if rows else None
    head, versions = managed_registry_release.read(
        REGISTRY_RELEASES, replay.PROJECT, REGISTRY, REGISTRY_SHA, baseline,
        activated["sha256"] if activated else REGISTRY_TRUSTED_HEAD_SHA, CURRENT, activated=activated)
    prior = REGISTRY_TRUSTED_HEAD_SHA or REGISTRY_SHA
    lineage = {digest: index for index, digest in enumerate(versions)}
    for version, row in enumerate(rows, 1):
        ref, run = row["registry"], row["run_id"]
        digest = ref["sha256"]
        require(type(row["version"]) is int and row["version"] == version
                and prior in lineage and digest in lineage and lineage[digest] == lineage[prior] + 1
                and row["prior_registry_sha256"] == prior
                and ref["path"] == versions[digest][0].relative_to(replay.PROJECT).as_posix(),
                "MANAGED_REGISTRY_ACTIVATION_LINEAGE_INVALID")
        before, after = versions[prior][1]["runs"], versions[digest][1]["runs"]
        require(after.keys() - before.keys() == {run} and
                after[run]["approval_release"]["application_sha256"] == row["application_sha256"] and
                instant(after[run]["opening_admission"]["authorized_at"]) <= instant(row["activated_at"]),
                "MANAGED_REGISTRY_ACTIVATION_APPROVAL_MISMATCH")
        prior = digest
    return head, versions


def registry_binding(path=None, digest=None):
    """Return the effective registry as of one committed activation and its exact immutable file."""
    head, versions = registry_versions()
    if path is None and digest is None:
        digest = head
    else:
        require(isinstance(digest, str) and digest in versions and versions[digest][0] == path,
                "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
    selected, value = versions[digest]
    release = calendar_release.active(value.get("calendar"))
    if release is not None:
        value = value | {"calendar": release["calendar"]}
    return {"path": selected, "sha256": digest}, value


def registry():
    return registry_binding()[1]


def sessions(origin, *, include_previous=False):
    schedule = reference(origin["schedule"])
    authority = reference(origin["authority"])
    field = origin["calendar_rows"]
    if field == "cash_core_sessions":
        require(schedule["source_authority"]["sha256"] == origin["authority"]["sha256"],
                "MANAGED_CLOSE_CALENDAR_AUTHORITY_MISMATCH")
        rows = schedule[field]
        if include_previous:
            previous_day = authority.get("previous_session")
            anchor = schedule.get("boundary_anchors", {}).get(previous_day)
            require(anchor is not None and rows and anchor.get("date") == previous_day
                    and previous_day < min(row["date"] for row in rows),
                    "MANAGED_CLOSE_CALENDAR_PREVIOUS_SESSION_MISMATCH")
            rows = [anchor, *rows]
    else:
        require(field == "trading_with_anchors" and schedule["authority"] == authority
                and schedule["source_sha256"] == origin["authority"]["sha256"],
                "MANAGED_CLOSE_CALENDAR_AUTHORITY_MISMATCH")
        rows = schedule[field].values()
    require(authority["market"] == "XNYS", "MANAGED_CLOSE_CALENDAR_MARKET_MISMATCH")
    closes = {}
    for row in sorted(rows, key=lambda row: row["date"]):
        day = date.fromisoformat(row["date"]).isoformat()
        close = timestamp(row["close_at"])
        require(day not in closes and close[:10] == day and row["close_type"] in {"regular", "early"},
                "MANAGED_CLOSE_CALENDAR_SESSION_INVALID")
        closes[day] = close
    return closes


def receipt_for(run_id, config, registered, day, event):
    return {"run_id": run_id, "session_date": day, "closed_at": event["as_of"], "recorded_at": event["recorded_at"],
            "policy_scope": registered["policy_scope"], "policy_id": registered["policy_id"],
            "policy_sha256": registered["policy_sha256"], "account_id": config["account_id"],
            "strategy_id": config["strategy_id"], "currency": config["currency"],
            "ledger_snapshot_id": event["ledger_id"], "event_upper_seq": event["event_upper_seq"],
            **{name: event[name] for name in BALANCES}, "source_scope": registered["source_scope"],
            "previous_session_date": event["previous_session_date"], "previous_close_ledger_id": event["previous_close_ledger_id"]}


def close_event(previous, closed_at, recorded_at, prior_day, prior_id):
    event = {"event_upper_seq": previous["event_upper_seq"] + 1, "kind": "daily_close", "as_of": closed_at,
             "previous_ledger_id": previous["ledger_id"], "recorded_at": recorded_at,
             "previous_session_date": prior_day, "previous_close_ledger_id": prior_id,
             **{key: previous[key] for key in BALANCES}, "valuation_status": "awaiting_licensed_05_close_marks"}
    return {**event, "ledger_id": engine.hash_body(event)}


def opening_binding(days, day, baseline, closed):
    index = days.index(day)
    require(index > 0, "MANAGED_CLOSE_PREVIOUS_TRADING_DAY_UNKNOWN")
    prior_day = days[index - 1]
    prior = closed.get(prior_day) or (baseline if prior_day == baseline["session_date"] else None)
    require(prior is not None, "MANAGED_CLOSE_PREVIOUS_TRADING_DAY_REQUIRED", expected=prior_day)
    return prior_day, prior["ledger_snapshot_id"]


def read_chain(store, db, run_id, config, registered, calendar):
    baseline = registered["opening_baseline"]
    chain, closed, original = [], {}, {}
    for seq, body in db.execute("SELECT seq,snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq", (run_id,)):
        event = json.loads(body)
        identity = event.pop("ledger_id")
        require(seq == len(chain) == event["event_upper_seq"] and identity == engine.hash_body(event)
                and event["previous_ledger_id"] == (chain[-1]["ledger_id"] if chain else None)
                and (not chain or instant(event["as_of"]) >= instant(chain[-1]["as_of"]))
                and (not chain or chain[-1]["kind"] != "daily_close"
                     or instant(event["as_of"]) > instant(chain[-1]["as_of"])),
                "MANAGED_CLOSE_NATIVE_CHAIN_INVALID", seq=seq)
        event["ledger_id"] = identity
        for name in ("cash", "fees_to_date"):
            engine.decimal(event[name])
        require(all(engine.ID_PATTERN.fullmatch(name) and engine.decimal(value) > 0
                    for name, value in event["positions"].items()), "MANAGED_CLOSE_POSITION_INVALID", seq=seq)
        if event["kind"] == "managed_open_rebalance":
            from .managed_increment import verify_event

            verify_event(store, db, run_id, config, registered, calendar, chain, closed, event)
        elif event["kind"] != "daily_close":
            require(event["kind"] in NATIVE_KINDS and registered["native_snapshot_ids"].get(str(seq)) == identity,
                    "MANAGED_CLOSE_NATIVE_SNAPSHOT_NOT_APPROVED", seq=seq)
            original[str(seq)] = identity
        else:
            day = event["as_of"][:10]
            require(bool(chain) and day not in closed and calendar.get(day) == event["as_of"]
                    and instant(event["recorded_at"]) >= instant(event["as_of"]),
                    "MANAGED_CLOSE_NATIVE_CLOSE_CLOCK_INVALID")
            prior_day, prior_id = opening_binding(list(calendar), day, baseline, closed)
            require(event == close_event(chain[-1], calendar[day], event["recorded_at"], prior_day, prior_id),
                    "MANAGED_CLOSE_NATIVE_CLOSE_CONTENT_MISMATCH")
            receipt = store.read_record(db, KIND, f"{run_id}/{day}", required=False)
            require(receipt == receipt_for(run_id, config, registered, day, event), "MANAGED_CLOSE_ATOMIC_RECEIPT_MISMATCH")
            closed[day] = receipt
        chain.append(event)
    require(original == registered["native_snapshot_ids"] and bool(chain), "MANAGED_CLOSE_NATIVE_INPUT_SET_MISMATCH")
    seq, day = baseline["event_upper_seq"], baseline["session_date"]
    require(type(seq) is int and 0 <= seq < len(chain) and chain[seq]["ledger_id"] == baseline["ledger_snapshot_id"]
            and chain[seq]["kind"] == "settle" and timestamp(chain[seq]["as_of"]) == calendar.get(day)
            and day not in closed, "MANAGED_CLOSE_OPENING_BASELINE_MISMATCH")
    return chain, closed


def context(store, db, run_id, expected_policy, registered, calendar):
    replay.verify_namespace(store, db)
    row = db.execute("SELECT config FROM portfolio_runs WHERE run_id=?", (run_id,)).fetchone()
    require(row is not None, "MANAGED_CLOSE_NATIVE_RUN_REQUIRED")
    config = json.loads(row[0])
    frozen = config["portal_policy"]
    policy = frozen["configuration"]
    require(document(config)[1] == registered["config_sha256"] and config["scope"] == registered["source_scope"]
            and config["currency"] == "USD" and config["asset_class"] == "common_stock"
            and config["mode"] == MODE and config["account_id"] == ACCOUNT
            and frozen["config_id"] == expected_policy == registered["policy_id"] == policy["config_id"]
            and document(policy)[1] == frozen["sha256"] == registered["policy_sha256"]
            and policy["strategy_id"] == registered["policy_scope"],
            "MANAGED_CLOSE_PINNED_RUN_OR_POLICY_MISMATCH")
    chain, closed = read_chain(store, db, run_id, config, registered, calendar)
    return config, policy, chain, closed


def finish(store, run_id, day, requested_close, expected_policy, expected_snapshot, *, read_only):
    require(DIGEST.fullmatch(run_id) and DIGEST.fullmatch(expected_snapshot), "MANAGED_CLOSE_INVALID_ID")
    source = registry()
    approved = source["runs"].get(run_id)
    require(approved is not None, "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN")
    require(approved["source_scope"] in {CURRENT, CONTROL}, "MANAGED_CLOSE_RUN_SCOPE_INVALID")
    origin = source["calendar"]
    has_previous_anchor = origin["calendar_rows"] == "cash_core_sessions"
    calendar = sessions(origin, include_previous=has_previous_anchor)
    require(day in calendar and (not has_previous_anchor or day != next(iter(calendar))),
            "MANAGED_CLOSE_NOT_TRADING_SESSION")
    closed_at = calendar[day]
    require(timestamp(requested_close) == closed_at, "MANAGED_CLOSE_NOT_SCHEDULED_CLOSE")
    require(instant(closed_at) <= replay.now(), "MANAGED_CLOSE_BEFORE_SCHEDULED_CLOSE")
    scope = approved["policy_scope"]

    def inspect(db):
        config, policy, chain, closed = context(store, db, run_id, expected_policy, approved, calendar)
        replay.effective(store, db, scope, closed_at, expected=policy)
        row = store.read_record(db, KIND, f"{run_id}/{day}", required=False)
        require(row == closed.get(day), "MANAGED_CLOSE_ATOMIC_RECEIPT_MISMATCH")
        if row:
            require(chain[row["event_upper_seq"]]["previous_ledger_id"] == expected_snapshot,
                    "MANAGED_CLOSE_EXPECTED_SNAPSHOT_MISMATCH")
        return config, policy, chain, closed, row

    if read_only:
        with store.transaction() as db:
            _, _, _, _, prior = inspect(db)
            require(prior is not None, "MANAGED_CLOSE_RECEIPT_NOT_FOUND")
            return {"status": "replayed", "receipt": prior}
    with replay.transaction(store) as db:
        config, policy, chain, closed, prior = inspect(db)
        if prior is not None:
            return {"status": "replayed", "receipt": prior}
        at = timestamp(replay.now().isoformat())
        replay.effective(store, db, scope, at, expected=policy)
        previous = chain[-1]
        prior_day, prior_id = opening_binding(list(calendar), day, approved["opening_baseline"], closed)
        require(previous["ledger_id"] == expected_snapshot and instant(previous["as_of"]) <= instant(closed_at),
                "MANAGED_CLOSE_EXPECTED_SNAPSHOT_MISMATCH")
        require(instant(at) >= instant(closed_at) and
                (previous["kind"] != "daily_close" or instant(previous["recorded_at"]) <= instant(at)),
                "MANAGED_CLOSE_REGISTRATION_CLOCK_INVALID")
        event = close_event(previous, closed_at, at, prior_day, prior_id)
        record = receipt_for(run_id, config, approved, day, event)
        db.execute("INSERT INTO portfolio_events VALUES (?, ?, ?)",
                   (run_id, event["event_upper_seq"], engine.encoded(event)))
        store.put(db, KIND, f"{run_id}/{day}", run_id, record)
        replay.effective(store, db, scope, replay.now().isoformat(), expected=policy)
        return {"status": "closed", "receipt": record}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy-db", type=Path, required=True)
    commands = parser.add_subparsers(dest="operation", required=True)
    for name in ("close", "read"):
        cli = commands.add_parser(name)
        cli.add_argument("--run-id", required=True)
        cli.add_argument("--session", type=lambda raw: date.fromisoformat(raw).isoformat(), required=True)
        cli.add_argument("--closed-at", required=True, help="Expected official core-session close, with timezone.")
        cli.add_argument("--expected-policy-id", required=True)
        cli.add_argument("--expected-ledger-id", required=True, help="Latest native snapshot before adding this close.")
    args = parser.parse_args()
    try:
        result = finish(replay.shared_store(args.policy_db), args.run_id, args.session, args.closed_at,
                        args.expected_policy_id, args.expected_ledger_id, read_only=args.operation == "read")
    except replay.Rejected as error:
        print(json.dumps({"status": "rejected", "reason": error.code, "evidence": error.evidence}))
        raise SystemExit(2) from error
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
