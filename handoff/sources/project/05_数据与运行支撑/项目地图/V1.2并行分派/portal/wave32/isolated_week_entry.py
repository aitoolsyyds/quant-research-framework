"""Native test entry with isolated 03 approval and an explicitly synthetic weekly quote feed."""
import argparse
from datetime import datetime
from hashlib import sha256
import importlib
import json
from pathlib import Path
import sys


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
MIRROR = WAVE / "mirror/05_数据与运行支撑/Investment_OS_2.0"
V12 = WAVE.parents[1]
AUTHORITY = V12 / "execution/wave11/calendar_authority.json"
SCHEDULE = V12 / "execution/wave11/moderator_recheck/input/calendar.json"
SECURITY = "SHARADAR:999990032"
STRATEGY = "mom12m"
sys.path.insert(0, str(MIRROR))

from domains.data_support import close_batches
from domains.user_config import managed_close as native
from domains.user_config.store import ACCOUNT, MODE, SimulationPolicies
from performance import document, instant, require, timestamp


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha(path)}


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def event(prior, kind, at, cash, qty, fees):
    row = {"kind": kind, "event_upper_seq": prior["event_upper_seq"] + 1 if prior else 0,
           "previous_ledger_id": prior["ledger_id"] if prior else None,
           "as_of": at, "cash": cash, "positions": {SECURITY: qty} if qty else {}, "fees_to_date": fees}
    return {**row, "ledger_id": native.engine.hash_body(row)}


def seed(state):
    assert state.is_relative_to(WAVE)
    state.mkdir()
    (state / "data_support").mkdir()
    clock = [datetime.fromisoformat("2021-11-17T13:00:00Z")]
    store = SimulationPolicies(state / "policies.sqlite3", clock=lambda: clock[0])
    store.initialize()
    settings = {"budget": "100.00", "currency": "USD", "risk_preference": "isolated week's known fixture",
                "max_order_qty": "100", "max_positions": 10, "max_position_pct": "100",
                "max_gross_exposure_pct": "100", "max_drawdown_pct": "100", "limit_action": "block_new",
                "drawdown_action": "block_new"}
    draft = store.mutate("draft", "value", "", "wave32_isolated", settings=settings)
    clock[0] = datetime.fromisoformat("2021-11-17T13:01:00Z")
    policy = store.mutate("activate", "value", draft["config_id"], "wave32_isolated",
                          draft_id=draft["config_id"], draft_hash=document(draft)[1], confirmed=True)
    config = {"account_id": ACCOUNT, "mode": MODE, "scope": native.CONTROL, "asset_class": "common_stock",
              "strategy_id": STRATEGY, "currency": "USD", "starting_cash": "100.00",
              "portal_policy": {"config_id": policy["config_id"], "sha256": document(policy)[1],
                                "configuration": policy}}
    run = document([str(state.relative_to(WAVE)), config])[1]
    events = [event(None, "initial_cash", "2021-11-17T14:30:00Z", "100.00", None, "0.00")]
    events.append(event(events[-1], "rebalance", "2021-11-17T14:31:00Z", "80.00", "2", "0.40"))
    events.append(event(events[-1], "settle", "2021-11-17T21:00:00Z", "80.00", "2", "0.40"))
    with native.replay.transaction(store) as db:
        for ddl in native.replay.TRANSACTION_SCHEMA:
            db.execute(ddl)
        native.replay.stage_native(db, native.replay.Prepared("value", policy, {}, {"config": config}, events,
                                                              None, None), run)
    approval = {"source_scope": native.CONTROL, "config_sha256": document(config)[1],
                "policy_scope": "value", "policy_id": policy["config_id"], "policy_sha256": document(policy)[1],
                "native_snapshot_ids": {str(e["event_upper_seq"]): e["ledger_id"] for e in events},
                "opening_baseline": {"session_date": "2021-11-17", "event_upper_seq": 2,
                                     "ledger_snapshot_id": events[-1]["ledger_id"]}}
    origin = {"calendar_rows": "trading_with_anchors", "authority": ref(AUTHORITY), "schedule": ref(SCHEDULE)}
    registry = state / "isolated_registry.json"
    save(registry, {"schema": "03.managed_daily_close.registry.v1", "calendar": origin, "runs": {run: approval}})
    print(json.dumps({"registry": str(registry), "run": run, "strategy": STRATEGY,
                      "policy": policy["config_id"], "last_ledger_id": events[-1]["ledger_id"],
                      "calendar": native.sessions(origin, include_previous=True)}))


def insert_synthetic_event(state, registry, kind):
    assert state.is_relative_to(WAVE) and registry.is_relative_to(state)
    spec = read(registry)
    run, = spec["runs"]
    store = native.replay.shared_store(state / "policies.sqlite3")
    with native.replay.transaction(store) as db:
        prior, = db.execute("SELECT snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq DESC LIMIT 1",
                           (run,)).fetchone()
        cash, qty, fees = ("66.88", "3", "1.52") if kind == "rebalance" else ("90.00", "2", "0.40")
        value = event(json.loads(prior), kind, "2021-11-23T14:30:00Z", cash, qty, fees)
        db.execute("INSERT INTO portfolio_events VALUES (?,?,?)",
                   (run, value["event_upper_seq"], native.engine.encoded(value)))
    spec["runs"][run]["native_snapshot_ids"][str(value["event_upper_seq"])] = value["ledger_id"]
    save(registry, spec)
    print(json.dumps(value))


def synthetic_feed(quote_file, registry):
    assert quote_file.is_relative_to(WAVE) and registry.is_relative_to(quote_file.parent)
    original_policy = close_batches.authority

    def valuation_marks(state, *, day, as_of):
        assert state.parent.resolve() == quote_file.parent
        visible = [row for row in read(quote_file)[day] if instant(row["registered_at"]) <= instant(as_of)]
        require(visible, "CLOSE_BATCH_NOT_VISIBLE")
        row = visible[-1]
        value = row["price"]
        closed = native.sessions(native.registry()["calendar"], include_previous=True)[day]
        proof = {"scope": close_batches.ACTUAL, "synthetic_isolated_overlay": True,
                 "security_id": SECURITY, "session_date": day, "observed_at": closed,
                 "registered_at": row["registered_at"], "revision_source_received_at": row["registered_at"],
                 "first_source_received_at": visible[0]["registered_at"], "revision": len(visible),
                 "mark_sha256": document([SECURITY, day, original_policy()["valuation_basis"], value])[1]}
        return {"session_date": day, "known_as_of": timestamp(as_of), "marks": {SECURITY: value},
                "provenance": {SECURITY: proof}}

    close_batches.valuation_marks = valuation_marks


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--synthetic-quotes", type=Path)
    parser.add_argument("--seed", type=Path)
    parser.add_argument("--append-event", choices=("rebalance", "initial_cash"))
    parser.add_argument("module", nargs="?")
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    native.replay.PROJECT = close_batches.PROJECT = PROJECT
    close_batches.PROVIDER = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
    close_batches.LICENSE = close_batches.PROVIDER / "DATA_HANDOFF.md"
    close_batches.IDENTITY = close_batches.PROVIDER / "clean/tickers.parquet"
    if args.registry:
        native.REGISTRY = args.registry.resolve()
        assert native.REGISTRY.is_relative_to(WAVE)
        native.REGISTRY_SHA = sha(native.REGISTRY)
    if args.seed and args.append_event:
        insert_synthetic_event(args.seed.resolve(), native.REGISTRY, args.append_event)
    elif args.seed:
        seed(args.seed.resolve())
    else:
        if args.synthetic_quotes:
            synthetic_feed(args.synthetic_quotes.resolve(), native.REGISTRY)
        sys.argv = [args.module, *args.arguments]
        importlib.import_module(args.module).main()
