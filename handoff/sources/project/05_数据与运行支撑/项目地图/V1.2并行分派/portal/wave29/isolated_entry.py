"""Invoke canonical CLIs against redirected test-only authority and real project input paths."""
import argparse
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import importlib
import json
from pathlib import Path
import sys


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
ROOT = WAVE / "mirror/05_数据与运行支撑/Investment_OS_2.0"
SOURCE = WAVE.parents[1] / "research/wave29/batch_authority.json"
sys.path.insert(0, str(ROOT))

from domains.data_support import close_batches as batch
from domains.user_config import managed_close as native
from domains.user_config.store import ACCOUNT, MODE, SimulationPolicies
from performance import document


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def adjust_source_roots():
    # The source bytes and known-path entitlement stay under their real project root.
    native.replay.PROJECT = batch.PROJECT = PROJECT
    batch.PROVIDER = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
    batch.IDENTITY = batch.PROVIDER / "clean/tickers.parquet"
    batch.LICENSE = batch.PROVIDER / "DATA_HANDOFF.md"


def seed(state, missing):
    assert state.is_relative_to(WAVE)
    state.mkdir()
    (state / "data_support").mkdir()
    clock = [datetime.fromisoformat("2026-12-03T13:00:00Z")]
    store = SimulationPolicies(state / "policies.sqlite3", clock=lambda: clock[0])
    store.initialize()
    settings = {"budget": "1000.00", "currency": "USD", "risk_preference": "balanced",
                "max_positions": 10, "max_order_qty": "100", "max_gross_exposure_pct": "100",
                "max_position_pct": "100", "max_drawdown_pct": "100",
                "limit_action": "block_new", "drawdown_action": "block_new"}
    draft = store.mutate("draft", "value", "", "wave29_isolated_only", settings=settings)
    clock[0] = datetime.fromisoformat("2026-12-03T13:01:00Z")
    policy = store.mutate("activate", "value", draft["config_id"], "wave29_isolated_only",
                          draft_id=draft["config_id"], draft_hash=document(draft)[1], confirmed=True)
    config = {"account_id": ACCOUNT, "mode": MODE, "scope": native.CONTROL, "asset_class": "common_stock",
              "strategy_id": "wave29-isolated-05-valuation", "currency": "USD", "starting_cash": "1000.00",
              "portal_policy": {"config_id": policy["config_id"], "sha256": document(policy)[1],
                                "configuration": policy}}
    run = document([str(state.relative_to(WAVE)), config])[1]
    holdings = {"SHARADAR:198508": "1.000000", "SHARADAR:199233": "2.000000"}
    if missing:
        holdings["SHARADAR:999990001"] = "1.000000"
    events = []
    for kind, at, cash, positions, fees in (
        ("initial_cash", "2026-12-03T14:30:00Z", "1000.00", {}, "0.00"),
        ("rebalance", "2026-12-03T14:31:00Z", "250.00", holdings, "1.00"),
        ("settle", "2026-12-03T21:00:00Z", "250.00", holdings, "1.00"),
    ):
        body = {"event_upper_seq": len(events), "kind": kind, "as_of": at, "cash": cash,
                "positions": positions, "fees_to_date": fees,
                "previous_ledger_id": events[-1]["ledger_id"] if events else None}
        events.append({**body, "ledger_id": native.engine.hash_body(body)})
    with native.replay.transaction(store) as db:
        for ddl in native.replay.TRANSACTION_SCHEMA:
            db.execute(ddl)
        native.replay.stage_native(db, native.replay.Prepared("value", policy, {}, {"config": config},
                                                              events, None, None), run)
    original = native.registry()
    official = native.sessions(original["calendar"], include_previous=True)
    day1, day2 = ("2026-12-04", "2026-12-07")
    date_list = {"2026-12-03": events[-1]["as_of"], day1: official[day1], day2: official[day2]}
    authority = {"market": "XNYS", "purpose": "isolated_03_fixture_including_prior_seed_session"}
    authority_file, schedule_file = state / "calendar_authority.json", state / "calendar.json"
    authority_file.write_text(json.dumps(authority))
    schedule_file.write_text(json.dumps({"authority": authority, "source_sha256": sha(authority_file),
        "trading_with_anchors": {day: {"date": day, "close_at": at, "close_type": "regular"}
                                 for day, at in date_list.items()}}))
    def ref(path):
        return {"path": str(path.relative_to(PROJECT)), "sha256": sha(path)}
    approval = {"source_scope": native.CONTROL, "config_sha256": document(config)[1],
                "policy_scope": "value", "policy_id": policy["config_id"],
                "policy_sha256": document(policy)[1],
                "native_snapshot_ids": {str(event["event_upper_seq"]): event["ledger_id"] for event in events},
                "opening_baseline": {"session_date": "2026-12-03", "event_upper_seq": 2,
                                     "ledger_snapshot_id": events[2]["ledger_id"]}}
    isolated = state / "isolated_03_registry.json"
    isolated.write_text(json.dumps({**original, "runs": {run: approval}, "calendar": {
        "schedule": ref(schedule_file), "authority": ref(authority_file), "calendar_rows": "trading_with_anchors"}}))
    print(json.dumps({"run": run, "policy": policy["config_id"], "last": events[-1]["ledger_id"],
                      "registry": str(isolated), "closes": {day1: official[day1], day2: official[day2]},
                      "strategy": config["strategy_id"]}))


def synthetic_correction(admit_for_test):
    # This overlay is usable only in the verifier, never in the candidate CLI or the default store.
    batch.AUTHORITY, batch.AUTHORITY_SHA = SOURCE, sha(SOURCE)
    if admit_for_test is None:
        return
    real_read, real_resolve, real_lookup = batch.read, batch._resolve_batch, batch.valuation_marks
    batch.read = lambda state, as_of, control, **query: real_read(state, as_of, True, **query)
    batch._resolve_batch = lambda batch_id, as_of, control: real_resolve(batch_id, as_of, True)
    if admit_for_test:
        def compatible_scope(state, **query):
            actual = real_lookup(state, **query)
            # 04's revision consumer is tested using a fixture adding a clearly synthetic correction.
            # Without this explicit overlay the same correction is rejected by production's ACTUAL guard.
            return {**actual, "provenance": {asset: {**row, "scope": batch.ACTUAL}
                                            for asset, row in actual["provenance"].items()}}
        batch.valuation_marks = compatible_scope


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--seed", type=Path)
    parser.add_argument("--missing", action="store_true")
    parser.add_argument("--correction", choices=("register", "deny", "exercise"))
    parser.add_argument("module", nargs="?")
    parser.add_argument("args", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    adjust_source_roots()
    if args.seed:
        seed(args.seed.resolve(), args.missing)
    else:
        if args.registry:
            native.REGISTRY = args.registry.resolve()
            assert native.REGISTRY.is_relative_to(WAVE)
            native.REGISTRY_SHA = sha(native.REGISTRY)
        if args.correction:
            assert args.registry is not None
            synthetic_correction({"register": None, "deny": False, "exercise": True}[args.correction])
        sys.argv = [args.module, *args.args]
        if args.module == "read-bound":
            from domains.historical_performance import managed_close as reports
            state, run, strategy, session, as_of = args.args
            print(json.dumps(reports.read(Path(state), run, strategy, session, as_of)))
            raise SystemExit
        if args.module == "arithmetic-check":
            from performance import money, percent
            state, report_path, first_path, last_path = map(Path, args.args)
            result = json.loads(report_path.read_bytes())
            navs = []
            for path in (first_path, last_path):
                receipt = json.loads(path.read_bytes())["receipt"]
                known = batch.valuation_marks(state / "data_support", day=receipt["session_date"],
                                              as_of=result["quote_cutoff"])
                navs.append(Decimal(receipt["cash"]) + sum(Decimal(quantity) * Decimal(known["marks"][asset])
                            for asset, quantity in receipt["positions"].items()))
            report = result["report"]
            assert list(map(money, navs)) == [report["opening_nav"], report["closing_nav"]]
            assert percent(navs[1] / navs[0] - 1) == report["net_return_pct"]
            print(json.dumps({"native_snapshots": len(navs), "NAV_arithmetic_matches": True,
                              "return_arithmetic_matches": True, "price_body_in_evidence": False}))
            raise SystemExit
        importlib.import_module(args.module).main()
