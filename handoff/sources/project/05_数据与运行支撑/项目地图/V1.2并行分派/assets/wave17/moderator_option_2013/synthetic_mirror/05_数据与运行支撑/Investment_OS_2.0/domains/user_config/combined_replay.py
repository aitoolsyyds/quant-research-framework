"""Explicit, policy-bound research replay of the independently verified 2018 pair."""
import argparse
from decimal import Decimal, DecimalException
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import sys

from . import replay
from .replay import FIELDS, audit, engine, require
from .store import ACCOUNT, document
from history import PortalHistory


SCOPE = "combined"
ADMISSION = "combined_2018_admission"
PAIR = "2018-03-to-06"
STRATEGY = "combined:AssetGrowth+Mom12m"
MAP = replay.PROJECT / "05_数据与运行支撑/项目地图"
EXEC = MAP / "V1.2并行分派/execution"
PACKETS = {
    "AssetGrowth": "c720df9735d27a0d82d6457eb09067f286fe8ed5ab00e832ca7d177ee9d42865",
    "Mom12m": "7123d9dafab7fd4e16c87f71d91fc0b6d7603141207d2f8b0e00b59d2d22604e",
}
CONTROLLER_SHA = "2ab9b99a1e2bd08a0eca0a9f81f6e0dbba442653dc29746e0a8b72f57c00200b"
NETTING_SHA = "6b65f99dac17af978a6f9934f8a54c552dc8407da949e15dd86d6173e7bfd93b"
MARKET_SHA = "19f4477539aba5111def5157b7c9a8da060b4a8b502055a2904f33997d24e92f"


def pinned(path, digest):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == digest, "COMBINED_RESEARCH_SOURCE_CHANGED", name=path.name)
    return raw


def source_pair():
    controller_path = MAP / "V1.2中控联调/2018_真实反向订单净额验收.json"
    review = json.loads(pinned(controller_path, CONTROLLER_SHA))
    require(review["equal_modeled_book"] is True and review["check"]["status"] == "PASS"
            and review["check"]["native_fills"] == 96 and review["check"]["modeled_net_fills"] == 93,
            "COMBINED_RESEARCH_ACCEPTANCE_REQUIRED")
    netting_path = EXEC / "wave4/historical_netting.py"
    pinned(netting_path, NETTING_SHA)
    sys.path.insert(0, str(netting_path.parent))
    from historical_netting import combine, for_04

    packets = {}
    for name, digest in PACKETS.items():
        path = EXEC / f"wave5/coverage/{name}_packet.json"
        packet = json.loads(pinned(path, digest))
        require(packet["config"]["strategy_id"].endswith(":" + name)
                and packet["config"]["fee_bps"] == 10
                and packet["periods"][0]["open_at"] == "2018-03-01T14:30:00+00:00"
                and packet["periods"][-1]["close_at"] == "2018-06-01T13:30:00+00:00",
                "COMBINED_HISTORICAL_INPUT_WINDOW_MISMATCH", strategy=name)
        packets[name] = packet
    return packets, combine, for_04


def money(value, *, positive=False):
    amount = engine.decimal(value)
    require(amount == engine.dollars(amount) and (not positive or amount > 0), "COMBINED_REQUIRES_USD_CENTS")
    return str(engine.dollars(amount))


def observed_risk(book, policy, max_fees):
    # Check modeled external orders and internal transfers under the same policy.
    events = []
    for row in book["events"]:
        account = row["account"]
        seq = row["event_upper_seq"]
        require(Decimal(account["cash"]) >= 0
                and all(Decimal(leg["net_modeled"]["cash"]) >= 0 for leg in row["strategies"].values()),
                "COMBINED_NEGATIVE_CASH", seq=seq)
        require(Decimal(account["fees"]) <= Decimal(max_fees), "COMBINED_FEE_LIMIT_EXCEEDED",
                seq=seq, observed=account["fees"], limit=max_fees)
        fills = [{"security_id": fill["security_id"], "quantity": str(abs(Decimal(fill["signed_quantity"]))),
                  "side": "buy" if Decimal(fill["signed_quantity"]) > 0 else "sell"}
                 for fill in row["modeled_external_fills"]]
        fills.extend({"security_id": cross["security_id"], "quantity": cross["quantity"], "side": "internal_cross"}
                     for cross in row["modeled_internal_transfers"])
        events.append({"event_upper_seq": seq, "kind": row["kind"], "nav_exact": account["nav"],
                       "positions": account["positions"], "marks": row["marks"], "fills": fills})
    limits = {field: engine.decimal(policy[field]) for field in FIELDS}
    result = audit(events, limits, policy["max_positions"])
    return {**result, "terminal_fees_usd": book["events"][-1]["account"]["fees"], "max_fees_usd": max_fees,
            "checked_external_fills": sum(len(row["modeled_external_fills"]) for row in book["events"]),
            "checked_internal_transfers": sum(len(row["modeled_internal_transfers"]) for row in book["events"])}


class StrategyCashShortfall(replay.Rejected):
    def __init__(self, binding, evidence):
        super().__init__("NEGATIVE_CASH_UNSUPPORTED", evidence)
        self.binding = binding


def first_cash_shortfall(books, funding):
    # Only reconstruct the cash trail after the sealed netter rejects. Keep
    # matching, cent rounding and fee allocation with its original net_symbol.
    from historical_netting import net_symbol

    cash = {name: Decimal(value) for name, value in funding.items()}
    rate = Decimal(next(iter(books.values()))["config"]["fee_bps"]) / 10000
    names = sorted(books)
    for seq, events in enumerate(zip(*(books[name]["events"] for name in names), strict=True)):
        prior = cash.copy()
        moves, prices = {}, {}
        for name, event in zip(names, events, strict=True):
            cash[name] += sum(map(Decimal, event.get("cash_distributions", {}).values()))
            for fill in event.get("fills", []):
                security = fill["security_id"]
                quantity = Decimal(fill["quantity"])
                moves.setdefault(security, {})[name] = quantity if fill["side"] == "buy" else -quantity
                prices[security] = Decimal(event["price_grid"][security])
        for security, legs in sorted(moves.items()):
            external, internal = net_symbol(security, legs, prices[security], rate, f"cash:{seq}")
            for transfer in internal:
                amount = Decimal(transfer["notional"])
                cash[transfer["buyer"]] -= amount
                cash[transfer["seller"]] += amount
            if external:
                direction = -1 if Decimal(external["signed_quantity"]) > 0 else 1
                for name, posting in external["strategies"].items():
                    cash[name] += direction * Decimal(posting["notional"]) - Decimal(posting["fee"])
        deficits = [{"strategy": name, "prior_cash_usd": format(prior[name], ".2f"),
                     "batch_cash_change_usd": format(value - prior[name], ".2f"),
                     "observed_cash_usd": format(value, ".2f"), "minimum_cash_usd": "0.00"}
                    for name, value in cash.items() if value < 0]
        if deficits:
            return {"seq": seq, "kind": events[0]["kind"], "as_of": events[0]["as_of"],
                    "combined_cash_usd": format(sum(cash.values()), ".2f"), "strategy_shortfalls": deficits}
    return None


def prepare(policy, cash_by_strategy, max_fees):
    packets, combine, _ = source_pair()
    budget = engine.decimal(policy["budget"])
    funding = sum(map(Decimal, cash_by_strategy.values()))
    require(funding <= budget, "BUDGET_EXCEEDED", allocated=str(funding), budget=str(budget))
    binding = {"window": PAIR, "policy_scope": SCOPE, "policy_id": policy["config_id"], "policy_sha256": document(policy)[1],
               "packet_sha256": PACKETS, "controller_acceptance_sha256": CONTROLLER_SHA, "netting_sha256": NETTING_SHA,
               "cash_by_strategy": cash_by_strategy, "max_fees_usd": max_fees}
    books, candidates = {}, {}
    for name, packet in packets.items():
        packet["config"].update(starting_cash=cash_by_strategy[name], combined_admission=binding)
        run_id = engine.hash_body(packet)
        events = engine.events_for(packet)
        books[name] = {"source": "03_historical_portfolio_sqlite",
                       "run_id": run_id, "config": packet["config"], "events": events}
        candidates[name] = replay.Prepared(SCOPE, policy, binding, packet, events, None, None)
    try:
        combined = combine(books, ACCOUNT)
    except ValueError as fault:
        if str(fault) == "NEGATIVE_CASH_UNSUPPORTED":
            evidence = first_cash_shortfall(books, cash_by_strategy)
            if evidence is not None:
                raise StrategyCashShortfall(binding, evidence) from fault
        raise
    combined["admission_context"] = binding
    return combined, books, candidates, binding


def record_refusal(store, policy, binding, run_id, fault):
    key = "drawdown_action" if fault.code == "DRAWDOWN_LIMIT_EXCEEDED" else "limit_action"
    outcome = {"reason": fault.code, "details": fault.evidence, "trigger": key}
    hold = policy[key] == "pause_and_review"
    prepared = replay.Prepared(SCOPE, policy, binding, {}, [], None, outcome if hold else None,
                               None if hold else outcome)
    with replay.transaction(store) as db:
        at = replay.now().isoformat()
        replay.effective(store, db, SCOPE, at, expected=policy)
        if hold:
            for sql in replay.TRANSACTION_SCHEMA:
                db.execute(sql)
            entry = replay.stage_review(db, prepared, run_id, at)
            result = {"status": "rejected", "reason": "MANUAL_REVIEW_REQUIRED", "review": entry}
        else:
            entry = replay.stage_risk_denial(store, db, prepared, run_id, at)
            result = {"status": "rejected", "reason": fault.code, "evidence": fault.evidence, "decision": entry}
        replay.effective(store, db, SCOPE, replay.now().isoformat(), expected=policy)
        return result


def start(store, expected, cash, max_fees):
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        policy = replay.effective(store, db, SCOPE, replay.now().isoformat())
        require(policy["config_id"] == expected, "POLICY_VERSION_CHANGED", prepared_version=expected,
                observed_version=policy["config_id"])
    try:
        combined, books, candidates, binding = prepare(policy, cash, max_fees)
    except StrategyCashShortfall as fault:
        return record_refusal(store, policy, fault.binding, document(fault.binding)[1], fault)
    run_id = document(binding)[1]
    try:
        risk = observed_risk(combined, policy, max_fees)
    except replay.Rejected as fault:
        return record_refusal(store, policy, binding, run_id, fault)
    content = {"run_id": run_id, "binding": binding, "policy": policy, "risk": risk, "book": combined}
    with replay.transaction(store) as db:
        replay.effective(store, db, SCOPE, replay.now().isoformat(), expected=policy)
        old = store.read_record(db, ADMISSION, run_id, required=False)
        if old is not None:
            require({key: value for key, value in old.items() if key != "admitted_at"} == content,
                    "COMBINED_ADMISSION_CONTENT_CHANGED")
            return {"status": "accepted", "replayed": True, "admission": old}
        for sql in replay.TRANSACTION_SCHEMA:
            db.execute(sql)
        for name, candidate in candidates.items():
            replay.stage_native(db, candidate, books[name]["run_id"])
        admitted_at = replay.now().isoformat()
        admission = {**content, "admitted_at": admitted_at}
        store.put(db, ADMISSION, run_id, SCOPE, admission)
        replay.effective(store, db, SCOPE, replay.now().isoformat(), expected=policy)
    return {"status": "accepted", "replayed": False, "admission": admission}


def read_admission(store, run_id):
    require(re.fullmatch(r"[a-f0-9]{64}", run_id), "INVALID_COMBINED_RUN_ID")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        answer = store.read_record(db, ADMISSION, run_id, required=False)
        require(answer is not None, "COMBINED_ADMISSION_UNKNOWN")
        policy = replay.effective(store, db, SCOPE, answer["admitted_at"], expected=answer["policy"])
        binding = answer["binding"]
        book, books, _, expected_binding = prepare(policy, binding["cash_by_strategy"], binding["max_fees_usd"])
        require(answer["run_id"] == run_id == document(expected_binding)[1] and binding == expected_binding
                and book == answer["book"] and observed_risk(book, policy, binding["max_fees_usd"]) == answer["risk"],
                "COMBINED_ADMISSION_BINDING_MISMATCH")
        for name, native in books.items():
            require(engine.load_book(store.path, native["run_id"]) == native,
                    "COMBINED_NATIVE_LEDGER_MISMATCH", strategy=name)
    return answer


def publish(store, run_id):
    admission = read_admission(store, run_id)
    book, policy = admission["book"], admission["policy"]
    _, _, for_04 = source_pair()
    path = store.path.with_name("combined_2018_history.sqlite3")
    require(not path.is_symlink() and (not path.exists() or path.is_file() and path.stat().st_nlink == 1),
            "COMBINED_HISTORY_PATH_NOT_PRIVATE")
    history = PortalHistory(path)
    ledger = for_04(book, admission["admitted_at"])
    amount = str(sum(map(Decimal, admission["binding"]["cash_by_strategy"].values())))
    projection = {"account_id": ACCOUNT, "strategy_id": STRATEGY, "currency": "USD", "budget": amount,
                  "max_order_qty": policy["max_order_qty"], "max_positions": policy["max_positions"]}
    display_run = "history-combined-" + run_id
    history.save_draft("draft-" + display_run, projection)
    config = history.activate("config-" + display_run, "draft-" + display_run)
    history.start_run(display_run, ACCOUNT, STRATEGY, config["effective_at"],
                      source_run_id=ledger["source_ledger_id"], historical_replay=True)
    binding = {"admission_sha256": document(admission)[1], **admission["binding"]}
    with history.transaction(write=True) as db:
        history.put(db, "source_binding", display_run, display_run, binding)
    market = json.loads(pinned(EXEC / "wave6/published/benchmark_evidence.json", MARKET_SHA))
    publication = history.publish(display_run, ledger, book, market["benchmarks"])
    return {"publication": publication, "source_binding": binding, "history": history.history(display_run)}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--policy-db", type=Path, required=True)
    commands = cli.add_subparsers(dest="operation", required=True)
    create = commands.add_parser("start")
    create.add_argument("--window", required=True, choices=[PAIR])
    create.add_argument("--expected-policy-id", required=True)
    create.add_argument("--mom12m-cash", required=True)
    create.add_argument("--assetgrowth-cash", required=True)
    create.add_argument("--max-fees-usd", required=True)
    for operation in ("read", "publish"):
        commands.add_parser(operation).add_argument("--run-id", required=True)
    args = cli.parse_args()
    try:
        store = replay.shared_store(args.policy_db)
        if args.operation == "start":
            funding = {"Mom12m": money(args.mom12m_cash, positive=True), "AssetGrowth": money(args.assetgrowth_cash, positive=True)}
            result = start(store, args.expected_policy_id, funding, money(args.max_fees_usd))
        elif args.operation == "read":
            result = read_admission(store, args.run_id)
        else:
            result = publish(store, args.run_id)
    except replay.Rejected as exc:
        print(json.dumps({"status": "rejected", "reason": exc.code, "evidence": exc.evidence}))
        raise SystemExit(2) from exc
    except (OSError, ValueError, TypeError, KeyError, DecimalException, sqlite3.Error) as exc:
        print(json.dumps({"status": "rejected", "reason": str(exc)}))
        raise SystemExit(2) from exc
    print(json.dumps(result, ensure_ascii=False))
    if result.get("status") == "rejected":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
