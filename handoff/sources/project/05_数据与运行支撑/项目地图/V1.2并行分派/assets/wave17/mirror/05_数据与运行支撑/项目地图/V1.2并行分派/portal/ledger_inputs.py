"""Map the two observed SQLite exports to the same 04 input contract."""
from contextlib import closing
from importlib.util import module_from_spec, spec_from_file_location
from importlib import import_module
import json
from pathlib import Path
import sqlite3
import sys

from performance import BASIS, SCHEMA, amount, document, require


MAP = Path(__file__).resolve().parents[2]
P2 = MAP / "V1.2_P2固定样例联验"
P1_MANIFEST = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"
P1_RUN_ID = "549b6ee602bc35f08eff61aa044d7089df4488a71efff04465069770c90cb281"


def point(record, mark_at=None):
    quantity = amount(record["quantity"], "POSITION_QUANTITY_INVALID")
    if quantity:
        require(record.get("mark_price") is not None and mark_at and record.get("quote_id"), "VALUATION_MARK_MISSING")
    return {"as_of": record["as_of"], "available_at": record["as_of"], "event_upper_seq": record["event_upper_seq"],
            "cash": record["cash"], "fees_to_date": record["cumulative_fees"], "positions": [{
                "instrument_id": record["instrument_id"], "quantity": record["quantity"],
                "mark": {"ref": record["quote_id"], "as_of": mark_at,
                         "available_at": record["as_of"], "price": record["mark_price"]},
            }] if quantity else []}


def normalized(source, final, points):
    return {"schema": SCHEMA, "publisher": "03", "scope": source["scope"],
            "account_id": source["account_id"], "currency": source["currency"], "return_basis": BASIS,
            "valuation_basis": "opening_quote_at_settled_receipt", "cash_flow_policy": "no_external_cash_flows",
            "cost_policy": "03_explicit_fill_fees_in_cash",
            "execution_assumptions": {"matching": "opening_only", "position": "single_instrument_long_only",
                                      "valuation_timing": "opening_quote_at_settled_receipt",
                                      "clock": "synthetic_scenario", "company_actions": "absent_in_fixture"},
            "source_ledger_id": final["ledger_id"], "source_ledger_sha256": document(source)[1],
            "execution_config_id": final["config_id"],
            "valuations": points}


def load_p1(db_path=P2 / "portal_demo_history.sqlite3"):
    spec = spec_from_file_location("p2_replay", P2 / "replay.py")
    replay = module_from_spec(spec)
    spec.loader.exec_module(replay)
    pack = replay.load_pack(P1_MANIFEST)
    with closing(sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)) as db, db:
        db.execute("BEGIN")
        history = replay.history(db, P1_RUN_ID)
    source = history["original_ledger"]
    require(replay.simulate_report(pack, P1_MANIFEST, source) == history["performance"],
            "LEGACY_REPORT_RECONCILIATION_FAILED")
    opening = replay.contract.get(pack, source["position_id"])
    quote = replay.contract.get(pack, "QUOTE-OPEN-10")
    require(quote["instrument_id"] == source["instrument_id"] and quote["open_price"] == source["mark_price"],
            "LEGACY_QUOTE_MISMATCH")
    points = [
        point({**opening, "cumulative_fees": "0.00", "event_upper_seq": 0}),
        point({**source, "quote_id": "QUOTE-OPEN-10", "cumulative_fees": source["fees"]}, quote["observed_at"]),
    ]
    return history, normalized(source, source, points), replay.contract.get(pack, "CONFIG-02")


def normalize_continuous(source):
    require(source["source"] == "03_CONTINUOUS_SQLITE" and source["scope"] == "synthetic_only"
            and source["currency"] == "USD", "CONTINUOUS_SOURCE_UNSUPPORTED")
    execution_dir = str(Path(__file__).resolve().parents[1] / "execution")
    # Reuse 03's independent integer-cents reconciliation and native export.
    sys.path.insert(0, execution_dir)
    try:
        execution = import_module("for_04")
    finally:
        sys.path.remove(execution_dir)
    exported = execution.for_performance(source)
    final = source["latest"]
    require(final == source["periods"][-1] and final["event_upper_seq"] == source["confirmed_through_seq"],
            "CONTINUOUS_HISTORY_NOT_SETTLED")
    require(all(event["ledger"]["config_id"] == final["config_id"]
                and event["ledger"]["config_sha256"] == final["config_sha256"]
                and event["ledger"]["manifest_sha256"] == P1_MANIFEST for event in source["events"]),
            "CONTINUOUS_EXECUTION_CONFIG_CHANGED")
    require(exported["source_ledger_sha256"] == document(source)[1], "CONTINUOUS_SOURCE_HASH_MISMATCH")
    return {**exported, "execution_config_id": final["config_id"],
            "execution_config_sha256": final["config_sha256"]}
