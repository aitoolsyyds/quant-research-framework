"""Verify a fixed ledger, then persist/read its history through separate CLI calls."""
import argparse
from contextlib import closing
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3

from jsonschema import Draft202012Validator, FormatChecker


P1 = Path(__file__).resolve().parents[1] / "V1.2_P1共用测试包_1.0.0"
SPEC = spec_from_file_location("p1_contract", P1 / "verify.py")
contract = module_from_spec(SPEC)
SPEC.loader.exec_module(contract)


def load_pack(digest):
    contract.require(contract.file_checksum(P1 / "manifest.json") == digest, "MANIFEST_HASH_MISMATCH")
    contract.check_hashes(P1, contract.read(P1 / "manifest.json"))
    fixture = contract.read(P1 / "fixture.json")
    validator = Draft202012Validator(contract.read(P1 / "contract.schema.json"),
                                    format_checker=FormatChecker())
    return contract.validate(fixture, validator)


def report(index, digest):
    declared = contract.get(index, "REPORT-01")
    ledger = contract.get(index, declared["ledger_id"])
    start = contract.get(index, ledger["position_id"])
    order = contract.get(index, "PARTIAL_BUY")
    events = [e for e in order["events"] if e["seq"] <= ledger["event_upper_seq"]]
    contract.require(start["quantity"] == "0.000000" and start["account_id"] == ledger["account_id"]
                     and start["currency"] == ledger["currency"], "OPENING_LEDGER_UNSUPPORTED")
    cash = contract.decimal(start["cash"])
    quantity = fees = 0
    for _, qty, price, fee in contract.unique_fills(events):
        cash -= contract.decimal(qty) * contract.decimal(price) + contract.decimal(fee)
        quantity += contract.decimal(qty)
        fees += contract.decimal(fee)
    nav = cash + quantity * contract.decimal(ledger["mark_price"])
    opening_nav = contract.decimal(start["cash"])
    result = {
        "report_id": "REPORT-01", "ledger_id": declared["ledger_id"],
        "manifest_sha256": digest, "scope": "synthetic_fixed_ledger_only",
        "opening_nav": f"{opening_nav:.2f}", "closing_nav": f"{nav:.2f}",
        "net_return_pct": f"{(nav / opening_nav - 1) * 100:.2f}", "fees": f"{fees:.2f}",
        "valuation_as_of": ledger["as_of"], "feedback_available_at": declared["feedback_available_at"],
        "benchmark_status": "awaiting_market_and_equal_weight_series",
    }
    contract.require((f"{cash:.2f}", f"{quantity:.6f}", result["closing_nav"],
                      result["net_return_pct"], result["fees"]) ==
                     (ledger["cash"], ledger["quantity"], declared["nav"],
                      declared["net_return_pct"], declared["fee"]), "LEDGER_RECONCILIATION_FAILED")
    return result


def document(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return text, sha256(text.encode()).hexdigest()


def put(db, kind, key, value):
    body, digest = document(value)
    previous = db.execute("SELECT kind, body, digest FROM items WHERE id = ?", (key,)).fetchone()
    if previous is not None:
        contract.require(previous == (kind, body, digest), "ID_CONTENT_CONFLICT")
        return
    db.execute("INSERT INTO items VALUES (?, ?, ?, ?)", (key, kind, body, digest))


def get(db, kind, key):
    row = db.execute("SELECT kind, body, digest FROM items WHERE id = ?", (key,)).fetchone()
    contract.require(row and row[0] == kind, "HISTORY_REFERENCE_MISSING")
    contract.require(sha256(row[1].encode()).hexdigest() == row[2], "HISTORY_HASH_MISMATCH")
    return json.loads(row[1])


def publish(db, index, digest, incoming):
    run = contract.get(index, "PORTAL-RUN-01")
    cfg = contract.get(index, run["config_id"])
    ledger = contract.get(index, run["ledger_id"])
    contract.require(cfg["status"] == "effective" and
                     contract.time(cfg["effective_at"]) <= contract.time(run["started_at"]) and
                     cfg["account_id"] == ledger["account_id"] == run["account_id"],
                     "HISTORICAL_BINDING_MISMATCH")
    contract.require(incoming == report(index, digest)
                     and incoming["report_id"] == run["report_id"]
                     and incoming["ledger_id"] == run["ledger_id"], "REPORT_BINDING_MISMATCH")
    db.execute("CREATE TABLE IF NOT EXISTS items (id TEXT PRIMARY KEY, kind TEXT, body TEXT, digest TEXT)")
    db.execute("BEGIN IMMEDIATE")
    with db:
        put(db, "config", run["config_id"], cfg)
        put(db, "config", "CONFIG-02", contract.get(index, "CONFIG-02"))
        put(db, "ledger", run["ledger_id"], ledger)
        put(db, "report", run["report_id"], incoming)
        put(db, "run", "PORTAL-RUN-01", {**run, "manifest_sha256": digest})
    return {"status": "PUBLISHED", "run_id": "PORTAL-RUN-01"}


def correct(db, index):
    original = get(db, "ledger", "LEDGER-ORIGINAL")
    correction = contract.get(index, "LEDGER-CORRECTION")
    contract.require(correction["supersedes"] == "LEDGER-ORIGINAL"
                     and correction["account_id"] == original["account_id"]
                     and correction["event_upper_seq"] > original["event_upper_seq"],
                     "LEDGER_CORRECTION_CONFLICT")
    db.execute("BEGIN IMMEDIATE")
    with db:
        put(db, "ledger", "LEDGER-CORRECTION", correction)
    return {"status": "CORRECTION_PUBLISHED", "correction_id": "LEDGER-CORRECTION"}


def simulate_report(index, digest, packet):
    ledger = dict(packet)
    ledger_id = ledger.pop("ledger_id", None)
    contract.require(document(ledger)[1] == ledger_id and ledger["source"] == "03_P1_SQLITE"
                     and ledger["scope"] == "synthetic_only" and ledger["manifest_sha256"] == digest,
                     "EXECUTION_LEDGER_INTEGRITY_ERROR")
    withdrawn = ledger["status"] == "WITHDRAWN_BEFORE_SEND"
    contract.require(ledger["status"] in {"FILLED", "PARTIAL_REMAINDER_CANCELLED", "CANCELLED", "WITHDRAWN_BEFORE_SEND",
                                         "PRICE_OUT_OF_BOUNDS", "RISK_RECHECK_REJECT"}
                     and ledger["reserved_quantity"] == "0.000000" and ledger["reserved_cash"] == "0.00",
                     "LEDGER_NOT_SETTLED")
    start = contract.get(index, ledger["position_id"])
    contract.require(start["account_id"] == ledger["account_id"]
                     and start["currency"] == ledger["currency"] and start["quantity"] == "0.000000"
                     and start["cash"] == ledger["opening_cash"] and (withdrawn or ledger["mark_price"] is not None)
                     and start["as_of"] <= ledger["as_of"], "OPENING_LEDGER_UNSUPPORTED")
    initial = contract.decimal(start["cash"])
    if withdrawn:
        contract.require(start["instrument_id"] == ledger["instrument_id"] and ledger["cash"] == start["cash"]
                         and ledger["quantity"] == "0.000000" and ledger["fees"] == "0.00",
                         "WITHDRAWAL_LEDGER_MISMATCH")
        close = initial
    else:
        close = (contract.decimal(ledger["cash"])
                 + contract.decimal(ledger["quantity"]) * contract.decimal(ledger["mark_price"]))
    report = {"report_publisher": "04", "scope": "synthetic_actual_03_handoff",
              "ledger_id": ledger_id, "target_id": ledger["target_id"], "manifest_sha256": digest,
              "currency": ledger["currency"], "opening_nav": f"{initial:.2f}", "closing_nav": f"{close:.2f}",
              "net_return_pct": f"{(close / initial - 1) * 100:.2f}", "fees": ledger["fees"],
              "valuation_as_of": ledger["as_of"], "benchmark_status": "not_in_p1",
              "feedback_status": "valuation_receipt_only"}
    return {"report_id": document(report)[1], **report}


def publish_simulation(db, index, digest, source_card, packet, performance):
    card = dict(source_card)
    card_id = card.pop("card_id", None)
    contract.require(card_id == document(card)[1] == packet["card_id"]
                     and card["publisher"] == "01" and card["purpose"] == "synthetic_only"
                     and card["instrument_id"] == packet["instrument_id"], "CARD_BINDING_MISMATCH")
    contract.require(simulate_report(index, digest, packet) == performance, "REPORT_BINDING_MISMATCH")
    config = contract.get(index, packet["config_id"])
    contract.require(config["status"] == "effective" and config["account_id"] == packet["account_id"]
                     and contract.time(config["effective_at"]) <= contract.time(card["decision_at"]),
                     "HISTORICAL_BINDING_MISMATCH")
    run = {"account_id": packet["account_id"], "config_id": packet["config_id"],
           "ledger_id": packet["ledger_id"], "report_id": performance["report_id"], "card_id": card_id,
           "started_at": card["decision_at"], "manifest_sha256": digest, "scope": "synthetic_only"}
    run_id = document(run)[1]
    db.execute("CREATE TABLE IF NOT EXISTS items (id TEXT PRIMARY KEY, kind TEXT, body TEXT, digest TEXT)")
    db.execute("BEGIN IMMEDIATE")
    with db:
        put(db, "config", run["config_id"], config)
        put(db, "card", card_id, source_card)
        put(db, "ledger", run["ledger_id"], packet)
        put(db, "report", run["report_id"], performance)
        put(db, "run", run_id, run)
    return {"status": "PUBLISHED", "run_id": run_id}


def history(db, run_id):
    run = get(db, "run", run_id)
    if "card_id" in run:
        contract.require(document(run)[1] == run_id, "RUN_BINDING_MISMATCH")
    config = get(db, "config", run["config_id"])
    ledger = get(db, "ledger", run["ledger_id"])
    performance = get(db, "report", run["report_id"])
    contract.require(performance["ledger_id"] == run["ledger_id"]
                     and config["account_id"] == ledger["account_id"] == run["account_id"],
                     "HISTORICAL_BINDING_MISMATCH")
    corrections = []
    for (key,) in db.execute("SELECT id FROM items WHERE kind = 'ledger' ORDER BY id"):
        item = get(db, "ledger", key)
        if item.get("supersedes") == run["ledger_id"]:
            corrections.append({"ledger_id": key, **item})
    result = {"run_id": run_id, **run, "config": config, "original_ledger": ledger,
              "performance": performance, "corrections": corrections}
    if "card_id" in run:
        result["opportunity"] = get(db, "card", run["card_id"])
    return result


def feedback_receipt(db, index, digest, run_id, consumer, as_of, *, receive):
    run = history(db, run_id)
    ledger, performance, card = (run["original_ledger"], run["performance"], run.get("opportunity"))
    contract.require(run["scope"] == "synthetic_only" and run["manifest_sha256"] == digest
                     and card is not None and ledger["card_id"] == run["card_id"] == card["card_id"]
                     and document({key: value for key, value in card.items() if key != "card_id"})[1] == card["card_id"],
                     "P1_FEEDBACK_CARD_BINDING_MISMATCH")
    contract.require(simulate_report(index, digest, ledger) == performance, "REPORT_BINDING_MISMATCH")
    available_at = contract.get(index, "REPORT-01")["feedback_available_at"]
    published = contract.time(available_at)
    cutoff = contract.time(as_of)
    contract.require(cutoff.tzinfo is not None, "P1_FEEDBACK_CUTOFF_TIMEZONE_REQUIRED")
    contract.require(contract.time(performance["valuation_as_of"]) <= published, "P1_FEEDBACK_CLOCK_MISMATCH")
    binding = {
        "scope": "synthetic_only",
        "publisher": "04",
        "consumer": consumer,
        "run_id": run_id,
        "card_id": card["card_id"],
        "target_id": performance["target_id"],
        "ledger_id": performance["ledger_id"],
        "report_id": performance["report_id"],
        "available_at": available_at,
        "valuation_as_of": performance["valuation_as_of"],
        "closing_nav": performance["closing_nav"],
        "net_return_pct": performance["net_return_pct"],
    }
    receipt_id = document(binding)[1]
    key = db.execute("SELECT id FROM items WHERE id = ?", (receipt_id,)).fetchone()
    past = get(db, "feedback_receipt", receipt_id) if key else None
    if past is not None:
        contract.require(past == {**binding, "receipt_id": receipt_id, "received_at": past["received_at"]}
                         and published <= contract.time(past["received_at"]), "P1_FEEDBACK_RECEIPT_MISMATCH")
    if receive:
        contract.require(published <= cutoff, "P1_FEEDBACK_NOT_YET_AVAILABLE")
        received_at = cutoff.astimezone(published.tzinfo).isoformat().replace("+00:00", "Z")
        receipt = past or {**binding, "receipt_id": receipt_id, "received_at": received_at}
        contract.require(contract.time(receipt["received_at"]) <= cutoff, "P1_FEEDBACK_RECEIPT_IN_FUTURE")
        put(db, "feedback_receipt", receipt_id, receipt)
        past = receipt
    if past is None or cutoff < contract.time(past["received_at"]):
        return {"status": "NOT_VISIBLE", "consumer": consumer}
    return {"status": "RESEARCH_EVIDENCE_ACCEPTED", "receipt": past}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("report", "publish", "correct", "history", "report-from-03", "publish-from-03"):
        args = commands.add_parser(command)
        if command != "history":
            args.add_argument("--manifest-sha256", required=True)
        if command not in ("report", "report-from-03"):
            args.add_argument("--db", type=Path, required=True)
        if command in ("publish", "publish-from-03"):
            args.add_argument("--report", type=Path, required=True)
        if command in ("report-from-03", "publish-from-03"):
            args.add_argument("--ledger", type=Path, required=True)
        if command == "publish-from-03":
            args.add_argument("--card", type=Path, required=True)
        if command == "history":
            args.add_argument("--run-id", default="PORTAL-RUN-01")
    for command in ("receive-feedback", "read-feedback"):
        args = commands.add_parser(command)
        args.add_argument("--manifest-sha256", required=True)
        args.add_argument("--db", type=Path, required=True)
        args.add_argument("--run-id", required=True)
        args.add_argument("--consumer", choices=("01", "02"), required=True)
        args.add_argument("--as-of", required=True)
    args = parser.parse_args()
    if args.command == "report":
        result = report(load_pack(args.manifest_sha256), args.manifest_sha256)
    elif args.command == "report-from-03":
        result = simulate_report(load_pack(args.manifest_sha256), args.manifest_sha256, contract.read(args.ledger))
    elif args.command == "history":
        with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            result = history(db, args.run_id)
    elif args.command in ("receive-feedback", "read-feedback"):
        receive = args.command == "receive-feedback"
        mode = "rw" if receive else "ro"
        index = load_pack(args.manifest_sha256)
        with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=" + mode, uri=True)) as db, db:
            db.execute("BEGIN IMMEDIATE" if receive else "BEGIN")
            result = feedback_receipt(db, index, args.manifest_sha256, args.run_id, args.consumer,
                                      args.as_of, receive=receive)
    else:
        index = load_pack(args.manifest_sha256)
        if args.command == "correct":
            with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=rw", uri=True)) as db:
                result = correct(db, index)
        elif args.command == "publish-from-03":
            with closing(sqlite3.connect(args.db)) as db:
                result = publish_simulation(db, index, args.manifest_sha256, contract.read(args.card)["card"],
                                            contract.read(args.ledger), contract.read(args.report))
        else:
            with closing(sqlite3.connect(args.db)) as db:
                result = publish(db, index, args.manifest_sha256, contract.read(args.report))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
