"""Read and verify the P1 synthetic handoff pack. No business or broker calls."""
import argparse
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

VERSION = "1.0.0"
HERE = Path(__file__).resolve().parent
FILES = ("contract.schema.json", "fixture.json", "expected.json", "verify.py")


class Rejection(ValueError):
    pass


def require(condition, code):
    if not condition:
        raise Rejection(code)


def read(path):
    return json.loads(path.read_bytes())


def time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def decimal(value):
    return Decimal(value)


def get(index, key):
    return index[key]["data"]


def file_checksum(path):
    if not path.is_file():
        raise Rejection("CHECKSUM_MISSING")
    return sha256(path.read_bytes()).hexdigest()


def check_hashes(folder, manifest):
    require(manifest["version"] == VERSION, "VERSION_MISMATCH")
    require(set(manifest["sha256"]) == set(FILES), "CHECKSUM_MISSING")
    for name, digest in manifest["sha256"].items():
        require(file_checksum(folder / name) == digest, "CHECKSUM_MISMATCH")


def validate(fixture, validator):
    require(fixture.get("version") == VERSION, "VERSION_MISMATCH")
    if any(row.get("version") != VERSION for rows in fixture["records"].values() for row in rows):
        raise Rejection("VERSION_MISMATCH")
    require(validator.is_valid(fixture), "FIELD_INVALID")
    return index_records(fixture["records"])


def index_records(records):
    index = {}
    for rows in records.values():
        for row in rows:
            prior = index.setdefault(row["id"], row)
            require(prior == row, "ID_CONTENT_CONFLICT")
    return index


def evidence_at(rows, decision, usage):
    cutoff = time(decision)
    visible = []
    for row in rows:
        data = row["data"]
        require(time(data["published_at"]) <= time(data["available_at"]) <= time(data["ingested_at"]),
                "EVIDENCE_TIME_CONFLICT")
        if max(time(data[key]) for key in ("published_at", "available_at", "effective_at")) > cutoff:
            continue
        if usage == "replay" and time(data["ingested_at"]) > cutoff:
            continue
        visible.append(row)
    require(visible, "EVIDENCE_UNAVAILABLE")
    require(len({row["data"]["document_id"] for row in visible}) == 1, "EVIDENCE_ID_CONFLICT")
    return max(visible, key=lambda row: row["data"]["revision"])["id"]


def score_intake(index, batch_id, decision, instruments):
    require(batch_id in index, "MISSING_BATCH")
    batch = get(index, batch_id)
    cutoff = time(decision)
    require(time(batch["signal_available_at"]) <= cutoff, "SIGNAL_NOT_AVAILABLE")
    if batch["state"] == "complete_empty":
        require(not batch["rows"] and not batch["eligible_instrument_ids"] and batch["empty_reason"],
                "INCOMPLETE_BATCH")
        return "ACCEPTED_EMPTY"
    rows = batch["rows"]
    eligible = set(batch["eligible_instrument_ids"])
    require(rows and {r["instrument_id"] for r in rows} == eligible and len(rows) == len(eligible)
            and batch["empty_reason"] is None, "INCOMPLETE_BATCH")
    ranked, missing = [], []
    for row in rows:
        security = instruments.get(row["instrument_id"])
        require(security and security["symbol"] == row["symbol"]
                and time(security["symbol_from"]) <= cutoff
                and (security["symbol_until"] is None or cutoff < time(security["symbol_until"])),
                "SECURITY_ID_CONFLICT")
        require(time(row["signal_available_at"]) <= time(batch["signal_available_at"]),
                "SIGNAL_NOT_AVAILABLE")
        if row["score"] is None:
            require(row["missing_reason"], "INCOMPLETE_BATCH")
            missing.append(row["instrument_id"])
        else:
            require(row["missing_reason"] is None, "INCOMPLETE_BATCH")
            ranked.append((decimal(row["score"]), row["instrument_id"]))
    return {
        "ranked": [key for _, key in sorted(ranked, key=lambda item: (-item[0], item[1]))],
        "missing": sorted(missing),
        "ineligible": sorted(instruments.keys() - eligible),
    }


def check_target(target, index, session):
    judgment = index[target["judgment_id"]]
    card = judgment["data"]
    batch = get(index, target["score_batch_id"])
    relevant = ("instrument_id", "strategy_id", "currency", "buy_price_cap")
    require(judgment["version"] == target["judgment_version"]
            and card["decision"] == "candidate"
            and all(target[k] == card[k] for k in relevant), "JUDGMENT_BINDING_MISMATCH")
    decision = time(target["decision_at"])
    earliest = time(target["earliest_execution_at"])
    require(max(time(card["decision_at"]), time(batch["signal_available_at"]), decision) < earliest,
            "EXECUTION_TOO_EARLY")
    require(session["kind"] != "closed" and time(session["open_at"]) <= earliest < time(session["close_at"])
            and earliest < min(time(card["valid_until"]), time(target["valid_until"])),
            "EXECUTION_WINDOW_INVALID")


def fill_terms(event):
    return tuple(event[k] for k in ("at", "qty", "price", "fee"))


def unique_fills(events):
    fills = {}
    for event in events:
        if event["type"] == "fill":
            require({"fill_id", "qty", "price", "fee"} <= event.keys(), "FIELD_INVALID")
            terms = fill_terms(event)
            require(fills.setdefault(event["fill_id"], terms) == terms, "FILL_CONTENT_CONFLICT")
    return fills.values()


def order_oracle(order, index, session):
    target = get(index, order["target_id"])
    check_target(target, index, session)
    quote = get(index, order["quote_id"])
    open_at = time(quote["observed_at"])
    require(quote["session_date"] == session["session_date"] and open_at == time(session["open_at"])
            and time(target["earliest_execution_at"]) <= open_at
            and quote["instrument_id"] == target["instrument_id"], "QUOTE_BINDING_MISMATCH")
    position = get(index, target["position_id"])
    require(position["account_id"] == target["account_id"]
            and position["instrument_id"] == target["instrument_id"], "POSITION_BINDING_MISMATCH")
    config = get(index, order["account_risk_id"])
    require(config["status"] == "effective" and config["account_id"] == target["account_id"]
            and time(config["effective_at"]) <= open_at
            and order["configured_risk_id"] == target["config_id"], "CONFIG_BINDING_MISMATCH")
    cash, shares, mark = map(decimal, (position["cash"], position["quantity"], quote["open_price"]))
    delta = decimal(target["target_qty"]) - shares
    events = order["events"]
    seq = [e["seq"] for e in events]
    require(seq == sorted(set(seq)), "EVENT_SEQUENCE_CONFLICT")
    types = {e["type"]: e["seq"] for e in events}
    fills = list(unique_fills(events))
    remaining = Decimal(0)
    if delta > 0 and mark > decimal(target["buy_price_cap"]):
        require(not fills, "FILL_WHILE_BLOCKED")
        status = "PRICE_OUT_OF_BOUNDS"
    elif "withdraw" in types and types["withdraw"] < types.get("send_claim", float("inf")):
        require(not fills, "FILL_WHILE_BLOCKED")
        status = "WITHDRAWN_BEFORE_SEND"
    elif order["configured_risk_id"] != order["account_risk_id"] and abs(delta) > decimal(config["max_order_qty"]):
        require(not fills, "FILL_WHILE_BLOCKED")
        status = "RISK_RECHECK_REJECT"
    else:
        require("send_claim" in types, "SEND_STATE_UNKNOWN")
        side = 1 if delta > 0 else -1
        filled_qty = sum((decimal(qty) for _, qty, _, _ in fills), Decimal(0))
        require(filled_qty <= min(abs(delta), decimal(quote["available_qty"])), "FILL_QTY_CONFLICT")
        for at, qty, price, fee in fills:
            require(time(at) == open_at and decimal(price) == mark and decimal(qty) > 0, "FILL_PRICE_TIME_CONFLICT")
            shares += side * decimal(qty)
            cash -= side * decimal(qty) * decimal(price) + decimal(fee)
        if "submit_unknown" in types and "cancel_confirmed" not in types:
            status, remaining = "QUERY_ORIGINAL", abs(delta) - filled_qty
        elif filled_qty == abs(delta):
            status = "FILLED"
        else:
            require("cancel_confirmed" in types and filled_qty, "ORDER_REMAINDER_UNPROVEN")
            status = "PARTIAL_REMAINDER_CANCELLED"
    return [status, f"{shares:.6f}", f"{cash:.2f}", f"{cash + shares * mark:.2f}", f"{remaining:.6f}"]


def historical_view(index, ledgers, partial_order, decision):
    run = get(index, "PORTAL-RUN-01")
    conf = get(index, run["config_id"])
    led = get(index, run["ledger_id"])
    report = get(index, run["report_id"])
    require(conf["status"] == "effective" and time(conf["effective_at"]) <= time(run["started_at"])
            and run["ledger_id"] == report["ledger_id"]
            and conf["account_id"] == led["account_id"] == run["account_id"],
            "HISTORICAL_BINDING_MISMATCH")
    nav = decimal(led["cash"]) + decimal(led["quantity"]) * decimal(led["mark_price"])
    require([led["quantity"], led["cash"], f"{nav:.2f}"] == partial_order[1:4]
            and decimal(report["nav"]) == nav, "LEDGER_RECONCILIATION_FAILED")
    start_cash = decimal(get(index, led["position_id"])["cash"])
    require(f"{(nav / start_cash - 1) * 100:.2f}" == report["net_return_pct"]
            and start_cash - nav == decimal(report["fee"]), "REPORT_RECONCILIATION_FAILED")
    cutoff = time(report["feedback_available_at"])
    return {
        "config_id": run["config_id"], "ledger_id": run["ledger_id"], "nav": f"{nav:.2f}",
        "corrections": [row["id"] for row in ledgers if row["data"]["supersedes"] == run["ledger_id"]],
        "feedback_visible_before": cutoff <= time(decision),
        "feedback_visible_at_release": cutoff <= time("2026-12-08T15:00:00Z"),
    }


def outcome(fn):
    try:
        fn()
    except Rejection as exc:
        return str(exc)
    raise AssertionError("Negative control unexpectedly accepted")


def equal(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: {actual!r} != {expected!r}")


def verify(folder):
    manifest = read(folder / "manifest.json")
    check_hashes(folder, manifest)
    schema, fixture, expected = (read(folder / name) for name in FILES[:3])
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    index = validate(fixture, validator)
    records = fixture["records"]
    decision = get(index, "CARD-01")["decision_at"]
    instruments = {row["id"]: row["data"] for row in records["instrument"]}
    session = get(index, "OPEN-SESSION")
    views = [evidence_at(records["evidence"], x["cutoff"], x["usage"]) for x in expected["evidence"]]
    equal(views, [x["id"] for x in expected["evidence"]], "evidence versions")
    equal(get(index, "CARD-01")["evidence_ids"], views[:1], "judgment evidence")
    scores = score_intake(index, "SCORES-A", decision, instruments)
    scores["empty"] = score_intake(index, "SCORES-EMPTY", decision, instruments)
    scores["missing_batch"] = outcome(lambda: score_intake(index, "MISSING", decision, instruments))
    equal(scores, expected["scores"], "score intake")
    orders = {row["id"]: order_oracle(row["data"], index, session) for row in records["order_case"]}
    equal(orders, expected["orders"], "order cases")
    view = historical_view(index, records["ledger"], orders["PARTIAL_BUY"], decision)
    equal(view, expected["historical_view"], "history")

    def invalid_field(group, key, value, row=None):
        bad = deepcopy(fixture)
        data = bad["records"][group][0]["data"]
        if row is not None:
            data = data["rows"][row]
        data[key] = value
        validate(bad, validator)

    old = {**fixture, "version": "0.9.0"}
    bad_id = deepcopy(fixture)
    duplicate = deepcopy(records["instrument"][0])
    duplicate["data"]["symbol"] = "CONFLICT"
    bad_id["records"]["instrument"].append(duplicate)
    events = deepcopy(get(index, "DUPLICATE_SELL_FILL")["events"])
    events[-1]["qty"] = "3.000000"
    no_hash, bad_hash = deepcopy(manifest), deepcopy(manifest)
    del no_hash["sha256"]["fixture.json"]
    bad_hash["sha256"]["fixture.json"] = "0" * 64
    future = {**get(index, "TARGET-01"), "earliest_execution_at": decision}
    controls = {
        "unknown_field": lambda: invalid_field("score_batch", "forward_return", "1.00", 0),
        "bad_score": lambda: invalid_field("score_batch", "score", "NaN", 0),
        "unversioned_time": lambda: invalid_field("target", "decision_at", "2026-12-07T21:06:00"),
        "old_version": lambda: validate(old, validator),
        "missing_batch": lambda: score_intake(index, "MISSING", decision, instruments),
        "future_score": lambda: score_intake(index, "SCORES-A", "2026-12-07T21:05:00Z", instruments),
        "same_timestamp_execution": lambda: check_target(future, index, session),
        "same_id_conflict": lambda: validate(bad_id, validator),
        "same_fill_conflict": lambda: unique_fills(events),
        "missing_checksum": lambda: check_hashes(folder, no_hash),
        "tampered_content": lambda: check_hashes(folder, bad_hash),
    }
    refusals = {name: outcome(fn) for name, fn in controls.items()}
    equal(refusals, expected["negative"], "rejection codes")
    return {
        "scope": "synthetic_contract_reference_only", "version": VERSION,
        "manifest_sha256": file_checksum(folder / "manifest.json"),
        "records": len(index), "record_types": len(records), "verified_files": len(FILES),
        "evidence_versions": views, "score_intake": scores, "orders": orders,
        "historical_view": view, "rejections": refusals,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, default=HERE)
    args = parser.parse_args()
    print(json.dumps(verify(args.pack), ensure_ascii=False, indent=2))
