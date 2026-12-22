"""Adapt a licensed original opening packet to a canonical signed 05 envelope."""

import argparse
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess

from ..user_config import managed_open_sources as sources, managed_opening, replay
from performance import document, instant, timestamp


CONTROL_DIR = replay.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/portal/managed_open_market_publisher_candidate"


FEED_SCHEMA = "05.managed_open_raw_feed_authority.v1"
SOURCE_ROLE = "05_market_source_receipt"
SOURCE_SCHEMA = "05.managed_open_source_receipt.v1"
PACKET_SCHEMA = "05.managed_open_original_events.v1"
EVENT_KIND = "official_opening_auction"
PRICE_UNIT = "USD_per_unadjusted_share"
QUANTITY_UNIT = "whole_common_shares"
engine = sources.engine
require = replay.require


def reference(ref, scope):
    path = replay.PROJECT / ref["path"]
    require(scope != sources.CONTROL or path.is_relative_to(CONTROL_DIR), "05_OPEN_CONTROL_SOURCE_OUTSIDE_CANDIDATE")
    return managed_opening.pinned_json(path, ref["sha256"])


def feed_authority(license_doc, publishers):
    grant_ref = license_doc.get("raw_open_feed")
    require(grant_ref, "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    scope = publishers["scope"]
    grant = reference(grant_ref, scope)
    require(grant["schema"] == FEED_SCHEMA and grant["scope"] == scope and grant["source_id"] == license_doc["source_id"]
            and grant["price_unit"] == PRICE_UNIT and grant["quantity_unit"] == QUANTITY_UNIT and
            grant["event_kind"] == EVENT_KIND and grant["quantity_basis"] == license_doc["quantity_basis"] and
            grant["feed_id"] and grant["capacity_method_id"] and
            grant["ingestor_id"] not in {entry["producer_id"] for entry in publishers["publishers"].values()} and
            grant["ingestor_public_key"] not in {entry["public_key"] for entry in publishers["publishers"].values()},
            "05_OPEN_FEED_AUTHORITY_WRONG_SCOPE_OR_UNITS")
    return grant


def licensed_source(source_receipt_ref, feed, publishers, run, session, target_id, open_at, now):
    require(source_receipt_ref is not None, "05_OPEN_SOURCE_BATCH_MISSING")
    signed = reference(source_receipt_ref, publishers["scope"])
    receiver = {"producer_id": feed["ingestor_id"], "public_key": feed["ingestor_public_key"]}
    proof = sources.signed_payload(signed, SOURCE_ROLE, {"publishers": {SOURCE_ROLE: receiver}})
    require(proof["schema"] == SOURCE_SCHEMA and proof["scope"] == publishers["scope"] and
            proof["run_id"] == run and proof["target_id"] == target_id and proof["session_date"] == session and
            proof["source_id"] == feed["source_id"] and proof["feed_id"] == feed["feed_id"] and
            proof["complete_batch"] is True and proof["packet_id"] and proof.get("raw_packet"),
            "05_OPEN_SOURCE_BATCH_INCOMPLETE_OR_UNBOUND")
    require(instant(open_at) <= instant(proof["known_status_through"]) <= instant(proof["received_at"]) <= instant(now),
            "05_OPEN_SOURCE_RECEIPT_CLOCK_INVALID")
    packet = reference(proof["raw_packet"], publishers["scope"])
    require(packet["schema"] == PACKET_SCHEMA and packet["scope"] == proof["scope"] and packet["source_id"] ==
            proof["source_id"] and packet["feed_id"] == proof["feed_id"] and packet["packet_id"] == proof["packet_id"] and
            packet["run_id"] == run and packet["target_id"] == target_id and packet["session_date"] == session and
            packet["price_unit"] == feed["price_unit"] and packet["quantity_unit"] == feed["quantity_unit"],
            "05_OPEN_PACKET_DATE_SCOPE_OR_UNITS")
    return signed, proof, packet


def opening_quotes(packet, proof, feed, securities, open_at):
    by_security = {row["security_id"]: row for row in packet["rows"]}
    require(type(packet["declared_rows"]) is int and packet["declared_rows"] == len(packet["rows"]) ==
            len(by_security) and by_security.keys() == securities and securities <= feed["instruments"].keys(),
            "05_OPEN_BATCH_MISSING_DUPLICATE_OR_WRONG_SECURITY")
    if not securities:
        return {}, open_at
    result, events, capacity_records = {}, set(), set()
    available = instant(open_at)
    for security, row in by_security.items():
        instrument = feed["instruments"][security]
        require(engine.ID_PATTERN.fullmatch(security) and row["vendor_instrument_id"] == instrument["instrument_id"] and
                row["listing_mic"] == row["venue_mic"] == instrument["listing_mic"] and
                row["listing_mic"] in {"XNAS", "XNYS"} and row["session_date"] == packet["session_date"] and
                row["price_unit"] == feed["price_unit"] and row["quantity_unit"] == feed["quantity_unit"],
                "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID")
        require(row["trade_event_id"] and row["trade_event_id"] not in events and
                row["event_kind"] == feed["event_kind"] and row["trade_condition"] == "official_opening_auction" and
                row["market_status_at_open"] == "open_for_execution" and row["halted_at_open"] is False and
                row["record_state"] == "original" and type(row["revision"]) is int and row["revision"] == 0 and
                row["corrects_event_id"] is None and row["cancel_or_correction_seen"] is False,
                "05_OPEN_TRADE_HALTED_REVISED_OR_UNQUALIFIED")
        require(timestamp(row["observed_at"]) == open_at and instant(open_at) <= instant(row["disseminated_at"]) <=
                instant(row["source_first_available_at"]) <= instant(proof["known_status_through"]) <=
                instant(proof["received_at"]), "05_OPEN_EVENT_NOT_ORIGINAL_OR_KNOWN_IN_TIME")
        price, matched = engine.decimal(row["raw_open"]), engine.decimal(row["auction_matched_shares"])
        capacity = row["capacity"]
        executable = engine.decimal(capacity["shares"])
        require(capacity["basis"] == feed["quantity_basis"] and capacity["method_id"] == feed["capacity_method_id"]
                and capacity["evidence_id"] and capacity["evidence_id"] not in capacity_records and
                capacity["trade_event_id"] == row["trade_event_id"] and capacity["run_id"] == packet["run_id"] and
                capacity["target_id"] == packet["target_id"] and capacity["quantity_unit"] == feed["quantity_unit"] and
                capacity["direction"] == "usable_on_either_side" and instant(row["source_first_available_at"]) <=
                instant(capacity["source_available_at"]) <= instant(proof["known_status_through"]) and
                price > 0 and matched == matched.to_integral_value() and matched > 0 and
                executable == executable.to_integral_value() and executable <= matched,
                "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED")
        available = max(available, instant(row["source_first_available_at"]), instant(capacity["source_available_at"]))
        events.add(row["trade_event_id"])
        capacity_records.add(capacity["evidence_id"])
        result[security] = {"raw_open": row["raw_open"], "executable_quantity": str(int(executable))}
    return result, timestamp(available.isoformat())


def publish(state, run, session, target_id, source_receipt_ref, signer, *, control_registry=None, control_sha=None):
    """Return a signed market envelope. The canonical receiver persists its own actual arrival."""
    require(control_registry is None or state.is_relative_to(CONTROL_DIR), "05_OPEN_CONTROL_STATE_REQUIRED")
    options = {"control_registry": control_registry, "control_sha": control_sha}
    authority = sources.run_approval(state, run, **options)
    origin, approval, publishers, license_doc = authority
    feed = feed_authority(license_doc, publishers)
    open_at, closes = sources.session_times(origin, session)
    store = replay.shared_store(state / "policies.sqlite3")
    require(publishers["scope"] != sources.CURRENT or store.clock_basis == "wall_clock_utc",
            "05_OPEN_ACTUAL_RECEIVER_CLOCK_REQUIRED")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        now = store.now()
        target_receipt = sources.get(store, db, run, session, sources.TARGET)
        require(target_receipt and target_receipt["target_id"] == target_id and
                instant(target_receipt["registered_at"]) <= instant(now), "05_OPEN_NATIVE_02_TARGET_RECEIPT_REQUIRED")
        target = sources.validate_registered_target(target_receipt, publishers, approval, run, session, open_at,
                                                     closes[session])
        securities, policy = sources.context_before_target(store, db, run, session, target, approval, closes)
        require(securities == set(target_receipt["securities"]), "05_OPEN_NATIVE_02_SECURITY_SET_DRIFT")
        require(instant(open_at) <= instant(now) < min(instant(target["expires_at"]), instant(license_doc["valid_until"])),
                "05_OPEN_PUBLICATION_OUTSIDE_EXECUTABLE_WINDOW")
        signed, proof, packet = licensed_source(source_receipt_ref, feed, publishers, run, session, target_id, open_at, now)
        quotes, available_at = opening_quotes(packet, proof, feed, securities, open_at)
        payload = {"schema": sources.MARKET_SCHEMA, "publisher": "05", "scope": publishers["scope"],
                   "run_id": run, "target_id": target_id, "session_date": session, "currency": "USD",
                   "source_id": feed["source_id"], "source_record_id": document(signed)[1],
                   "source_record_sha256": source_receipt_ref["sha256"], "price_use": license_doc["price_use"],
                   "quantity_basis": license_doc["quantity_basis"], "observed_at": open_at,
                   "source_available_at": available_at, "quotes": quotes}
        sources.market_clock(payload, publishers, license_doc, target, target_receipt, open_at, now, securities)
        replay.effective(store, db, approval["policy_scope"], now, expected=policy)
        producer = publishers["publishers"][sources.MARKET]["producer_id"]
        raw, _ = document([sources.MARKET, producer, payload])
        envelope = {"producer_id": producer, "payload": payload, "signature": signer(raw.encode()).hex()}
        sources.signed_payload(envelope, sources.MARKET, publishers)
        finished_at = store.now()
        require(instant(now) <= instant(finished_at), "05_OPEN_RECEIVER_CLOCK_REGRESSED")
        sources.market_clock(payload, publishers, license_doc, target, target_receipt, open_at, finished_at, securities)
        replay.effective(store, db, approval["policy_scope"], finished_at, expected=policy)
    require(sources.run_approval(state, run, **options) == authority, "05_OPEN_APPROVAL_CHANGED_DURING_PUBLICATION")
    return {"status": "SIGNED_MARKET", "target_receipt_id": target_receipt["receipt_id"],
            "signed_source_receipt_sha256": source_receipt_ref["sha256"],
            "original_packet_sha256": proof["raw_packet"]["sha256"], "envelope": envelope}


def command_signature(executable, arguments, message):
    require(executable.is_absolute() and executable.is_file() and os.access(executable, os.X_OK),
            "05_OPEN_SIGNER_EXECUTABLE_REQUIRED")
    try:
        result = subprocess.run([str(executable), *arguments], input=message, capture_output=True,
                                timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise replay.Rejected("05_OPEN_SIGNER_COMMAND_FAILED") from error
    require(result.returncode == 0, "05_OPEN_SIGNER_COMMAND_FAILED")
    require(re.fullmatch(rb"[0-9a-fA-F]{128}\n?", result.stdout), "05_OPEN_SIGNER_INVALID_OUTPUT")
    return bytes.fromhex(result.stdout.decode("ascii"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("probe", "publish"))
    parser.add_argument("--state", type=Path, default=managed_opening.LOCAL_STATE)
    parser.add_argument("--run", required=True)
    parser.add_argument("--session")
    parser.add_argument("--target")
    parser.add_argument("--source-receipt", type=Path, help="Signed receipt from the approved 05 source receiver.")
    parser.add_argument("--source-sha256", help="SHA-256 of that exact signed source receipt.")
    parser.add_argument("--signer", type=Path, help="Absolute executable path for the approved 05 Ed25519 signer.")
    parser.add_argument("--signer-arg", action="append", default=[], help="Repeat as --signer-arg=VALUE.")
    args = parser.parse_args(argv)
    try:
        if args.operation == "probe":
            _, _, publishers, license_doc = sources.run_approval(args.state, args.run)
            grant = feed_authority(license_doc, publishers)
            result = {"status": "approved_05_open_market_publisher", "source_id": grant["source_id"],
                      "feed_id": grant["feed_id"], "price_unit": grant["price_unit"],
                      "quantity_unit": grant["quantity_unit"]}
        else:
            require(args.session and args.target and args.source_receipt and args.source_sha256 and args.signer,
                    "05_OPEN_PUBLISH_ARGUMENTS_REQUIRED")
            reference = {"path": str(args.source_receipt.resolve()), "sha256": args.source_sha256}
            signer = lambda message: command_signature(args.signer, args.signer_arg, message)
            result = publish(args.state, args.run, args.session, args.target, reference, signer)
    except (ValueError, TypeError, OSError, KeyError, ArithmeticError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}))
        return 2
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
