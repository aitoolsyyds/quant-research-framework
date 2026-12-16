"""Receive role-authenticated 02 targets and 05 executable opening evidence separately."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from . import managed_close as native, managed_opening, replay
from performance import document, instant, timestamp


CONTROL_DIR = replay.PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/portal/managed_open_source_candidate"


PUBLISHERS_SCHEMA = "03.managed_open_publishers.v1"
LICENSE_SCHEMA = "05.managed_executable_open_license.v1"
TARGET_SCHEMA = "V1.2.02.managed_open_weights.v1"
MARKET_SCHEMA = "03.managed_open_market.v1"
RECEIPT_SCHEMA = "03.managed_open_input_receipt.v1"
TARGET = "02_target"
MARKET = "05_market"
CONTROL = "isolated_synthetic_test_only"
CURRENT = "approved_current_paper_inputs"
KINDS = {TARGET: "03_managed_open_target_intake", MARKET: "03_managed_open_market_intake"}
engine = native.engine
require = replay.require


def ref_document(ref, scope):
    path = replay.PROJECT / ref["path"]
    require(scope != CONTROL or path.is_relative_to(CONTROL_DIR), "OPEN_INPUT_CONTROL_SOURCE_PATH")
    return managed_opening.pinned_json(path, ref["sha256"])


def run_approval(state, run, *, control_registry=None, control_sha=None):
    require(state.is_absolute() and state.resolve() == state and state.is_dir() and native.DIGEST.fullmatch(run),
            "OPEN_INPUT_STATE_OR_RUN_INVALID")
    if control_registry is None:
        require(state == managed_opening.LOCAL_STATE and native.REGISTRY == managed_opening.CANONICAL_REGISTRY,
                "OPEN_INPUT_CANONICAL_RUN_AND_PATH_REQUIRED")
        registry, source_scope = native.registry(), native.CURRENT
    else:
        require(state.is_relative_to(CONTROL_DIR) and control_registry.is_relative_to(CONTROL_DIR),
                "OPEN_INPUT_CONTROL_ONLY_PRIVATE_STATE")
        registry = managed_opening.pinned_json(control_registry, control_sha)
        require(registry["schema"] == managed_opening.REGISTRY_SCHEMA and registry["scope"] == CONTROL and
                registry["calendar"] == native.registry()["calendar"], "OPEN_INPUT_INVALID_CONTROL_AUTHORITY")
        source_scope = native.CONTROL
    approval = registry["runs"].get(run)
    require(approval and approval["source_scope"] == source_scope, "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    return publisher_authority(registry["calendar"], approval, run)


def publisher_authority(origin, approval, run):
    source_scope = approval["source_scope"]
    require(source_scope in {native.CURRENT, native.CONTROL}, "OPEN_INPUT_INVALID_RUN_SCOPE")
    scope = CURRENT if source_scope == native.CURRENT else CONTROL
    publishers_ref = approval.get("open_input_publishers")
    require(publishers_ref, "OPEN_INPUT_NO_APPROVED_PUBLISHERS")
    publishers = ref_document(publishers_ref, scope)
    require(publishers["schema"] == PUBLISHERS_SCHEMA and publishers["scope"] == scope and
            publishers["run_id"] == run and set(publishers["publishers"]) == set(KINDS),
            "OPEN_INPUT_PUBLISHER_AUTHORITY_SCOPE")
    target = publishers["publishers"][TARGET]
    market = publishers["publishers"][MARKET]
    require(target["public_key"] != market["public_key"] and target["producer_id"] != market["producer_id"],
            "OPEN_INPUT_DISTINCT_APPROVED_PUBLISHERS_REQUIRED")
    license_ref = market.get("license")
    require(license_ref, "OPEN_INPUT_NO_APPROVED_EXECUTABLE_OPEN_LICENSE")
    license = ref_document(license_ref, scope)
    require(license["schema"] == LICENSE_SCHEMA and license["scope"] == scope and license["mode"] == replay.MODE and
            license["producer_id"] == market["producer_id"] and license["source_id"] == market["source_id"] and
            license["price_use"] == "raw_open_execution" and license["quantity_basis"] == "verified_open_executable"
            and license["asset_class"] == "common_stock" and license["currency"] == "USD",
            "OPEN_INPUT_EXECUTABLE_OPEN_NOT_COVERED")
    return origin, approval, publishers, license


def session_times(origin, session):
    closes = native.sessions(origin, include_previous=True)
    require(origin["calendar_rows"] == "cash_core_sessions" and session in list(closes)[1:],
            "OPEN_INPUT_NOT_XNYS_CORE_SESSION")
    rows = native.reference(origin["schedule"])["cash_core_sessions"]
    row, = (item for item in rows if item["date"] == session)
    open_at = timestamp(row["open_at"])
    require(open_at[:10] == session and instant(open_at) < instant(closes[session]), "OPEN_INPUT_INVALID_OPEN_CLOCK")
    return open_at, closes


def signed_payload(envelope, role, publishers):
    try:
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError as error:
        raise replay.Rejected("OPEN_INPUT_ED25519_UNAVAILABLE") from error

    require(set(envelope) == {"producer_id", "payload", "signature"}, "OPEN_INPUT_INVALID_SIGNED_ENVELOPE")
    producer = publishers["publishers"][role]
    require(envelope["producer_id"] == producer["producer_id"] and
            envelope["payload"]["publisher"] == ("02" if role == TARGET else "05"),
            "OPEN_INPUT_WRONG_PUBLISHER_ROLE")
    message, _ = document([role, envelope["producer_id"], envelope["payload"]])
    try:
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(producer["public_key"]))
        key.verify(bytes.fromhex(envelope["signature"]), message.encode())
    except (ValueError, InvalidSignature) as error:
        raise replay.Rejected("OPEN_INPUT_SIGNATURE_INVALID") from error
    return envelope["payload"]


def check_execution_window(approval, session, decision_at, open_at, close_at):
    window = approval.get("opening_execution_window")
    if window is not None:
        require((session, timestamp(decision_at), open_at, close_at) ==
                (window["session_date"], window["decision_at"], window["open_at"], window["close_at"]),
                "OPEN_INPUT_OUTSIDE_APPROVED_FIRST_WINDOW")


def target_clock(target, publishers, run, session, approval, open_at, close_at, received_at):
    check_execution_window(approval, session, target["decision_at"], open_at, close_at)
    require(target["schema"] == TARGET_SCHEMA and target["scope"] == publishers["scope"] and
            target["run_id"] == run and target["session_date"] == session and
            target["policy_id"] == approval["policy_id"] and target["policy_sha256"] == approval["policy_sha256"] and
            target["account_id"] == replay.ACCOUNT and target["asset_class"] == "common_stock" and
            target["currency"] == "USD" and "received_at" not in target, "OPEN_INPUT_TARGET_RUN_SCOPE_OR_POLICY")
    require(timestamp(target["earliest_execution_at"]) == open_at and
            instant(publishers["authorized_at"]) <= instant(target["decision_at"]) <= instant(received_at) <
            instant(open_at) < instant(target["expires_at"]) <= instant(close_at), "OPEN_INPUT_TARGET_AFTER_DEADLINE")
    require(native.DIGEST.fullmatch(target["expected_ledger_id"]) and
            type(target["expected_event_upper_seq"]) is int and target["expected_event_upper_seq"] >= 0 and
            all(engine.ID_PATTERN.fullmatch(key) and engine.decimal(value) > 0 for key, value in target["weights"].items()) and
            sum(engine.decimal(value) for value in target["weights"].values()) +
            engine.decimal(target["cash_weight"]) == 1, "OPEN_INPUT_TARGET_WEIGHT_OR_LEDGER_INVALID")
    return engine.hash_body(target)


def target_judgments(target, approval, publishers, securities, open_at, received_at):
    evidence = target.get("selection_evidence", {})
    receipt = evidence.get("native_01_receipt")
    if publishers["scope"] != CURRENT and not approval.get("open_01_evidence") and not receipt:
        return
    from domains.opportunities import managed_open_evidence

    authority = managed_open_evidence.evidence_authority(approval, publishers, target["run_id"])
    reviewed = evidence.get("judgment_reviewed_at")
    require(receipt and reviewed and instant(target["decision_at"]) <= instant(reviewed) <= instant(received_at),
            "OPEN_INPUT_01_SOURCE_RECEIPT_OR_REVIEW_TIME_REQUIRED")
    decisions = managed_open_evidence.received_decisions(
        authority, target["session_date"], target["decision_at"], reviewed, open_at, received_at, securities, receipt)
    require(evidence.get("judgment_card_ids") == {key: value["card"]["card_id"] for key, value in decisions.items()}
            and target["price_limits"].keys() == securities, "OPEN_INPUT_01_SELECTION_BINDING_MISMATCH")
    aliases = {"buy_cap": "buy_price_cap", "sell_floor": "sell_price_floor"}
    for security, decision in decisions.items():
        card, journal = decision["card"], decision["journal"]
        limits = target["price_limits"][security]
        needed = "buy_cap" if security in target["weights"] else "sell_floor"
        require(needed in limits and limits.keys() <= aliases.keys() and
                all(card[aliases[key]] is not None and engine.decimal(value) == engine.decimal(card[aliases[key]]) > 0
                    for key, value in limits.items()) and
                instant(target["expires_at"]) <= managed_open_evidence.selection.card_chain()(
                    journal, card, instant(reviewed)),
                "OPEN_INPUT_01_LIMIT_OR_EXPIRY_CHANGED")


def market_clock(market, publishers, license, target, target_receipt, open_at, received_at, securities):
    require(set(market) == {"schema", "publisher", "scope", "run_id", "target_id", "session_date", "currency",
                            "source_id", "source_record_id", "source_record_sha256", "price_use", "quantity_basis", "observed_at",
                            "source_available_at", "quotes"} and market["schema"] == MARKET_SCHEMA and
            market["scope"] == publishers["scope"] and market["run_id"] == target["run_id"] and
            market["target_id"] == target_receipt["target_id"] and market["session_date"] == target["session_date"]
            and market["source_id"] == license["source_id"] and bool(market["source_record_id"]) and
            native.DIGEST.fullmatch(market["source_record_sha256"]) and
            market["currency"] == "USD" and market["price_use"] == license["price_use"] and
            market["quantity_basis"] == license["quantity_basis"], "OPEN_INPUT_MARKET_SOURCE_OR_BASIS")
    require(timestamp(market["observed_at"]) == open_at and instant(license["valid_from"]) <=
            instant(target_receipt["received_at"]) < instant(open_at) <= instant(market["source_available_at"]) <=
            instant(received_at) < min(instant(target["expires_at"]), instant(license["valid_until"])),
            "OPEN_INPUT_MARKET_AFTER_DEADLINE_OR_NOT_YET_AVAILABLE")
    require(market["quotes"].keys() == securities and securities <= set(license["securities"]),
            "OPEN_INPUT_UNAPPROVED_OR_INCOMPLETE_SECURITIES")
    for item in market["quotes"].values():
        require(set(item) == {"raw_open", "executable_quantity"} and engine.decimal(item["raw_open"]) > 0,
                "OPEN_INPUT_INVALID_RAW_PRICE_OR_QUANTITY")
        engine.decimal(item["executable_quantity"])


def get(store, db, run, session, role):
    owner = f"{run}/{session}"
    rows = store.read_owner(db, KINDS[role], owner)
    require(len(rows) <= 1, "OPEN_INPUT_DUPLICATE_OWNER")
    if rows:
        body = {key: value for key, value in rows[0].items() if key != "receipt_id"}
        require(document(body)[1] == rows[0]["receipt_id"] and body["role"] == role and
                body["run_id"] == run and body["session_date"] == session and
                store.read_record(db, KINDS[role], rows[0]["receipt_id"]) == rows[0],
                "OPEN_INPUT_RECEIPT_BINDING")
        return rows[0]
    return None


def context_before_target(store, db, run, session, target, approval, closes):
    config, policy, chain, closed = native.context(store, db, run, approval["policy_id"], approval, closes)
    prior_day, prior_id = native.opening_binding(list(closes), session, approval["opening_baseline"], closed)
    previous = chain[-1]
    require(target["strategy_id"] == config["strategy_id"] and previous["as_of"] == closes[prior_day] and
            previous["ledger_id"] == prior_id == target["expected_ledger_id"] and
            previous["event_upper_seq"] == target["expected_event_upper_seq"], "OPEN_INPUT_STALE_OR_WRONG_BOOK")
    if previous["kind"] == "daily_close":
        available_at = previous["recorded_at"]
    else:
        accepted = store.read_record(db, managed_opening.KIND, run)
        require(accepted["opening_baseline"] == approval["opening_baseline"] and
                accepted["policy_sha256"] == approval["policy_sha256"], "OPEN_INPUT_OPENING_RECEIPT_MISMATCH")
        available_at = accepted["admitted_at"]
    require(instant(previous["as_of"]) <= instant(available_at) <= instant(target["decision_at"]),
            "OPEN_INPUT_BOOK_NOT_YET_VISIBLE")
    replay.effective(store, db, approval["policy_scope"], target["decision_at"], expected=policy)
    return set(previous["positions"]) | set(target["weights"]), policy


def receipt_for(run, session, role, target_id, envelope, received_at, registered_at, context, target_receipt_id=None):
    body = {"schema": RECEIPT_SCHEMA, "role": role, "run_id": run, "session_date": session,
            "target_id": target_id, "scope": context["scope"], "received_at": received_at,
            "registered_at": registered_at,
            "clock_basis": context["clock_basis"], "signed": envelope, "securities": sorted(context["securities"]),
            "publisher_authority_sha256": context["publisher_authority_sha256"],
            "target_receipt_id": target_receipt_id}
    return body | {"receipt_id": document(body)[1]}


def validate_registered_target(receipt, publishers, approval, run, session, open_at, close_at):
    target = signed_payload(receipt["signed"], TARGET, publishers)
    basis = "wall_clock_utc" if publishers["scope"] == CURRENT else "isolated_receiver_clock"
    require(receipt["schema"] == RECEIPT_SCHEMA and receipt["scope"] == publishers["scope"] and
            receipt["clock_basis"] == basis and instant(receipt["received_at"]) <=
            instant(receipt["registered_at"]) < instant(open_at) and
            receipt["publisher_authority_sha256"] == approval["open_input_publishers"]["sha256"] and
            receipt["target_id"] == target_clock(target, publishers, run, session, approval, open_at,
                                                 close_at, receipt["received_at"]),
            "OPEN_INPUT_SAVED_TARGET_DRIFT")
    target_judgments(target, approval, publishers, set(receipt["securities"]), open_at, receipt["received_at"])
    return target


def register(state, run, session, role, envelope, *, control_registry=None, control_sha=None):
    args = {"control_registry": control_registry, "control_sha": control_sha}
    authority = run_approval(state, run, **args)
    origin, approval, publishers, license = authority
    open_at, closes = session_times(origin, session)
    payload = signed_payload(envelope, role, publishers)
    store = replay.shared_store(state / "policies.sqlite3")
    require(publishers["scope"] != CURRENT or store.clock_basis == "wall_clock_utc",
            "OPEN_INPUT_CANONICAL_RECEIVER_CLOCK_REQUIRED")
    with replay.transaction(store) as db:
        require(run_approval(state, run, **args) == authority, "OPEN_INPUT_AUTHORITY_CHANGED")
        now = store.now()
        existing = get(store, db, run, session, role)
        if existing:
            require(existing["signed"] == envelope and instant(existing["registered_at"]) <= instant(now),
                    "OPEN_INPUT_VERSION_CONFLICT")
            if role == TARGET:
                validate_registered_target(existing, publishers, approval, run, session, open_at, closes[session])
            else:
                bound_pair(store, db, run, session, existing["target_id"], now, authority)
            return {"status": "replayed", "receipt": existing}
        target_receipt_id = None
        if role == TARGET:
            target_id = target_clock(payload, publishers, run, session, approval, open_at, closes[session], now)
            securities, policy = context_before_target(store, db, run, session, payload, approval, closes)
            target_judgments(payload, approval, publishers, securities, open_at, now)
            deadline = open_at
        else:
            previous = get(store, db, run, session, TARGET)
            require(previous is not None, "OPEN_INPUT_PREOPEN_TARGET_RECEIPT_REQUIRED")
            target = validate_registered_target(previous, publishers, approval, run, session, open_at, closes[session])
            target_receipt_id, target_id = previous["receipt_id"], previous["target_id"]
            securities, policy = context_before_target(store, db, run, session, target, approval, closes)
            require(securities == set(previous["securities"]), "OPEN_INPUT_TARGET_SECURITY_SET_DRIFT")
            market_clock(payload, publishers, license, target, previous, open_at, now, securities)
            deadline = min(target["expires_at"], license["valid_until"], key=instant)
        context = {"scope": publishers["scope"], "securities": securities,
                   "clock_basis": store.clock_basis if publishers["scope"] == CURRENT else "isolated_receiver_clock",
                   "publisher_authority_sha256": approval["open_input_publishers"]["sha256"]}
        registered_at = store.now()
        receipt = receipt_for(run, session, role, target_id, envelope, now, registered_at, context, target_receipt_id)
        store.put(db, KINDS[role], receipt["receipt_id"], f"{run}/{session}", receipt)
        checked_at = store.now()
        require(instant(now) <= instant(registered_at) <= instant(checked_at) < instant(deadline),
                "OPEN_INPUT_EXPIRED_BEFORE_COMMIT")
        replay.effective(store, db, approval["policy_scope"], checked_at, expected=policy)
    return {"status": "registered", "receipt": receipt}


def bound_pair(store, db, run, session, target_id, as_of, authority):
    """Read two independently registered sources, without invoking the chain reader."""
    origin, approval, publishers, license = authority
    open_at, closes = session_times(origin, session)
    target_receipt, market_receipt = (get(store, db, run, session, role) for role in (TARGET, MARKET))
    require(target_receipt is not None and instant(target_receipt["registered_at"]) <= instant(as_of),
            "OPEN_INPUT_PREOPEN_TARGET_NOT_VISIBLE")
    target = validate_registered_target(target_receipt, publishers, approval, run, session, open_at, closes[session])
    require(market_receipt is not None and instant(market_receipt["registered_at"]) <= instant(as_of),
            "OPEN_INPUT_MARKET_NOT_VISIBLE")
    market = signed_payload(market_receipt["signed"], MARKET, publishers)
    require(market_receipt["schema"] == RECEIPT_SCHEMA and market_receipt["scope"] == target_receipt["scope"] and
            market_receipt["clock_basis"] == target_receipt["clock_basis"] and
            instant(market_receipt["received_at"]) <= instant(market_receipt["registered_at"]) <
            min(instant(target["expires_at"]), instant(license["valid_until"])) and
            market_receipt["publisher_authority_sha256"] == approval["open_input_publishers"]["sha256"] and
            market_receipt["target_id"] == target_receipt["target_id"] == target_id and
            market_receipt["securities"] == target_receipt["securities"] and
            market_receipt["target_receipt_id"] == target_receipt["receipt_id"], "OPEN_INPUT_PAIR_RECEIPT_DRIFT")
    market_clock(market, publishers, license, target, target_receipt, open_at, market_receipt["received_at"],
                 set(target_receipt["securities"]))
    return {"target": target, "market": market | {"received_at": market_receipt["received_at"]},
            "target_received_at": target_receipt["received_at"], "target_registered_at": target_receipt["registered_at"],
            "market_received_at": market_receipt["received_at"], "market_registered_at": market_receipt["registered_at"],
            "target_receipt_id": target_receipt["receipt_id"], "market_receipt_id": market_receipt["receipt_id"],
            "target_sha256": document(target)[1], "market_sha256": document(market)[1], "scope": publishers["scope"],
            "publisher_authority_sha256": approval["open_input_publishers"]["sha256"],
            "target_producer_id": target_receipt["signed"]["producer_id"],
            "market_producer_id": market_receipt["signed"]["producer_id"], "market_source_id": market["source_id"],
            "market_source_record_sha256": market["source_record_sha256"],
            "market_license_sha256": publishers["publishers"][MARKET]["license"]["sha256"]}


def read_pair(state, run, session, target_id, as_of, **authority_args):
    authority = run_approval(state, run, **authority_args)
    require(instant(as_of) <= replay.now(), "OPEN_INPUT_QUERY_FUTURE")
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        return bound_pair(store, db, run, session, target_id, as_of, authority)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("probe", "register", "read"))
    parser.add_argument("--state", type=Path, default=managed_opening.LOCAL_STATE)
    parser.add_argument("--run", required=True)
    parser.add_argument("--session")
    parser.add_argument("--target")
    parser.add_argument("--as-of")
    parser.add_argument("--role", choices=(TARGET, MARKET))
    parser.add_argument("--envelope", type=Path, help="Signed input from the approved publisher.")
    args = parser.parse_args()
    try:
        if args.operation == "probe":
            _, _, publishers, license = run_approval(args.state, args.run)
            result = {"status": "approved_current_open_sources", "run": args.run,
                      "source_id": license["source_id"], "publisher_roles": sorted(publishers["publishers"])}
        elif args.operation == "register":
            require(args.session and args.role and args.envelope, "OPEN_INPUT_REGISTER_ARGUMENTS_REQUIRED")
            envelope = json.loads(args.envelope.read_bytes())
            result = register(args.state, args.run, args.session, args.role, envelope)
        else:
            require(args.session and args.target, "OPEN_INPUT_READ_ARGUMENTS_REQUIRED")
            result = read_pair(args.state, args.run, args.session, args.target, args.as_of or replay.now().isoformat())
    except (ValueError, TypeError, OSError, KeyError, ArithmeticError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}))
        return 2
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
