"""Turn an independently accepted native 02 selection into a signed 02 target."""

from pathlib import Path
import sys

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_open_sources as sources, managed_opening, replay
from performance import document, instant, timestamp

sys.path.insert(0, str(HERE.parents[1] / "selection"))
from judgment_target import latest_visible_card


REVIEW_ROLE = "02_native_target_independent_review"
ACCEPTANCE_SCHEMA = "02.managed_open_selection_review.v1"
NATIVE_TARGET_SCHEMA = "V1.2.02.current_stock_selection.v1"
BATCH_SCHEMA = "02.current_stock_selection_batch.v1"
JUDGMENT_SCHEMA = "01.current_managed_open_decision.v1"
PIT_SCHEMA = "05.current_stock_membership_as_of.v1"
OPEN_DECISION_PURPOSE = "managed_open_target_simulation_only"
require = replay.require
engine = sources.engine


def reference(ref, scope):
    path = replay.PROJECT / ref["path"]
    require(scope != sources.CONTROL or path.is_relative_to(HERE), "02_OPEN_CONTROL_PROOF_OUTSIDE_CANDIDATE")
    return managed_opening.pinned_json(path, ref["sha256"])


def acceptance(review, publishers):
    role = publishers["publishers"][sources.TARGET]
    verifier = role.get("selection_reviewer")
    require(verifier and set(review) == {"reviewer_id", "payload", "signature"} and
            review["reviewer_id"] == verifier["reviewer_id"] and
            verifier["reviewer_id"] not in {item["producer_id"] for item in publishers["publishers"].values()} and
            verifier["public_key"] not in {item["public_key"] for item in publishers["publishers"].values()},
            "02_OPEN_INDEPENDENT_REVIEWER_REQUIRED")
    message, _ = document([REVIEW_ROLE, review["reviewer_id"], review["payload"]])
    try:
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(verifier["public_key"]))
        key.verify(bytes.fromhex(review["signature"]), message.encode())
    except (ValueError, InvalidSignature) as error:
        raise replay.Rejected("02_OPEN_INDEPENDENT_REVIEW_SIGNATURE_INVALID") from error
    return review["payload"]


def bound_batch(proof, original, batch, approval, origin, publishers, run, session, now):
    opening, closes = sources.session_times(origin, session)
    require(proof["schema"] == ACCEPTANCE_SCHEMA and proof["status"] == "INDEPENDENTLY_ACCEPTED" and
            proof["scope"] == batch["scope"] == publishers["scope"] and proof["run_id"] == batch["run_id"] == run and
            proof["session_date"] == batch["session_date"] == session and
            batch["schema"] == BATCH_SCHEMA and batch["publisher"] == "02" and bool(batch["batch_id"]) and
            proof["policy_id"] == batch["policy_id"] == approval["policy_id"] and
            proof["policy_sha256"] == batch["policy_sha256"] == approval["policy_sha256"] and
            proof["batch_id"] == batch["batch_id"] and
            batch["complete_batch"] is True and type(batch["valid_score_count"]) is int and
            type(batch["eligible_denominator"]) is int and type(batch["selected_count"]) is int and
            0 <= batch["selected_count"] <= batch["valid_score_count"] <= batch["eligible_denominator"],
            "02_OPEN_BATCH_MISSING_INCOMPLETE_OR_WRONG_VERSION")
    require(instant(publishers["authorized_at"]) <= instant(batch["signal_available_at"]) <=
            instant(batch["project_received_at"]) <= instant(batch["decision_at"]) <=
            instant(proof["reviewed_at"]) <= instant(now) < instant(opening),
            "02_OPEN_BATCH_OR_PUBLICATION_CLOCK")
    if batch["valid_score_count"] == 0:
        require(batch["batch_status"] == "COMPLETE_EMPTY" and batch["selected_count"] == 0 and
                original == {"status": "NO_TARGET", "reason": "COMPLETE_EMPTY", "batch_id": batch["batch_id"]} and
                proof["original_target_id"] is None, "02_OPEN_EMPTY_BATCH_CONTRACT")
        return None, opening, closes
    require(batch["batch_status"] == "COMPLETE_NONEMPTY" and original["status"] == "TARGET",
            "02_OPEN_NONEMPTY_BATCH_REQUIRES_ORIGINAL_TARGET")
    target = original["target"]
    require(target["schema_version"] == NATIVE_TARGET_SCHEMA and target["publisher"] == "02" and
            target["scope"] == batch["scope"] and target["run_id"] == run and target["session_date"] == session and
            target["target_kind"] == "PORTFOLIO_WEIGHTS" and
            target["batch_id"] == batch["batch_id"] and target["universe_snapshot_id"] == batch["universe_snapshot_id"]
            and target["decision_at"] == batch["decision_at"] and
            target["policy_id"] == approval["policy_id"] and target["policy_sha256"] == approval["policy_sha256"]
            and all(target[key] == batch[key] for key in ("strategy_id", "expected_ledger_id", "expected_event_upper_seq"))
            and original["target_id"] == proof["original_target_id"] == engine.hash_body(target)
            and batch["selected_count"] == len(target["positions"]) > 0,
            "02_OPEN_ORIGINAL_TARGET_OR_VERSION_DRIFT")
    return target, opening, closes


def membership(proof, batch, scope, securities, opening):
    snapshot = reference(proof["pit_membership"], scope)
    at = instant(batch["decision_at"])
    snapshot_body = {key: value for key, value in snapshot.items() if key != "snapshot_id"}
    require(snapshot["schema"] == PIT_SCHEMA and snapshot["publisher"] == "05" and snapshot["scope"] == scope and
            snapshot["run_id"] == batch["run_id"] and snapshot["session_date"] == batch["session_date"] and
            engine.hash_body(snapshot_body) == snapshot["snapshot_id"] == batch["universe_snapshot_id"] and
            len(snapshot["members"]) == batch["eligible_denominator"] and
            instant(snapshot["as_of"]) <= instant(snapshot["available_at"]) <=
            instant(snapshot["project_received_at"]) <= at and securities <= snapshot["members"].keys(),
            "02_OPEN_PIT_MEMBERSHIP_NOT_VISIBLE_OR_INCOMPLETE")
    for key in securities:
        row = snapshot["members"][key]
        require(engine.ID_PATTERN.fullmatch(key) and row["security_id"] == key and
                row["listing_mic"] in {"XNAS", "XNYS"} and row["security_class"] == "common_stock" and
                row["currency"] == "USD" and row["eligible"] is True and bool(row["source_record_id"]) and
                instant(row["effective_from"]) <= at < instant(opening) < instant(row["effective_until"]) and
                instant(row["available_at"]) <= instant(row["project_received_at"]) <= at,
                "02_OPEN_PIT_MEMBER_WRONG_OR_LATE")
    return snapshot


def judgment(proof, batch, target, securities, membership_doc, approval):
    decisions = reference(proof["judgments"], batch["scope"])
    decision = instant(batch["decision_at"])
    expiry = instant(target["expires_at"])
    require(decisions["schema"] == "01.current_managed_open_decisions.v1" and decisions["publisher"] == "01" and
            decisions["scope"] == batch["scope"] and decisions["run_id"] == batch["run_id"] and
            decisions["session_date"] == batch["session_date"] and decisions["cards"].keys() == securities and
            target["price_limits"].keys() == securities, "02_OPEN_JUDGMENT_OR_PRICE_CONDITIONS_INCOMPLETE")
    aliases = {"buy_cap": "buy_price_cap", "sell_floor": "sell_price_floor"}
    target_securities = {item["security_id"] for item in target["positions"]}
    ids = {}
    for security, binding in decisions["cards"].items():
        card = reference(binding["card"], batch["scope"])
        journal = reference(binding["journal"], batch["scope"])
        body = {name: value for name, value in card.items() if name != "card_id"}
        require(card["schema"] == JUDGMENT_SCHEMA and card["publisher"] == "01" and card["scope"] == batch["scope"] and
                card["purpose"] == OPEN_DECISION_PURPOSE and card["decision"] == "candidate" and
                card["execution_eligible"] is True and card["order_authorization"] is False and
                card["run_id"] == batch["run_id"] and card["path"] == approval["policy_scope"] and
                card["strategy_id"] == target["strategy_id"] and card["security_id"] == security and
                card["listing_mic"] == membership_doc["members"][security]["listing_mic"] and
                card["instrument_id"] == membership_doc["members"][security]["instrument_id"] and
                card["card_id"] == engine.hash_body(body), "02_OPEN_01_USE_IDENTITY_OR_CARD_INVALID")
        require(instant(card["decision_at"]) <= instant(card["available_at"]) <=
                instant(card["project_received_at"]) <= decision and instant(card["effective_at"]) <= decision,
                "02_OPEN_01_RECEIVED_AFTER_DECISION")
        require(journal["publisher"] == "01" and journal["scope"] == batch["scope"] and
                journal["run_id"] == batch["run_id"] and journal["purpose"] == OPEN_DECISION_PURPOSE and
                journal["session_date"] == batch["session_date"], "02_OPEN_01_VERSION_JOURNAL_SCOPE")
        visible_at_decision = latest_visible_card(journal, card, decision)
        visible_at_review = latest_visible_card(journal, card, instant(proof["reviewed_at"]))
        require(expiry <= min(instant(card["valid_until"]), visible_at_decision, visible_at_review),
                "02_OPEN_TARGET_OUTLIVES_JUDGMENT")
        limits = target["price_limits"][security]
        needed = "buy_cap" if security in target_securities else "sell_floor"
        require(needed in limits and limits.keys() <= aliases.keys() and
                all(card[aliases[key]] is not None and engine.decimal(value) == engine.decimal(card[aliases[key]]) > 0
                    for key, value in limits.items()), "02_OPEN_PRICE_CONDITIONS_DIFFER_FROM_01")
        ids[security] = card["card_id"]
    return ids


def publish(state, run, session, reviewed_selection, signer, *, control_registry=None, control_sha=None):
    """Return an envelope accepted by canonical 03. The caller owns the signer and delivery."""
    options = {"control_registry": control_registry, "control_sha": control_sha}
    require(control_registry is None or state.is_relative_to(HERE), "02_OPEN_CONTROL_STATE_REQUIRED")
    authority = sources.run_approval(state, run, **options)
    origin, approval, publishers, _ = authority
    proof = acceptance(reviewed_selection, publishers)
    require(proof.get("original_target") and proof.get("batch_receipt"), "02_OPEN_BATCH_MISSING")
    original = reference(proof["original_target"], publishers["scope"])
    batch = reference(proof["batch_receipt"], publishers["scope"])
    store = replay.shared_store(state / "policies.sqlite3")
    require(publishers["scope"] != sources.CURRENT or store.clock_basis == "wall_clock_utc",
            "02_OPEN_ACTUAL_RECEIVER_CLOCK_REQUIRED")
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        target, opening, closes = bound_batch(proof, original, batch, approval, origin, publishers, run, session,
                                               store.now())
        if target is None:
            binding = {key: batch[key] for key in ("strategy_id", "expected_ledger_id",
                       "expected_event_upper_seq", "decision_at")} | {"weights": {}}
            _, policy = sources.context_before_target(store, db, run, session, binding, approval, closes)
            membership(proof, batch, publishers["scope"], set(), opening)
            replay.effective(store, db, approval["policy_scope"], store.now(), expected=policy)
            return {"status": "NO_TARGET", "reason": "COMPLETE_EMPTY", "run_id": run, "session_date": session,
                    "review_sha256": document(reviewed_selection)[1]}
        positions = target["positions"]
        weights = {row["security_id"]: row["target_weight"] for row in positions}
        require(len(positions) == len(weights) and bool(weights), "02_OPEN_DUPLICATE_OR_EMPTY_TARGET")
        payload = {"schema": sources.TARGET_SCHEMA, "publisher": "02", "scope": publishers["scope"],
                   **{key: target[key] for key in ("strategy_id", "account_id", "policy_id", "policy_sha256",
                      "currency", "asset_class", "expected_ledger_id", "expected_event_upper_seq", "decision_at",
                      "earliest_execution_at", "expires_at", "cash_weight", "price_limits", "fee_cap")},
                   "run_id": run, "session_date": session, "weights": weights}
        sources.target_clock(payload, publishers, run, session, approval, opening, closes[session], store.now())
        securities, policy = sources.context_before_target(store, db, run, session, payload, approval, closes)
        replay.effective(store, db, approval["policy_scope"], store.now(), expected=policy)
        require(engine.decimal(target["fee_cap"]) >= 0 and len(weights) <= policy["max_positions"] and
                (not policy["expires_at"] or instant(target["expires_at"]) <= instant(policy["expires_at"])),
                "02_OPEN_TARGET_EXCEEDS_EFFECTIVE_POLICY")
        snapshot = membership(proof, batch, publishers["scope"], securities, opening)
        cards = judgment(proof, batch, target, securities, snapshot, approval)
        payload["selection_evidence"] = {"original_target_id": original["target_id"],
            "original_target_sha256": proof["original_target"]["sha256"],
            "independent_review_sha256": document(reviewed_selection)[1],
            "judgment_reviewed_at": proof["reviewed_at"],
            "native_batch_sha256": proof["batch_receipt"]["sha256"], "pit_snapshot_id": snapshot["snapshot_id"],
            "pit_snapshot_sha256": proof["pit_membership"]["sha256"],
            "judgment_receipts_sha256": proof["judgments"]["sha256"], "judgment_card_ids": cards}
        producer = publishers["publishers"][sources.TARGET]["producer_id"]
        canonical, _ = document([sources.TARGET, producer, payload])
        envelope = {"producer_id": producer, "payload": payload, "signature": signer(canonical.encode()).hex()}
        sources.signed_payload(envelope, sources.TARGET, publishers)
        sources.target_clock(payload, publishers, run, session, approval, opening, closes[session], store.now())
        replay.effective(store, db, approval["policy_scope"], store.now(), expected=policy)
    return {"status": "SIGNED_TARGET", "target_id": engine.hash_body(payload), "envelope": envelope}
