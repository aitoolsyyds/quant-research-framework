"""Verify a caller-held 02 signer and the actual canonical 03 target receiver."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_open_target as adapter
from domains.user_config.managed_open_target import sources, managed_opening as opening, replay, engine
from domains.opportunities import current_intake
from domains.user_config import managed_close as native
from performance import document, instant

sys.path.insert(0, str(HERE.parent / "managed_current_increment_candidate"))
from verify_increment import OPEN, SECURITY, SESSION, setup


PARALLEL = HERE.parents[1]
REAL_TARGET = PARALLEL / "selection/candidates/Mom12m-202106.json"
REAL_RESEARCH = PARALLEL / "research/wave27/moderator_canonical_1602/CANONICAL_READBACK.json"
REAL_REJECTION = PARALLEL / "execution/wave21/moderator_20261208_1435/AMTX_02_rejection.json"
DECISION = "2026-12-07T14:29:00Z"
SIGN_AT = "2026-12-07T14:29:03Z"


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def write(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
    return path


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": pin(path)}


def reject(call, reason):
    try:
        call()
    except ValueError as error:
        assert str(error) == reason, str(error)
        return reason
    raise AssertionError("Expected rejection " + reason)


def actual_readback():
    original, research, refusal = (read(path) for path in (REAL_TARGET, REAL_RESEARCH, REAL_REJECTION))
    amtx = next(row for row in original["target"]["positions"] if row["security_id"] == "SHARADAR:198722")
    assert original["target_id"] == engine.hash_body(original["target"]) == research["original_02_target"]
    assert original["target"]["scope"] == "historical_research_only" and refusal["reason"] == "ANNOTATION_OR_UNQUALIFIED_CARD"
    actual = current_intake.reviewed_records()
    assert len(actual) == 4
    assert all(row["card"]["decision"] == "insufficient_evidence" and not row["card"]["execution_eligible"]
               for row in actual.values())
    probe = reject(lambda: sources.run_approval(opening.LOCAL_STATE, "0" * 64),
                   "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    with closing(current_intake.store.connect(ENGINE / "local/opportunities.sqlite3", "ro")) as db:
        counts = [{"scope": row[0], "stored_versions": row[1], "execution_eligible": row[2]} for row in db.execute(
            """SELECT scope, count(*), sum(json_extract(body, '$.card.execution_eligible') IS 1)
               FROM opportunity_version GROUP BY scope ORDER BY scope""")]
    return {"native_02_target": original["target_id"], "native_02_target_file": ref(REAL_TARGET),
            "scope": original["target"]["scope"], "native_02_selected": len(original["target"]["positions"]),
            "security": amtx, "target_decision_at": original["target"]["decision_at"],
            "actual_project_research_first_at": research["first_current_receipt"], "canonical_rejection": refusal,
            "canonical_native_01_current_replay_cards": len(actual), "native_01_executable_cards": 0,
            "canonical_01_store_readback": counts, "canonical_03_registry_run_count": len(native.registry()["runs"]),
            "canonical_current_run_probe": probe}


def pin_roles(root, active, run, keys):
    registry = read(active)
    roles = {role: {"producer_id": name, "public_key": keys[role].public_key().public_bytes_raw().hex()}
             for role, name in ((sources.TARGET, "fixture-02"), (sources.MARKET, "fixture-05"))}
    roles[sources.TARGET]["selection_reviewer"] = {
        "reviewer_id": "fixture-independent-selection-review",
        "public_key": keys[adapter.REVIEW_ROLE].public_key().public_bytes_raw().hex(),
    }
    license = write(root / "private-05-license.json", {
        "schema": sources.LICENSE_SCHEMA, "scope": sources.CONTROL, "mode": replay.MODE,
        "producer_id": "fixture-05", "source_id": "fixture-source", "price_use": "raw_open_execution",
        "quantity_basis": "verified_open_executable", "asset_class": "common_stock", "currency": "USD",
        "valid_from": "2026-12-07T00:00:00Z", "valid_until": "2026-12-08T00:00:00Z",
        "securities": [SECURITY],
    })
    roles[sources.MARKET] |= {"source_id": "fixture-source", "license": ref(license)}
    publishers = write(root / "private-publishers.json", {
        "schema": sources.PUBLISHERS_SCHEMA, "scope": sources.CONTROL, "run_id": run,
        "authorized_at": "2026-12-04T21:00:02Z", "publishers": roles})
    grant = registry["runs"][run]
    del grant["increment_catalog"]
    grant["open_input_publishers"] = ref(publishers)
    return write(root / "authorized-isolated-registry.json", registry)


def packages(root, target_seed, reviewer, run, *, variant="approved"):
    case = root / variant
    case.mkdir()
    seeded = read(target_seed)
    instrument = "fixture-instrument-198508"
    cardinality = 1
    received = "2026-12-07T14:00:01Z"
    snapshot = {"schema": adapter.PIT_SCHEMA, "publisher": "05", "scope": sources.CONTROL, "run_id": run,
                "session_date": SESSION, "as_of": "2026-12-07T13:55:00Z", "available_at": "2026-12-07T14:00:00Z",
                "project_received_at": received, "members": {SECURITY: {"security_id": SECURITY,
                    "listing_mic": "XNAS", "security_class": "common_stock", "currency": "USD", "eligible": True,
                    "instrument_id": instrument, "source_record_id": "fixture-membership", "available_at": received,
                    "effective_from": "2026-12-01T00:00:00Z", "effective_until":
                    "2026-12-07T14:29:30Z" if variant == "member_ends_before_open" else "2027-01-01T00:00:00Z",
                    "project_received_at": "2026-12-07T14:29:01Z" if variant == "late_pit" else received}}}
    snapshot["snapshot_id"] = engine.hash_body(snapshot)
    member_ref = ref(write(case / "pit-membership.json", snapshot))
    batch = {"schema": adapter.BATCH_SCHEMA, "publisher": "02", "scope": sources.CONTROL, "run_id": run,
             "session_date": SESSION, "batch_id": "02-fixture-20261207-v1", "policy_id": seeded["policy_id"],
             "policy_sha256": "1" * 64 if variant == "bad_policy" else seeded["policy_sha256"],
             "universe_snapshot_id": snapshot["snapshot_id"], "signal_available_at": "2026-12-07T14:25:00Z",
             "project_received_at": "2026-12-07T14:25:01Z", "decision_at": DECISION,
             "complete_batch": variant != "incomplete", "batch_status": "COMPLETE_NONEMPTY",
             "selected_count": 1, "valid_score_count": 1, "eligible_denominator": cardinality,
             "strategy_id": seeded["strategy_id"], "expected_ledger_id": seeded["expected_ledger_id"],
             "expected_event_upper_seq": seeded["expected_event_upper_seq"]}
    card_timestamp = "2026-12-07T14:29:01Z" if variant == "late_01" else "2026-12-07T14:26:02Z"
    card = {"schema": adapter.JUDGMENT_SCHEMA, "publisher": "01", "scope": sources.CONTROL,
            "purpose": "annotation_only" if variant == "annotation" else adapter.OPEN_DECISION_PURPOSE,
            "decision": "candidate", "execution_eligible": True, "order_authorization": False,
            "run_id": run, "path": "value", "strategy_id": seeded["strategy_id"], "security_id": SECURITY,
            "listing_mic": "XNAS", "instrument_id": instrument, "series_id": "private-live-01",
            "decision_at": "2026-12-07T14:26:00Z", "available_at": "2026-12-07T14:26:01Z",
            "project_received_at": card_timestamp, "effective_at": "2026-12-07T14:26:01Z",
            "valid_until": "2026-12-07T14:40:00Z", "buy_price_cap": seeded["price_limits"][SECURITY]["buy_cap"],
            "sell_price_floor": None, "version": 1, "supersedes_card_id": None}
    card["card_id"] = engine.hash_body(card)
    event = {"card_id": card["card_id"], "version": card["version"],
             "supersedes_card_id": None, "state": "candidate", "effective_at": card["effective_at"],
             "available_at": card["available_at"], "project_received_at": card["project_received_at"]}
    journal = {"publisher": "01", "scope": sources.CONTROL, "run_id": run, "purpose": adapter.OPEN_DECISION_PURPOSE,
               "session_date": SESSION, "complete_through": "2026-12-07T14:29:01Z", "events": [event],
               **{key: card[key] for key in ("series_id", "security_id", "strategy_id", "path")}}
    if variant in {"withdrawn", "withdrawn_before_review"}:
        superseded_at = "2026-12-07T14:29:01Z" if variant == "withdrawn_before_review" else "2026-12-07T14:27:01Z"
        journal["events"].append(event | {"card_id": "2" * 64, "version": 2, "supersedes_card_id": card["card_id"],
                                         "state": "withdrawn", "effective_at": superseded_at,
                                         "available_at": superseded_at, "project_received_at": superseded_at})
    past = ref(write(case / "01-judgment-receipts.json", {
        "schema": "01.current_managed_open_decisions.v1", "publisher": "01", "scope": sources.CONTROL,
        "run_id": run, "session_date": SESSION, "cards": {SECURITY: {"card": ref(write(case / "01-card.json", card)),
                                                             "journal": ref(write(case / "01-journal.json", journal))}},
    }))
    native_body = {key: value for key, value in seeded.items() if key not in {"schema", "weights"}}
    native_body.update({"schema_version": adapter.NATIVE_TARGET_SCHEMA, "target_kind": "PORTFOLIO_WEIGHTS",
                        "positions": [{"security_id": SECURITY, "rank": 1,
                                       "target_weight": seeded["weights"][SECURITY]}],
                        "batch_id": batch["batch_id"], "universe_snapshot_id": snapshot["snapshot_id"]})
    native_id = engine.hash_body(native_body)
    original = {"status": "TARGET", "target_id": native_id, "target": native_body}
    if variant == "legal_empty":
        batch.update(batch_status="COMPLETE_EMPTY", selected_count=0, valid_score_count=0)
        original, native_id = {"status": "NO_TARGET", "reason": "COMPLETE_EMPTY", "batch_id": batch["batch_id"]}, None
    if variant == "real_but_historical":
        shutil.copyfile(REAL_TARGET, case / "real-mom12m-target.json")
        original = read(case / "real-mom12m-target.json")
        native_id = original["target_id"]
    proof = {"schema": adapter.ACCEPTANCE_SCHEMA, "status": "INDEPENDENTLY_ACCEPTED", "scope": sources.CONTROL,
             "run_id": run, "session_date": SESSION, "policy_id": seeded["policy_id"],
             "policy_sha256": seeded["policy_sha256"], "reviewed_at": "2026-12-07T14:29:01Z", "batch_id": batch["batch_id"],
             "original_target_id": native_id, "original_target": ref(write(case / "02-native-target.json", original)),
             "batch_receipt": ref(write(case / "02-batch-receipt.json", batch)),
             "pit_membership": member_ref, "judgments": past}
    if variant == "missing":
        del proof["batch_receipt"]
    reviewer_id = "fixture-independent-selection-review"
    raw, _ = document([adapter.REVIEW_ROLE, reviewer_id, proof])
    signed = {"reviewer_id": reviewer_id, "payload": proof, "signature": reviewer.sign(raw.encode()).hex()}
    return signed


def verify(root):
    protected = [Path(sources.__file__), Path(opening.__file__), native.REGISTRY, REAL_TARGET, REAL_REJECTION,
                 REAL_RESEARCH, ENGINE / "local/opportunities.sqlite3", ENGINE / "local/policies.sqlite3"]
    unchanged = {str(path): pin(path) for path in protected}
    actual = actual_readback()
    state, previous, plan, run, _ = setup(root / "private", cap="100")
    keys = {role: Ed25519PrivateKey.generate() for role in (sources.TARGET, sources.MARKET, adapter.REVIEW_ROLE)}
    registry = pin_roles(state.parent, previous, run, keys)
    options = {"control_registry": registry, "control_sha": pin(registry)}
    clock = [instant("2026-12-04T21:00:03Z")]
    shared = replay.shared_store
    calls = []

    def store_clock(path):
        store = shared(path)
        store.clock = lambda: clock[0]
        return store

    def signer(body):
        calls.append(sha256(body).hexdigest())
        return keys[sources.TARGET].sign(body)

    def review(variant, key=None):
        return packages(state.parent, state.parent / "02-target.json", key or keys[adapter.REVIEW_ROLE], run,
                        variant=variant)

    def publish(proof, signing=signer):
        return adapter.publish(state, run, SESSION, proof, signing, **options)

    with patch.object(sources, "CONTROL_DIR", HERE), patch.object(opening, "CONTROL_DIR", HERE), \
            patch.object(replay, "now", lambda: clock[0]), patch.object(replay, "shared_store", store_clock):
        opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry, registry_sha256=pin(registry))
        clock[0] = instant(SIGN_AT)
        rejects = {variant: reject(lambda: publish(review(variant)), reason) for variant, reason in {
            "late_01": "02_OPEN_01_RECEIVED_AFTER_DECISION", "bad_policy": "02_OPEN_BATCH_MISSING_INCOMPLETE_OR_WRONG_VERSION",
            "incomplete": "02_OPEN_BATCH_MISSING_INCOMPLETE_OR_WRONG_VERSION", "missing": "02_OPEN_BATCH_MISSING",
            "withdrawn": "CARD_NOT_CURRENT_AT_DECISION", "annotation": "02_OPEN_01_USE_IDENTITY_OR_CARD_INVALID",
            "withdrawn_before_review": "CARD_NOT_CURRENT_AT_DECISION",
            "member_ends_before_open": "02_OPEN_PIT_MEMBER_WRONG_OR_LATE",
            "late_pit": "02_OPEN_PIT_MEMBER_WRONG_OR_LATE", "real_but_historical": "02_OPEN_ORIGINAL_TARGET_OR_VERSION_DRIFT",
        }.items()}
        wrong_review = review("wrong_reviewer", keys[sources.TARGET])
        rejects["invalid_reviewer"] = reject(lambda: publish(wrong_review), "02_OPEN_INDEPENDENT_REVIEW_SIGNATURE_INVALID")
        empty = publish(review("legal_empty"))
        assert empty["status"] == "NO_TARGET" and empty["reason"] == "COMPLETE_EMPTY" and "envelope" not in empty and not calls
        vetted = review("approved")
        rejects["wrong_02_signer"] = reject(lambda: publish(vetted, keys[sources.MARKET].sign), "OPEN_INPUT_SIGNATURE_INVALID")
        signed = publish(vetted)
        assert signed["status"] == "SIGNED_TARGET" and len(calls) == 1
        clock[0] = instant("2026-12-07T14:29:04Z")
        accepted = sources.register(state, run, SESSION, sources.TARGET, signed["envelope"], **options)
        assert accepted["status"] == "registered" and accepted["receipt"]["target_id"] == signed["target_id"]
        assert sources.register(state, run, SESSION, sources.TARGET, signed["envelope"], **options) == {
            "status": "replayed", "receipt": accepted["receipt"]}
        clock[0] = instant("2026-12-07T14:30:01Z")
        rejects["past_open"] = reject(lambda: publish(vetted), "02_OPEN_BATCH_OR_PUBLICATION_CLOCK")
        assert len(calls) == 1
    assert unchanged == {str(path): pin(path) for path in protected}
    return {"status": "PASS_ISOLATED_02_SIGNED_NATIVE_03_RECEIPT", "actual_authority_readback": actual,
            "private_signed_target_id": signed["target_id"], "private_native_03_target_receipt": accepted["receipt"],
            "legal_empty": empty, "verified_rejections": rejects, "unchanged_canonical_sha256": unchanged,
            "orders": 0, "production_writes": 0, "actual_signing_keys_created_or_saved": 0, "external_calls": 0}


if __name__ == "__main__":
    path = Path(mkdtemp(prefix="acceptance-", dir=HERE))
    print(write(path / "RESULT.json", verify(path)))
