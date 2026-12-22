"""Read the real 01 surface and send a genuine private P1 version through original 02."""

from hashlib import sha256
from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.opportunities import managed_open_evidence as handoff
from domains.opportunities.managed_open_evidence import sources, selection, managed_opening as opening, replay, engine
from domains.user_config import managed_close as native
from performance import document, instant

sys.path.insert(0, str(HERE.parent / "managed_current_increment_candidate"))
from verify_increment import SECURITY, setup

sys.path.insert(0, str(HERE.parent / "managed_open_target_publisher_candidate"))
from verify_publisher import pin_roles


SESSION = "2026-12-08"
OPEN = "2026-12-08T14:30:00Z"
DECISION = "2026-12-07T21:10:00Z"
REVIEW = "2026-12-07T21:12:00Z"
PROTECTED_POLICY = HERE.parents[1] / "research/current_common_stock_policy.json"
SOURCE_PROOF = HERE.parents[1] / "research/wave32/moderator_canonical/verification.json"


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def write(path, value):
    with path.open("x", encoding="utf8") as stream:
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
    raise AssertionError("expected " + reason)


def native_rows():
    original = {item["card"]["decision_at"]: item["card"] for item in handoff.opportunity.intake_synthetic()
                if item["card"]["path"] == "value"}
    initial, withdrawal = (original[time] for time in ("2026-12-07T21:06:00Z", "2026-12-07T21:15:00Z"))
    return [{"native_card_id": initial["card_id"], "version": 1, "prior_native_card_id": None,
             "effective_at": initial["decision_at"], "available_at": initial["decision_at"],
             "project_received_at": "2026-12-07T21:06:01Z"},
            {"native_card_id": withdrawal["card_id"], "version": 2, "prior_native_card_id": initial["card_id"],
             "effective_at": withdrawal["decision_at"], "available_at": withdrawal["decision_at"],
             "project_received_at": "2026-12-07T21:15:01Z"}]


def receive_01(root, name, run, key, rows, complete, attested):
    proof = {"schema": handoff.RECEIPT, "publisher": "01", "scope": sources.CONTROL, "run_id": run,
             "purpose": selection.OPEN_DECISION_PURPOSE, "session_date": SESSION, "complete": True,
             "complete_through": complete, "attested_at": attested, "versions": {SECURITY: rows}}
    producer = "01-private-native-receipt"
    raw, _ = document([handoff.ROLE, producer, proof])
    return ref(write(root / f"received-{name}.json", {
        "producer_id": producer, "payload": proof, "signature": key.sign(raw.encode()).hex()}))


def selection_proof(root, target_seed, run, ledger, exported, native_receipt, key):
    seed = read(target_seed)
    docs = exported["decisions"][SECURITY]
    card = docs["card"]
    native_output = {
        "schema_version": selection.NATIVE_TARGET_SCHEMA, "publisher": "02", "scope": sources.CONTROL, "run_id": run,
        "session_date": SESSION, "target_kind": "PORTFOLIO_WEIGHTS", "batch_id": "private-next-open-02",
        "strategy_id": seed["strategy_id"], "expected_ledger_id": ledger["ledger_snapshot_id"],
        "expected_event_upper_seq": ledger["event_upper_seq"], "policy_id": seed["policy_id"],
        "policy_sha256": seed["policy_sha256"], "account_id": seed["account_id"], "asset_class": "common_stock",
        "currency": "USD", "decision_at": DECISION, "earliest_execution_at": OPEN, "expires_at": "2026-12-08T14:35:00Z",
        "cash_weight": "0.5", "fee_cap": "1", "price_limits": {SECURITY: {"buy_cap": card["buy_price_cap"]}},
        "positions": [{"security_id": SECURITY, "rank": 1, "target_weight": "0.5"}],
    }
    members = {"schema": selection.PIT_SCHEMA, "publisher": "05", "scope": sources.CONTROL, "run_id": run,
               "session_date": SESSION, "as_of": "2026-12-07T21:00:00Z", "available_at": "2026-12-07T21:07:00Z",
               "project_received_at": "2026-12-07T21:07:01Z",
               "members": {SECURITY: {"security_id": SECURITY, "instrument_id": card["instrument_id"],
                   "listing_mic": card["listing_mic"], "security_class": "common_stock", "currency": "USD",
                   "source_record_id": "private-next-open-pit", "eligible": True, "effective_from": "2026-12-01T00:00:00Z",
                   "effective_until": "2027-01-01T00:00:00Z", "available_at": "2026-12-07T21:07:00Z",
                   "project_received_at": "2026-12-07T21:07:01Z"}}}
    members["snapshot_id"] = engine.hash_body(members)
    native_output["universe_snapshot_id"] = members["snapshot_id"]
    root_target_id = engine.hash_body(native_output)
    batch = {key: native_output[key] for key in ("scope", "run_id", "session_date", "batch_id", "strategy_id",
             "expected_ledger_id", "expected_event_upper_seq", "policy_id", "policy_sha256", "universe_snapshot_id",
             "decision_at")}
    batch.update(schema=selection.BATCH_SCHEMA, publisher="02", complete_batch=True, batch_status="COMPLETE_NONEMPTY",
                 selected_count=1, valid_score_count=1, eligible_denominator=1,
                 signal_available_at="2026-12-07T21:07:02Z", project_received_at="2026-12-07T21:08:00Z")
    judgments = {key: exported[key] for key in ("schema", "publisher", "scope", "run_id", "session_date")}
    judgments["cards"] = {SECURITY: {kind: ref(write(root / f"01-exported-{kind}.json", data))
                          for kind, data in docs.items()}}
    proof = {"schema": selection.ACCEPTANCE_SCHEMA, "status": "INDEPENDENTLY_ACCEPTED", "scope": sources.CONTROL,
             "run_id": run, "session_date": SESSION, "policy_id": seed["policy_id"],
             "policy_sha256": seed["policy_sha256"], "reviewed_at": REVIEW, "batch_id": batch["batch_id"],
             "original_target_id": root_target_id, "original_target": ref(write(root / "02-selection.json", {
                 "status": "TARGET", "target_id": root_target_id, "target": native_output})),
             "batch_receipt": ref(write(root / "02-receipt.json", batch)),
             "pit_membership": ref(write(root / "05-private-pit.json", members)),
             "native_01_receipt": native_receipt,
             "judgments": ref(write(root / "01-for-02.json", judgments))}
    return signed_review(proof, key)


def signed_review(proof, key):
    reviewer = "fixture-independent-selection-review"
    raw, _ = document([selection.REVIEW_ROLE, reviewer, proof])
    return {"reviewer_id": reviewer, "payload": proof, "signature": key.sign(raw.encode()).hex()}


def verify(root):
    canon = [ENGINE / "local/opportunities.sqlite3", ENGINE / "local/policies.sqlite3", native.REGISTRY,
             Path(selection.__file__), Path(sources.__file__), Path(handoff.__file__), Path(handoff.opportunity.__file__),
             PROTECTED_POLICY, SOURCE_PROOF]
    before = {str(path): pin(path) for path in canon}
    actual = handoff.audit_current()
    assert actual["execution_eligible_display_rows"] == 0 and len(actual["current_display_only"]) == 4
    assert actual["current_qualification_status"] == "01_OPEN_NO_QUALIFIED_NATIVE_01_DECISION"
    official = read(PROTECTED_POLICY)
    assert official["approval"] is None and official["live_effective_at"] is None
    real_run_reject = reject(lambda: handoff.build(opening.LOCAL_STATE, "0" * 64, SESSION, DECISION, REVIEW,
                                                 {SECURITY}, None), "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
    genuine_view = handoff.current_intake.PROOF / "MSFT_value_current.json"
    scope_reject = reject(lambda: handoff.checked_native(
        {"native_record": ref(genuine_view), "native_card_id": read(genuine_view)["card"]["card_id"]},
        {"scope": sources.CURRENT, "native_mode": handoff.LIVE,
         "purpose": selection.OPEN_DECISION_PURPOSE, "native_policy": {}}, {}, "2026-12-08T06:26:31.095147Z"),
        "01_OPEN_NATIVE_CURRENT_RECORD_NOT_QUALIFIED")
    state, original, plan, run, _ = setup(root / "private", cap="100")
    keys = {role: Ed25519PrivateKey.generate() for role in (sources.TARGET, sources.MARKET, selection.REVIEW_ROLE,
                                                            handoff.ROLE)}
    reg_roles = pin_roles(state.parent, original, run, keys)
    registry_data = read(reg_roles)
    grant = registry_data["runs"][run]
    seed_path = state.parent / "02-target.json"
    seed = read(seed_path)
    grant["open_01_evidence"] = ref(write(state.parent / "private-derived-source-authority.json", {
        "schema": handoff.AUTHORITY, "scope": sources.CONTROL, "run_id": run, "path": "value",
        "purpose": selection.OPEN_DECISION_PURPOSE, "policy_id": seed["policy_id"], "policy_sha256": seed["policy_sha256"],
        "strategy_id": seed["strategy_id"], "native_mode": handoff.P1_CONTROL, "producer_id": "01-private-native-receipt",
        "public_key": keys[handoff.ROLE].public_key().public_bytes_raw().hex(),
        "identities": {SECURITY: {"security_id": SECURITY, "native_instrument_id": "SIM-US-001",
                                 "instrument_id": "private-SIM-US-001-mapping", "listing_mic": "XNAS"}}}))
    registry = write(state.parent / "private-authority-with-01.json", registry_data)
    options = {"control_registry": registry, "control_sha": pin(registry)}
    clock = [instant("2026-12-04T21:00:03Z")]
    original_store = replay.shared_store

    def private_clock(path):
        store = original_store(path)
        assert path.resolve().is_relative_to(HERE)
        store.clock = lambda: clock[0]
        return store

    def review(source, known=REVIEW, cutoff=DECISION, securities=None):
        return handoff.build(state, run, SESSION, cutoff, known, securities or {SECURITY}, source, **options)

    tested = {}
    with patch.object(sources, "CONTROL_DIR", HERE), patch.object(selection, "CONTROL_DIR", HERE), \
            patch.object(opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: clock[0]), \
            patch.object(replay, "shared_store", private_clock):
        opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry, registry_sha256=pin(registry))
        clock[0] = instant("2026-12-07T21:00:03Z")
        with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)):
            settled = native.finish(replay.shared_store(state / "policies.sqlite3"), run, "2026-12-07", "2026-12-07T21:00:00Z",
                                    grant["policy_id"], grant["opening_baseline"]["ledger_snapshot_id"], read_only=False)["receipt"]
            native_versions = native_rows()
            clock[0] = instant("2026-12-07T21:12:02Z")
            good = receive_01(state.parent, "candidate", run, keys[handoff.ROLE], native_versions[:1],
                              REVIEW, "2026-12-07T21:12:01Z")
            exported = review(good)
            assert exported["decisions"][SECURITY]["card"]["native_card_id"] == native_versions[0]["native_card_id"]
            assert exported["decisions"][SECURITY]["card"]["buy_price_cap"] == "10.50"
            assert exported["scope"] == sources.CONTROL
            wrong_signer = receive_01(state.parent, "wrong-signature", run, keys[sources.TARGET],
                                      native_versions[:1], REVIEW, "2026-12-07T21:12:01Z")
            tested["wrong_signature"] = reject(lambda: review(wrong_signer), "01_OPEN_NATIVE_RECEIPT_SIGNATURE_INVALID")
            tested["wrong_security"] = reject(lambda: review(good, securities={"SHARADAR:3"}),
                                              "01_OPEN_NATIVE_VERSIONS_OR_IDENTITIES_INCOMPLETE")
            tested["decision_before_01_receive"] = reject(lambda: review(good, cutoff="2026-12-07T21:06:00Z"),
                                                           "01_OPEN_NO_PUBLISHABLE_DECISION_AT_02_CUTOFF")
            tested["future_cutoff"] = reject(lambda: review(good, known="2026-12-07T21:12:03Z"),
                                             "01_OPEN_EXPORT_CUTOFF_OUTSIDE_WINDOW")
            tested["no_native_receipt"] = reject(lambda: review(None), "01_OPEN_NATIVE_RECEIPT_REQUIRED")
            proof = selection_proof(state.parent, seed_path, run, settled, exported, good, keys[selection.REVIEW_ROLE])
            review_key = keys[selection.REVIEW_ROLE]
            target_key = keys[sources.TARGET]
            missing = {key: value for key, value in proof["payload"].items() if key != "native_01_receipt"}
            tested["02_reviewer_cannot_replace_01_receipt"] = reject(
                lambda: selection.publish(state, run, SESSION, signed_review(missing, review_key), target_key.sign,
                                          **options), "01_OPEN_NATIVE_RECEIPT_REQUIRED")
            wrongly_signed = proof["payload"] | {"native_01_receipt": wrong_signer}
            tested["02_reviewer_cannot_attest_in_01_role"] = reject(
                lambda: selection.publish(state, run, SESSION, signed_review(wrongly_signed, review_key), target_key.sign,
                                          **options), "01_OPEN_NATIVE_RECEIPT_SIGNATURE_INVALID")
            changed = deepcopy(proof["payload"])
            receipt_index = read(replay.PROJECT / changed["judgments"]["path"])
            receipt_index["cards"][SECURITY]["card"] = ref(write(
                state.parent / "01-02-claimed-card.json", exported["decisions"][SECURITY]["card"] |
                {"native_snapshot_sha256": "0" * 64}))
            changed["judgments"] = ref(write(state.parent / "01-02-claimed-index.json", receipt_index))
            tested["02_reviewer_cannot_rewrite_native_content"] = reject(
                lambda: selection.publish(state, run, SESSION, signed_review(changed, review_key), target_key.sign,
                                          **options), "02_OPEN_01_DOCUMENTS_DIFFER_FROM_SIGNED_RECEIPT")
            published = selection.publish(state, run, SESSION, proof, keys[sources.TARGET].sign, **options)
            assert published["status"] == "SIGNED_TARGET"
            clock[0] = instant("2026-12-07T21:12:03Z")
            altered_target = deepcopy(published["envelope"]["payload"])
            altered_target["price_limits"][SECURITY]["buy_cap"] = "11.00"
            producer = published["envelope"]["producer_id"]
            msg, _ = document([sources.TARGET, producer, altered_target])
            tested["03_rejects_independently_signed_02_price_rewrite"] = reject(
                lambda: sources.register(state, run, SESSION, sources.TARGET,
                                         {"producer_id": producer, "payload": altered_target,
                                          "signature": target_key.sign(msg.encode()).hex()}, **options),
                "OPEN_INPUT_01_LIMIT_OR_EXPIRY_CHANGED")
            receipt = sources.register(state, run, SESSION, sources.TARGET, published["envelope"], **options)["receipt"]
            assert receipt["target_id"] == published["target_id"]
            assert receipt["signed"]["payload"]["selection_evidence"]["judgment_card_ids"][SECURITY] == \
                exported["decisions"][SECURITY]["card"]["card_id"]
            assert receipt["signed"]["payload"]["selection_evidence"]["native_01_receipt"] == good
            assert sources.register(state, run, SESSION, sources.TARGET, published["envelope"],
                                    **options) == {"status": "replayed", "receipt": receipt}
            clock[0] = instant("2026-12-07T21:16:02Z")
            known_after = "2026-12-07T21:16:00Z"
            newer = receive_01(state.parent, "withdrawn", run, keys[handoff.ROLE], native_versions, known_after,
                               "2026-12-07T21:16:01Z")
            tested["withdrawn_after_02_decision_before_later_review"] = reject(
                lambda: review(newer, known=known_after), "CARD_NOT_CURRENT_AT_DECISION")
            tested["original_journal_no_longer_complete"] = reject(lambda: review(good, known=known_after),
                                                                   "01_OPEN_RECEIPT_SCOPE_OR_ASOF_NOT_COVERED")
            tested["already_withdrawn_at_02_decision"] = reject(
                lambda: review(newer, known=known_after, cutoff="2026-12-07T21:15:01Z"),
                "01_OPEN_NO_PUBLISHABLE_DECISION_AT_02_CUTOFF")
    assert before == {str(path): pin(path) for path in canon}
    return {"status": "PASS_ISOLATED_NATIVE_01_THROUGH_ORIGINAL_02_TARGET_RECEIPT", "canonical_current_readback": actual,
            "official_research_policy": {"file": ref(PROTECTED_POLICY), "business_approval": official["approval"],
                                         "live_effective_at": official["live_effective_at"]},
            "canonical_current_run_refusal": real_run_reject, "canonical_real_msft_view_refusal": scope_reject,
            "tested_rejections": tested,
            "01_isolated_export": exported, "02_target_canonical_receiver": receipt,
            "original_01_fixture_source_sha256": pin(handoff.opportunity.P1_01 / "local_receipt.json"),
            "canonical_sources_unchanged": before, "production_writes": 0, "orders": 0, "external_calls": 0}


if __name__ == "__main__":
    root = Path(mkdtemp(prefix="acceptance-", dir=HERE))
    print(write(root / "RESULT.json", verify(root)))
