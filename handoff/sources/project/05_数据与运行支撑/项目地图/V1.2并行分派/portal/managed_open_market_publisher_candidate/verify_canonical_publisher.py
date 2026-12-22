"""Exercise the native canonical 05_market receiver in an isolated book."""

from hashlib import sha256
from datetime import date, timedelta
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
from domains.data_support import managed_open_market as adapter
from domains.data_support.managed_open_market import sources, managed_opening as opening, replay
from domains.data_support import close_batches
from domains.user_config import managed_close as native
from performance import document, instant

sys.path.insert(0, str(HERE.parent / "managed_current_increment_candidate"))
from verify_increment import OPEN, SECURITY, SESSION, setup


CLOSE_AUTHORITY = ENGINE / "domains/data_support/close_batch_authority.json"
QUOTE_PATH = ENGINE / "local/data_support/quote_batches.sqlite3"
PARALLEL = HERE.parents[1]
WAVE29 = PARALLEL / "execution/wave29/RESULT.json"
WAVE38 = PARALLEL / "selection/wave38/RESULT.json"
QUOTE_CUTOFF = "2026-12-08T05:57:34.992972Z"
SOURCE = "private-original-auction-feed"
FEED = "licensed-control-stock-auction"
SIGN_AT = "2026-12-07T14:30:03Z"


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def write(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
    return path


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": digest(path)}


def signed(role, producer, payload, key):
    canonical, _ = document([role, producer, payload])
    return {"producer_id": producer, "payload": payload, "signature": key.sign(canonical.encode()).hex()}


def reject(call, reason):
    try:
        call()
    except ValueError as error:
        assert str(error) == reason, str(error)
        return reason
    raise AssertionError("Expected rejection " + reason)


def make_authority(root, original, run, keys, *, with_feed=True, session=SESSION, valid_from=None):
    roles = {role: {"producer_id": name, "public_key": keys[role].public_key().public_bytes_raw().hex()}
             for role, name in ((sources.TARGET, "private-02"), (sources.MARKET, "private-05"))}
    roles[sources.MARKET]["source_id"] = SOURCE
    license = {"schema": sources.LICENSE_SCHEMA, "scope": sources.CONTROL, "mode": replay.MODE,
               "producer_id": "private-05", "source_id": SOURCE, "price_use": "raw_open_execution",
               "quantity_basis": "verified_open_executable", "asset_class": "common_stock", "currency": "USD",
               "valid_from": valid_from or f"{session}T00:00:00Z",
               "valid_until": f"{date.fromisoformat(session) + timedelta(days=1)}T00:00:00Z", "securities": [SECURITY]}
    if with_feed:
        license["raw_open_feed"] = ref(write(root / "raw-open-feed-authority.json", {
            "schema": adapter.FEED_SCHEMA, "scope": sources.CONTROL, "source_id": SOURCE, "feed_id": FEED,
            "price_unit": adapter.PRICE_UNIT, "quantity_unit": adapter.QUANTITY_UNIT,
            "event_kind": adapter.EVENT_KIND, "quantity_basis": "verified_open_executable",
            "capacity_method_id": "fixture-side-neutral-paper-capacity",
            "ingestor_id": "private-native-source-receiver",
            "ingestor_public_key": keys[adapter.SOURCE_ROLE].public_key().public_bytes_raw().hex(),
            "instruments": {SECURITY: {"instrument_id": "fixture-mega-stock-198508", "listing_mic": "XNAS"}},
        }))
    suffix = "opening" if with_feed else "close-only"
    roles[sources.MARKET]["license"] = ref(write(root / f"{suffix}-licensing.json", license))
    publishers = write(root / f"{suffix}-publisher-authority.json", {
        "schema": sources.PUBLISHERS_SCHEMA, "scope": sources.CONTROL, "run_id": run,
        "authorized_at": "2026-12-04T21:00:02Z", "publishers": roles})
    authority = read(original)
    grant = authority["runs"][run]
    del grant["increment_catalog"]
    grant["open_input_publishers"] = ref(publishers)
    return write(root / f"{suffix}-run-authority.json", authority)


def source_case(root, run, target, keys, variant, *, executable="50", opening_price="100", session=SESSION):
    case = root / variant
    case.mkdir()
    capacity = {"basis": "verified_open_executable", "method_id": "fixture-side-neutral-paper-capacity",
                "evidence_id": "side-neutral-proof-1", "trade_event_id": "auction-capture-1",
                "run_id": run, "target_id": target, "quantity_unit": adapter.QUANTITY_UNIT,
                "shares": executable, "direction": "usable_on_either_side", "source_available_at": f"{session}T14:30:02.200Z"}
    row = {"security_id": SECURITY, "vendor_instrument_id": "fixture-mega-stock-198508",
           "listing_mic": "XNAS", "venue_mic": "XNAS", "session_date": session,
           "price_unit": adapter.PRICE_UNIT, "quantity_unit": adapter.QUANTITY_UNIT,
           "trade_event_id": "auction-capture-1", "event_kind": adapter.EVENT_KIND,
           "trade_condition": "official_opening_auction", "market_status_at_open": "open_for_execution",
           "halted_at_open": False, "record_state": "original", "revision": 0,
           "corrects_event_id": None, "cancel_or_correction_seen": False, "observed_at": f"{session}T14:30:00Z",
           "disseminated_at": f"{session}T14:30:01Z", "source_first_available_at": f"{session}T14:30:02Z",
           "raw_open": opening_price, "auction_matched_shares": "600", "capacity": capacity}
    body = {"schema": adapter.PACKET_SCHEMA, "scope": sources.CONTROL, "source_id": SOURCE, "feed_id": FEED,
            "packet_id": "private-open-packet", "run_id": run, "target_id": target, "session_date": session,
            "price_unit": adapter.PRICE_UNIT, "quantity_unit": adapter.QUANTITY_UNIT, "declared_rows": 1, "rows": [row]}
    proof = {"schema": adapter.SOURCE_SCHEMA, "scope": sources.CONTROL, "publisher": "05", "run_id": run,
             "target_id": target, "session_date": session, "source_id": SOURCE, "feed_id": FEED,
             "packet_id": body["packet_id"], "complete_batch": True, "known_status_through": f"{session}T14:30:02.400Z",
             "received_at": f"{session}T14:30:02.500Z"}
    if variant == "daily_volume":
        capacity.update(basis="daily_total_volume", shares="600")
    if variant == "matched_volume_only":
        capacity.update(basis="auction_matched_volume", shares="600")
    if variant == "correction":
        row.update(record_state="corrected", revision=1, corrects_event_id="auction-capture-0")
    if variant == "cancel_seen":
        row["cancel_or_correction_seen"] = True
    if variant == "halt":
        row.update(halted_at_open=True, market_status_at_open="halted")
    if variant == "late_print_condition":
        row.update(trade_condition="late_regular_trade")
    if variant == "unknown_unit":
        row["price_unit"] = "USD_units_unknown"
    if variant == "wrong_exchange":
        row["venue_mic"] = "XNYS"
    if variant == "wrong_provider_instrument":
        row["vendor_instrument_id"] = "fixture-similar-symbol"
    if variant == "wrong_date":
        row["session_date"] = (date.fromisoformat(session) + timedelta(days=1)).isoformat()
    if variant == "capacity_fraction":
        capacity["shares"] = "50.5"
    if variant == "capacity_exceeds_auction":
        capacity["shares"] = "601"
    if variant == "capacity_wrong_target":
        capacity["target_id"] = "c" * 64
    if variant == "capacity_lookahead":
        capacity["source_available_at"] = f"{session}T14:30:04Z"
    if variant == "later_dissemination":
        row["disseminated_at"] = f"{session}T14:31:00Z"
    if variant == "incomplete":
        proof["complete_batch"] = False
    if variant == "missing_security":
        body.update(declared_rows=0, rows=[])
    if variant == "duplicated":
        body.update(declared_rows=2, rows=[row, row])
    if variant == "wrong_target":
        proof["target_id"] = "9" * 64
    raw_path = write(case / "source-original-events.json", body)
    proof["raw_packet"] = ref(raw_path)
    key = keys[sources.TARGET] if variant == "wrong_ingestor_key" else keys[adapter.SOURCE_ROLE]
    receipt = write(case / "independently-signed-source-receipt.json",
                    signed(adapter.SOURCE_ROLE, "private-native-source-receiver", proof, key))
    if variant == "mutate_raw_after_signature":
        raw_path.write_text(json.dumps(body | {"declared_rows": 999}))
    return ref(receipt)


def proof_of_current_limit():
    closure = close_batches.authority()
    assert closure["valuation_basis"] == "split_normalized_daily_close"
    return {"allowed_05_close_authority": ref(CLOSE_AUTHORITY), "close_basis": closure["valuation_basis"],
            "provider": closure["provider"], "registered_batches": len(closure["batches"]),
            "canonical_run_count": len(native.registry()["runs"]),
            "native_current_probe": reject(lambda: adapter.publish(opening.LOCAL_STATE, "0" * 64, SESSION, "1" * 64,
                                                                    None, lambda _: b""),
                                           "OPEN_INPUT_NO_APPROVED_CURRENT_RUN"),
            "prior_refusal": ref(WAVE29), "prior_open_evidence_requirements": ref(WAVE38)}


def verify(root):
    protected = [Path(sources.__file__), Path(opening.__file__), native.REGISTRY, CLOSE_AUTHORITY, QUOTE_PATH,
                 ENGINE / "local/policies.sqlite3", WAVE29, WAVE38]
    pins = {str(path): digest(path) for path in protected}
    real = proof_of_current_limit()
    real_close_before = close_batches.valuation_marks(QUOTE_PATH.parent, day=SESSION, as_of=QUOTE_CUTOFF)
    state, previous, plan, run, target = setup(root / "private", cap="100")
    keys = {role: Ed25519PrivateKey.generate() for role in (sources.TARGET, sources.MARKET, adapter.SOURCE_ROLE)}
    registry = make_authority(state.parent, previous, run, keys)
    close_only = make_authority(state.parent, previous, run, keys, with_feed=False)
    options = {"control_registry": registry, "control_sha": digest(registry)}
    clock = [instant("2026-12-04T21:00:03Z")]
    original_store = replay.shared_store
    calls = []

    def controlled_store(path):
        store = original_store(path)
        assert path.resolve().is_relative_to(HERE)
        store.clock = lambda: clock[0]
        return store

    def signer(message):
        calls.append(sha256(message).hexdigest())
        return keys[sources.MARKET].sign(message)

    def publish(source, signing=signer):
        return adapter.publish(state, run, SESSION, target, source, signing, **options)

    with patch.object(sources, "CONTROL_DIR", HERE), patch.object(opening, "CONTROL_DIR", HERE), \
            patch.object(replay, "now", lambda: clock[0]), patch.object(replay, "shared_store", controlled_store):
        opening.admit(state, plan, plan_sha256=digest(plan), approved_registry_path=registry, registry_sha256=digest(registry))
        unaccepted = state.parent / "target-not-yet-accepted"
        unaccepted.mkdir()
        shutil.copyfile(state / "policies.sqlite3", unaccepted / "policies.sqlite3")
        target_doc = read(state.parent / "02-target.json")
        clock[0] = instant("2026-12-07T14:29:02Z")
        accepted_target = sources.register(state, run, SESSION, sources.TARGET,
                                           signed(sources.TARGET, "private-02", target_doc, keys[sources.TARGET]),
                                           **options)["receipt"]
        valid = source_case(state.parent, run, target, keys, "approved")
        early = reject(lambda: publish(valid), "05_OPEN_PUBLICATION_OUTSIDE_EXECUTABLE_WINDOW")
        clock[0] = instant(SIGN_AT)
        missing_target = reject(lambda: adapter.publish(unaccepted, run, SESSION, target, valid, signer, **options),
                                "05_OPEN_NATIVE_02_TARGET_RECEIPT_REQUIRED")
        blocked_license = reject(lambda: adapter.publish(state, run, SESSION, target, valid, signer,
                                 control_registry=close_only, control_sha=digest(close_only)),
                                 "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
        missing_batch = reject(lambda: publish(None), "05_OPEN_SOURCE_BATCH_MISSING")
        invalid = {"early": early, "missing_target": missing_target, "missing_open_license": blocked_license,
                   "missing_batch": missing_batch}
        for variant, reason in {
            "daily_volume": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "matched_volume_only": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "correction": "05_OPEN_TRADE_HALTED_REVISED_OR_UNQUALIFIED",
            "cancel_seen": "05_OPEN_TRADE_HALTED_REVISED_OR_UNQUALIFIED", "halt": "05_OPEN_TRADE_HALTED_REVISED_OR_UNQUALIFIED",
            "late_print_condition": "05_OPEN_TRADE_HALTED_REVISED_OR_UNQUALIFIED",
            "unknown_unit": "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID",
            "wrong_date": "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID",
            "wrong_exchange": "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID",
            "wrong_provider_instrument": "05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID",
            "capacity_fraction": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "capacity_exceeds_auction": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "capacity_wrong_target": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "capacity_lookahead": "05_OPEN_EXECUTABLE_QUANTITY_NOT_PROVED",
            "later_dissemination": "05_OPEN_EVENT_NOT_ORIGINAL_OR_KNOWN_IN_TIME",
            "incomplete": "05_OPEN_SOURCE_BATCH_INCOMPLETE_OR_UNBOUND",
            "missing_security": "05_OPEN_BATCH_MISSING_DUPLICATE_OR_WRONG_SECURITY",
            "duplicated": "05_OPEN_BATCH_MISSING_DUPLICATE_OR_WRONG_SECURITY",
            "wrong_target": "05_OPEN_SOURCE_BATCH_INCOMPLETE_OR_UNBOUND",
            "mutate_raw_after_signature": "OPENING_FILE_DIGEST_DRIFT",
            "wrong_ingestor_key": "OPEN_INPUT_SIGNATURE_INVALID",
        }.items():
            invalid[variant] = reject(lambda: publish(source_case(state.parent, run, target, keys, variant)), reason)
        assert not calls
        invalid["wrong_05_signer"] = reject(lambda: publish(valid, keys[sources.TARGET].sign), "OPEN_INPUT_SIGNATURE_INVALID")
        package = publish(valid)
        assert package["status"] == "SIGNED_MARKET" and len(calls) == 1
        payload = package["envelope"]["payload"]
        assert payload["quotes"] == {SECURITY: {"raw_open": "100", "executable_quantity": "50"}}
        assert package["target_receipt_id"] == accepted_target["receipt_id"]
        clock[0] = instant("2026-12-07T14:30:04Z")
        market = sources.register(state, run, SESSION, sources.MARKET, package["envelope"], **options)
        assert market["status"] == "registered"
        assert market["receipt"]["target_receipt_id"] == accepted_target["receipt_id"]
        assert market["receipt"]["received_at"] == "2026-12-07T14:30:04Z"
        assert sources.register(state, run, SESSION, sources.MARKET, package["envelope"], **options) == {
            "status": "replayed", "receipt": market["receipt"]}
        pair = sources.read_pair(state, run, SESSION, target, clock[0].isoformat(), **options)
        assert pair["market_receipt_id"] == market["receipt"]["receipt_id"]
        assert pair["market"]["source_record_sha256"] == package["signed_source_receipt_sha256"]
        clock[0] = instant("2026-12-07T14:36:00Z")
        invalid["past_expiry"] = reject(lambda: publish(valid), "05_OPEN_PUBLICATION_OUTSIDE_EXECUTABLE_WINDOW")
        assert len(calls) == 1
    real_close_after = close_batches.valuation_marks(QUOTE_PATH.parent, day=SESSION, as_of=QUOTE_CUTOFF)
    assert real_close_after == real_close_before and pins == {str(path): digest(path) for path in protected}
    return {"status": "PASS_ISOLATED_05_SIGNED_NATIVE_03_RECEIPT", "actual_authority_readback": real,
            "private_output": package, "private_native_05_market_receipt": market["receipt"], "verified_rejections": invalid,
            "original_close_reopened_equal": True, "unchanged_canonical_sha256": pins, "private_clock": True,
            "production_writes": 0, "orders": 0, "external_calls": 0, "actual_private_keys_created_or_saved": 0}


if __name__ == "__main__":
    path = Path(mkdtemp(prefix="acceptance-", dir=HERE))
    print(write(path / "RESULT.json", verify(path)))
