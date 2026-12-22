"""Exercise two separate authenticated receipts using only private state."""

from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import managed_open_sources as intake
from managed_open_sources import HERE, MARKET, TARGET, native, managed_opening, replay
from performance import document, instant

prior = HERE.parent / "managed_current_increment_candidate"
sys.path.insert(0, str(prior))
from verify_increment import SESSION, SECURITY, OPEN, setup


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def write(path, body):
    with path.open("x", encoding="utf8") as stream:
        json.dump(body, stream, indent=2)
        stream.write("\n")
    return path


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": digest(path)}


def read(path):
    return json.loads(path.read_bytes())


def envelope(role, body, key, producer):
    raw, _ = document([role, producer, body])
    return {"producer_id": producer, "payload": body, "signature": key.sign(raw.encode()).hex()}


def reject(call, expected):
    try:
        call()
    except ValueError as error:
        assert str(error) == expected, str(error)
        return expected
    raise AssertionError("expected " + expected)


def verify(root):
    canonical = [Path(native.__file__), native.REGISTRY, Path(managed_opening.__file__),
                 intake.ENGINE / "domains/data_support/close_batch_authority.json"]
    pins = {str(path): digest(path) for path in canonical}
    cli = subprocess.run([sys.executable, "-B", str(HERE / "managed_open_sources.py"), "probe",
                          "--state", str(managed_opening.LOCAL_STATE), "--run", "0" * 64],
                         capture_output=True, check=False, text=True)
    assert cli.returncode == 2
    assert json.loads(cli.stdout)["reason"] == "OPEN_INPUT_NO_APPROVED_CURRENT_RUN"
    fixture = root / "private"
    state, previous_registry, plan, run, target_id = setup(fixture, cap="100")
    bind = read(previous_registry)
    old_grant = bind["runs"][run]
    del old_grant["increment_catalog"]
    keys = {role: Ed25519PrivateKey.generate() for role in (TARGET, MARKET)}
    names = {TARGET: "private-02-selection", MARKET: "private-05-opening"}
    source = "private-fixture-opening-raw"
    license_path = write(fixture / "private-open-rights.json", {
        "schema": intake.LICENSE_SCHEMA, "scope": intake.CONTROL, "mode": replay.MODE,
        "producer_id": names[MARKET], "source_id": source, "price_use": "raw_open_execution",
        "quantity_basis": "verified_open_executable", "asset_class": "common_stock", "currency": "USD",
        "valid_from": "2026-12-07T00:00:00Z", "valid_until": "2026-12-08T00:00:00Z",
        "securities": [SECURITY],
    })
    publishers = {role: {"producer_id": names[role], "public_key": keys[role].public_key().public_bytes_raw().hex()}
                  for role in (TARGET, MARKET)}
    publishers[MARKET] |= {"source_id": source, "license": ref(license_path)}
    auth = write(fixture / "open-publishers.json", {
        "schema": intake.PUBLISHERS_SCHEMA, "scope": intake.CONTROL, "run_id": run,
        "authorized_at": "2026-12-04T21:00:02Z", "publishers": publishers,
    })
    old_grant["open_input_publishers"] = ref(auth)
    registry = write(fixture / "open-run-registry.json", bind)
    options = {"control_registry": registry, "control_sha": digest(registry)}
    target = read(fixture / "02-target.json")
    old_quote = read(fixture / "05-execution-evidence.json")
    raw_source = write(fixture / "private-NO-LIVE-FEED-open.json", old_quote["quotes"])
    market = {"schema": intake.MARKET_SCHEMA, "publisher": "05", "scope": intake.CONTROL,
              "run_id": run, "target_id": target_id, "session_date": SESSION, "currency": "USD",
              "price_use": "raw_open_execution", "quantity_basis": "verified_open_executable", "observed_at": OPEN,
              "source_available_at": "2026-12-07T14:30:02Z", "source_id": source, "source_record_id": "fixture-1",
              "source_record_sha256": digest(raw_source), "quotes": old_quote["quotes"]}
    signed_target = envelope(TARGET, target, keys[TARGET], names[TARGET])
    signed_market = envelope(MARKET, market, keys[MARKET], names[MARKET])
    wall = [instant("2026-12-04T21:00:03Z")]
    store_samples = []
    shared = replay.shared_store

    def local_store(path):
        store = shared(path)
        store.clock = lambda: store_samples.pop(0) if store_samples else wall[0]
        return store

    def deliver(role, signed):
        return intake.register(state, run, SESSION, role, signed, **options)

    def view(at):
        return intake.read_pair(state, run, SESSION, target_id, at, **options)

    evidence = {}
    with patch.object(managed_opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: wall[0]), \
            patch.object(replay, "shared_store", local_store):
        managed_opening.admit(state, plan, plan_sha256=digest(plan),
                              approved_registry_path=registry, registry_sha256=digest(registry))
        late_state = fixture / "private-late-state"
        late_state.mkdir()
        shutil.copyfile(state / "policies.sqlite3", late_state / "policies.sqlite3")
        wall[0] = instant("2026-12-07T14:29:02Z")
        missing = reject(lambda: deliver(MARKET, signed_market), "OPEN_INPUT_PREOPEN_TARGET_RECEIPT_REQUIRED")
        wrong_role = envelope(TARGET, target, keys[MARKET], names[TARGET])
        forged = reject(lambda: deliver(TARGET, wrong_role), "OPEN_INPUT_SIGNATURE_INVALID")
        supplied = envelope(TARGET, target | {"received_at": OPEN}, keys[TARGET], names[TARGET])
        clock_rejected = reject(lambda: deliver(TARGET, supplied), "OPEN_INPUT_TARGET_RUN_SCOPE_OR_POLICY")
        store_samples[:] = [instant(value) for value in ("2026-12-07T14:29:02Z", "2026-12-07T14:29:02.000200Z",
                                                        "2026-12-07T14:29:02.000205Z")]
        target_receipt = deliver(TARGET, signed_target)["receipt"]
        assert target_receipt["received_at"] == "2026-12-07T14:29:02Z"
        assert target_receipt["registered_at"] == "2026-12-07T14:29:02.000200Z" and not store_samples
        target_in_transaction = reject(lambda: view("2026-12-07T14:29:02.000199Z"),
                                       "OPEN_INPUT_PREOPEN_TARGET_NOT_VISIBLE")
        wall[0] = instant("2026-12-07T14:29:03Z")
        changed = envelope(TARGET, target | {"fee_cap": "1.01"}, keys[TARGET], names[TARGET])
        revision = reject(lambda: deliver(TARGET, changed), "OPEN_INPUT_VERSION_CONFLICT")
        before_market = reject(lambda: view("2026-12-07T14:29:03Z"), "OPEN_INPUT_MARKET_NOT_VISIBLE")
        wall[0] = instant("2026-12-07T14:30:01Z")
        late_target = reject(lambda: intake.register(late_state, run, SESSION, TARGET, signed_target, **options),
                             "OPEN_INPUT_TARGET_AFTER_DEADLINE")
        future = reject(lambda: deliver(MARKET, signed_market), "OPEN_INPUT_MARKET_AFTER_DEADLINE_OR_NOT_YET_AVAILABLE")
        wall[0] = instant("2026-12-07T14:30:03Z")
        volume = envelope(MARKET, market | {"quantity_basis": "daily_total_volume"}, keys[MARKET], names[MARKET])
        daily = reject(lambda: deliver(MARKET, volume), "OPEN_INPUT_MARKET_SOURCE_OR_BASIS")
        mismatch = envelope(MARKET, market | {"target_id": "1" * 64}, keys[MARKET], names[MARKET])
        different = reject(lambda: deliver(MARKET, mismatch), "OPEN_INPUT_MARKET_SOURCE_OR_BASIS")
        store_samples[:] = [instant(value) for value in ("2026-12-07T14:30:03Z", "2026-12-07T14:30:03.000100Z",
                                                        "2026-12-07T14:30:03.000105Z")]
        market_receipt = deliver(MARKET, signed_market)["receipt"]
        assert market_receipt["target_receipt_id"] == target_receipt["receipt_id"]
        assert market_receipt["received_at"] == "2026-12-07T14:30:03Z"
        assert market_receipt["registered_at"] == "2026-12-07T14:30:03.000100Z" and not store_samples
        still_hidden = reject(lambda: view("2026-12-07T14:30:03.000099Z"), "OPEN_INPUT_MARKET_NOT_VISIBLE")
        pair = view("2026-12-07T14:30:03.000100Z")
        assert pair["target"] == target and pair["market"]["quotes"] == market["quotes"]
        assert pair["target_receipt_id"] == target_receipt["receipt_id"]
        assert pair["market_receipt_id"] == market_receipt["receipt_id"]
        wall[0] = instant("2026-12-07T14:36:00Z")
        assert deliver(MARKET, signed_market) == {"status": "replayed", "receipt": market_receipt}
        assert deliver(TARGET, signed_target) == {"status": "replayed", "receipt": target_receipt}
        assert view(wall[0].isoformat()) == pair
        with shared(state / "policies.sqlite3").transaction() as db:
            ordered = db.execute("SELECT kind, count(*) FROM portal_records WHERE kind in (?, ?) GROUP BY kind",
                                 (intake.KINDS[TARGET], intake.KINDS[MARKET])).fetchall()
            assert len(ordered) == 2 and all(count == 1 for _, count in ordered)
            assert db.execute("SELECT count(*) FROM portfolio_events").fetchone() == (2,)
        evidence = {"target_received_at": target_receipt["received_at"], "opened_at": OPEN,
                    "target_registered_at": target_receipt["registered_at"],
                    "source_available_at": market["source_available_at"], "market_received_at": market_receipt["received_at"],
                    "market_registered_at": market_receipt["registered_at"],
                    "target_receipt_id": target_receipt["receipt_id"], "market_receipt_id": market_receipt["receipt_id"],
                    "counts": ordered, "verified_rejections": [missing, forged, clock_rejected, revision,
                        target_in_transaction, before_market, late_target, future, daily, different, still_hidden],
                    "published_pair": pair}
    assert pins == {str(path): digest(path) for path in canonical}
    return {"status": "PASS_ISOLATED_TWO_STAGE_OPEN_INPUT_RECEIPTS", "canonical_probe": json.loads(cli.stdout),
            "isolated_clock": True, "evidence": evidence, "canonical_hashes_unchanged": pins,
            "production_writes": 0, "orders": 0, "external_calls": 0}


if __name__ == "__main__":
    root = Path(mkdtemp(prefix="acceptance-", dir=HERE))
    print(write(root / "RESULT.json", verify(root)))
