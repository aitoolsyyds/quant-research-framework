"""Apply the narrow candidate patches to copies and exercise the actual 03/04 path."""

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
USER_CONFIG = ENGINE / "domains/user_config"
QUOTE_DB = ENGINE / "local/data_support/quote_batches.sqlite3"
SOURCE_CANDIDATE = HERE.parent / "managed_open_source_candidate/managed_open_sources.py"
BASE = HERE.parent / "managed_current_increment_candidate"
SESSION = "2026-12-07"
SECURITY = "SHARADAR:198508"
MARKET_OPEN = "2026-12-07T14:30:00Z"
CLOCK_AT_TARGET = "2026-12-07T14:29:02Z"
CLOCK_AT_QUOTE = "2026-12-07T14:30:03Z"
CLOCK_AT_EXECUTION = "2026-12-07T14:30:04Z"

sys.path.insert(0, str(ENGINE))
from domains import user_config
from domains.data_support import close_batches
from domains.historical_performance import managed_close_once
from domains.user_config import managed_close as native, managed_opening as opening, replay
from performance import document, instant


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
    return path


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": pin(path)}


def reject(operation, reason):
    try:
        operation()
    except ValueError as error:
        assert str(error) == reason, str(error)
        return reason
    raise AssertionError("Expected rejection " + reason)


def patched_copy(root):
    overlay = root / "overlay"
    overlay.mkdir()
    for name, path in {"managed_increment": USER_CONFIG / "managed_increment.py",
                       "managed_open_sources": SOURCE_CANDIDATE}.items():
        mirror = overlay / f"{name}.py"
        shutil.copyfile(path, mirror)
        subprocess.run(["patch", "--silent", str(mirror)], input=(HERE / f"{name}.patch").read_bytes(),
                       check=True, cwd=root)
    return overlay


def patched_modules(overlay):
    user_config.__path__ = [str(overlay), *user_config.__path__]
    from domains.user_config import managed_increment, managed_open_sources
    for module in (managed_increment, managed_open_sources):
        assert Path(module.__file__).parent == overlay
        module.CONTROL_DIR = HERE
    return managed_increment, managed_open_sources


def signed(role, publisher, payload, key):
    canonical, _ = document([role, publisher, payload])
    return {"producer_id": publisher, "payload": payload, "signature": key.sign(canonical.encode()).hex()}


def setup(root, source):
    sys.path.insert(0, str(BASE))
    from verify_increment import setup as opening_seed
    folder = root / "seed"
    state, legacy_registry, plan, run, target_id = opening_seed(folder, cap="100")
    authority = read(legacy_registry)
    approved = authority["runs"][run]
    del approved["increment_catalog"]
    keys = {role: Ed25519PrivateKey.generate() for role in (source.TARGET, source.MARKET)}
    producers = {source.TARGET: "private-live-02", source.MARKET: "private-live-05"}
    vendor = "private-fixture-open"
    license = write(folder / "open-license.json", {
        "schema": source.LICENSE_SCHEMA, "scope": source.CONTROL, "mode": replay.MODE,
        "producer_id": producers[source.MARKET], "source_id": vendor, "price_use": "raw_open_execution",
        "quantity_basis": "verified_open_executable", "asset_class": "common_stock", "currency": "USD",
        "valid_from": "2026-12-07T00:00:00Z", "valid_until": "2026-12-08T00:00:00Z",
        "securities": [SECURITY],
    })
    roles = {role: {"producer_id": producers[role], "public_key": keys[role].public_key().public_bytes_raw().hex()}
             for role in keys}
    roles[source.MARKET] |= {"source_id": vendor, "license": ref(license)}
    approved["open_input_publishers"] = ref(write(folder / "active-open-publishers.json", {
        "schema": source.PUBLISHERS_SCHEMA, "scope": source.CONTROL, "run_id": run,
        "authorized_at": "2026-12-04T21:00:02Z", "publishers": roles,
    }))
    registry = write(folder / "active-run-authority.json", authority)
    target = read(folder / "02-target.json")
    quotes = read(folder / "05-execution-evidence.json")["quotes"]
    vendor_raw = write(folder / "private-vendor-open-record.json", quotes)
    market = {"schema": source.MARKET_SCHEMA, "publisher": "05", "scope": source.CONTROL, "run_id": run,
              "target_id": target_id, "session_date": SESSION, "currency": "USD", "price_use": "raw_open_execution",
              "quantity_basis": "verified_open_executable", "observed_at": MARKET_OPEN,
              "source_available_at": "2026-12-07T14:30:02Z", "source_id": vendor, "source_record_id": "fixture-1",
              "source_record_sha256": pin(vendor_raw), "quotes": quotes}
    target_request = signed(source.TARGET, producers[source.TARGET], target, keys[source.TARGET])
    market_request = signed(source.MARKET, producers[source.MARKET], market, keys[source.MARKET])
    wrong_signature = signed(source.MARKET, producers[source.MARKET], market, keys[source.TARGET])
    return state, registry, plan, run, target_id, target_request, market_request, wrong_signature


def test_clocks(real_shared_store, box):
    def clock_for_private_state(path):
        store = real_shared_store(path)
        assert path.resolve().is_relative_to(HERE)
        store.clock = lambda: box.pop(0) if len(box) > 1 else box[0]
        return store
    return clock_for_private_state


def snapshot_counts(state, source, increment, run):
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        counts = {"native_events": db.execute("SELECT count(*) FROM portfolio_events WHERE run_id=?", (run,)).fetchone()[0]}
        for key, kind in source.KINDS.items():
            counts[key] = db.execute("SELECT count(*) FROM portal_records WHERE kind=?", (kind,)).fetchone()[0]
        counts["03_execution_receipts"] = db.execute("SELECT count(*) FROM portal_records WHERE kind=?",
                                                     (increment.RECEIPT_KIND,)).fetchone()[0]
        return counts


def bounded_context(kill_before_commit=False):
    original = native.context
    inside = False

    def inspect(*args, **kwargs):
        nonlocal inside
        assert not inside, "native.context recursion through the split source reader"
        inside = True
        try:
            result = original(*args, **kwargs)
            if kill_before_commit and len(result[2]) == 3:
                os.kill(os.getpid(), signal.SIGKILL)
            return result
        finally:
            inside = False
    return inspect


def worker(overlay, phase, fixture, state):
    increment, source = patched_modules(overlay)
    info = read(fixture)
    registry = Path(info["registry"])
    run, target = info["run_id"], info["target_id"]
    wall = [instant(CLOCK_AT_EXECUTION if phase != "replay" else "2026-12-07T14:36:00Z")]
    args = {"control_registry": registry, "control_sha": pin(registry)}
    with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)), \
            patch.object(native, "context", bounded_context(kill_before_commit=phase == "before_commit")), \
            patch.object(replay, "shared_store", test_clocks(replay.shared_store, wall)):
        result = increment.receive(state, run, SESSION, target, **args)
        if phase == "after_commit":
            assert result["status"] == "admitted"
            os.kill(os.getpid(), signal.SIGKILL)
        print(json.dumps(result))


def child(root, overlay, fixture, state, phase, *, killed=False):
    call = subprocess.run([sys.executable, "-B", __file__, str(overlay), phase, str(fixture), str(state)],
                          cwd=root, capture_output=True, text=True)
    if killed:
        assert call.returncode == -signal.SIGKILL and call.stdout == "", (call.returncode, call.stdout, call.stderr)
        return {"exit": call.returncode, "stdout": call.stdout}
    assert call.returncode == 0, call.stderr
    return json.loads(call.stdout)


def verify_static_control_compatibility(root, increment):
    from verify_increment import setup as opening_seed
    state, registry, plan, run, target = opening_seed(root / "legacy_static_control", cap="100")
    options = {"control_registry": registry, "control_sha": pin(registry)}
    clocks = [instant("2026-12-04T21:00:03Z")]
    with patch.object(opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: clocks[0]), \
            patch.object(replay, "shared_store", test_clocks(replay.shared_store, clocks)):
        opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry, registry_sha256=pin(registry))
        clocks[:] = [instant(CLOCK_AT_EXECUTION)]
        with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)):
            first = increment.receive(state, run, SESSION, target, **options)
            retry = increment.receive(state, run, SESSION, target, **options)
            assert first["status"] == "admitted" and "open_input_receipts" not in first["receipt"]
            assert retry == {"status": "replayed", "receipt": first["receipt"]}
            catalog = native.registry()
            simulated_current_scope = catalog["runs"][run] | {"source_scope": native.CURRENT}
            store = replay.shared_store(state / "policies.sqlite3")
            with store.transaction() as db:
                manual_current = reject(lambda: increment.selected_input(
                    store, db, catalog["calendar"], simulated_current_scope, run, SESSION, target, CLOCK_AT_EXECUTION),
                    "OPEN_INPUT_NO_APPROVED_PUBLISHERS")
    return {"old_control_admitted": first["status"], "old_control_replayed": retry["status"],
            "current_scope_static_catalog_rejected": manual_current}


def verify(root):
    originals = [USER_CONFIG / "managed_increment.py", USER_CONFIG / "managed_opening.py",
                 USER_CONFIG / "managed_close.py", native.REGISTRY, SOURCE_CANDIDATE, QUOTE_DB]
    before = {str(path): pin(path) for path in originals}
    cli = subprocess.run([sys.executable, "-B", "-m", "domains.user_config.managed_increment", "preflight",
                          "--run", "0" * 64, "--session", SESSION, "--target", "0" * 64], cwd=ENGINE,
                         capture_output=True, text=True)
    assert cli.returncode == 2 and json.loads(cli.stdout)["reason"] == "MANAGED_TARGET_NO_APPROVED_CURRENT_RUN"
    overlay = patched_copy(root)
    increment, source = patched_modules(overlay)
    state, registry, plan, run, target, signed_target, signed_market, wrong_signature = setup(root, source)
    options = {"control_registry": registry, "control_sha": pin(registry)}
    meta = write(root / "private-run.json", {"registry": str(registry), "run_id": run, "target_id": target})
    clocks = [instant("2026-12-04T21:00:03Z")]
    with patch.object(opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: clocks[0]), \
            patch.object(replay, "shared_store", test_clocks(replay.shared_store, clocks)):
        opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry, registry_sha256=pin(registry))
        with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)):
            clocks[:] = [instant(value) for value in (CLOCK_AT_TARGET, "2026-12-07T14:29:02.000200Z",
                                                     "2026-12-07T14:29:02.000205Z")]
            received_target = source.register(state, run, SESSION, source.TARGET, signed_target, **options)["receipt"]
            clocks[:] = [instant(CLOCK_AT_QUOTE)]
            wrong = reject(lambda: source.register(state, run, SESSION, source.MARKET, wrong_signature, **options),
                           "OPEN_INPUT_SIGNATURE_INVALID")
            clocks[:] = [instant(value) for value in (CLOCK_AT_QUOTE, "2026-12-07T14:30:03.000100Z",
                                                     "2026-12-07T14:30:03.000105Z")]
            received_market = source.register(state, run, SESSION, source.MARKET, signed_market, **options)["receipt"]
            clocks[:] = [instant("2026-12-07T14:30:03.000099Z")]
            early = reject(lambda: increment.receive(state, run, SESSION, target, **options),
                           "OPEN_INPUT_MARKET_NOT_VISIBLE")
    before_counts = snapshot_counts(state, source, increment, run)
    assert before_counts == {"native_events": 2, "02_target": 1, "05_market": 1, "03_execution_receipts": 0}

    exit_recovery = {}
    for phase in ("before_commit", "after_commit"):
        state_copy = root / phase
        state_copy.mkdir()
        shutil.copyfile(state / "policies.sqlite3", state_copy / "policies.sqlite3")
        termination = child(root, overlay, meta, state_copy, phase, killed=True)
        after_counts = snapshot_counts(state_copy, source, increment, run)
        committed = int(phase == "after_commit")
        assert after_counts == before_counts | {"native_events": 2 + committed, "03_execution_receipts": committed}
        restart = child(root, overlay, meta, state_copy, "submit" if phase == "before_commit" else "replay")
        assert restart["status"] == ("admitted" if phase == "before_commit" else "replayed")
        again = child(root, overlay, meta, state_copy, "replay")
        assert again == {"status": "replayed", "receipt": restart["receipt"]}
        assert snapshot_counts(state_copy, source, increment, run) == before_counts | {
            "native_events": 3, "03_execution_receipts": 1}
        exit_recovery[phase] = {"first_process": termination, "before_restart": after_counts,
                                "on_restart": restart["status"], "receipt": restart["receipt"]}

    consumed = root / "after_commit"
    store = replay.shared_store(consumed / "policies.sqlite3")
    with patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)), \
            patch.object(native, "context", bounded_context()):
        receipt = exit_recovery["after_commit"]["receipt"]
        authority = source.run_approval(consumed, run, **options)
        calendar = native.sessions(authority[0], include_previous=True)
        approval = authority[1]
        with store.transaction() as db:
            _, _, chain, _ = native.context(store, db, run, approval["policy_id"], approval, calendar)
        event = chain[-1]
        proof = event["open_input_receipts"]
        assert proof == receipt["open_input_receipts"]
        assert proof["target_receipt_id"] == received_target["receipt_id"]
        assert proof["market_receipt_id"] == received_market["receipt_id"]
        assert (event["cash"], event["fees_to_date"], event["positions"]) == ("599.60", "0.40", {SECURITY: "4"})
        with replay.transaction(store) as db:
            row_body = {key: item for key, item in received_market.items() if key != "receipt_id"}
            row_body["registered_at"] = "2026-12-07T14:30:03.000200Z"
            new_id = document(row_body)[1]
            tampered = row_body | {"receipt_id": new_id}
            db.execute("UPDATE portal_records SET id=?, body=?, digest=? WHERE kind=? AND id=?",
                       (new_id, *document(tampered), source.KINDS[source.MARKET], received_market["receipt_id"]))
            # The producer signature is still valid. The original 03 event pins the actual original receipt.
            assert source.bound_pair(store, db, run, SESSION, target, CLOCK_AT_EXECUTION, authority)[
                "market_receipt_id"] == new_id
            anchored = reject(lambda: native.context(store, db, run, approval["policy_id"], approval, calendar),
                              "MANAGED_TARGET_ATOMIC_RECEIPT_OR_EXECUTION_MISMATCH")
            db.execute("UPDATE portal_records SET id=?, body=?, digest=? WHERE kind=? AND id=?",
                       (received_market["receipt_id"], *document(received_market), source.KINDS[source.MARKET], new_id))
        data = consumed / "data_support"
        data.mkdir()
        private_quotes = data / QUOTE_DB.name
        shutil.copyfile(QUOTE_DB, private_quotes)
        close = managed_close_once.run_once(consumed, run, date.fromisoformat(SESSION), close_batches.authority()["source_id"],
                                           "2026-12-08T05:57:34.992972Z", isolated=True)
        assert close["status"] == "completed", close
        with store.transaction() as db:
            _, _, chain, _ = native.context(store, db, run, approval["policy_id"], approval, calendar)
        assert chain[-1]["previous_ledger_id"] == event["ledger_id"] and chain[-1]["event_upper_seq"] == 3
        assert (close["daily_report"]["ledger_snapshot_id"] ==
                close["native_close"]["ledger_snapshot_id"] == chain[-1]["ledger_id"])
        assert pin(private_quotes) == pin(QUOTE_DB)
    assert before == {str(path): pin(path) for path in originals}
    static_control = verify_static_control_compatibility(root, increment)
    return {"status": "PASS_SIGNED_INPUTS_TO_CANONICAL_03_AND_ORIGINAL_04_IN_ISOLATION",
            "production_probe": json.loads(cli.stdout), "verified_rejections": [wrong, early, anchored],
            "static_control_compatibility": static_control,
            "private_event": event, "restart_proofs": exit_recovery, "same_book_original_04": close,
            "canonical_inputs_unchanged": before, "patch_sha256s": {name: pin(HERE / name) for name in
            ("managed_increment.patch", "managed_open_sources.patch")},
            "control_clock_for_open_receive_and_execution": True, "official_05_close_quote_db_copy_verified": True,
            "original_close_and_report_wall_clock": True, "production_mutations": 0, "live_orders": 0, "external_calls": 0}


if __name__ == "__main__":
    if len(sys.argv) == 5:
        _, overlay, phase, fixture, state = sys.argv
        worker(Path(overlay), phase, Path(fixture), Path(state))
    else:
        workspace = Path(mkdtemp(prefix="acceptance-", dir=HERE))
        print(write(workspace / "RESULT.json", verify(workspace)))
