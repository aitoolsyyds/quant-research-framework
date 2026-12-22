"""Drive the added native CLI, real test Ed25519 signer and original 03 CLI."""
from contextlib import contextmanager
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from socketserver import BaseRequestHandler, TCPServer
import subprocess
import sys
from threading import Thread
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
NATIVE = HERE.parent / "managed_open_target_publisher_candidate/verify_canonical_publisher.py"
spec = spec_from_file_location("_open_target_previous_native_fixture", NATIVE)
fixture = module_from_spec(spec)
spec.loader.exec_module(fixture)
adapter, replay, sources, opening, engine = fixture.adapter, fixture.replay, fixture.sources, fixture.opening, fixture.engine
CANONICAL = False


@contextmanager
def signer(keys, private_authority):
    messages = []
    class Handler(BaseRequestHandler):
        def handle(self):
            stream = self.request.makefile("rb")
            role = stream.readline(20).strip().decode()
            message = stream.read(65536)
            assert role in ("target", "market", "drift") and message and len(message) < 65536
            messages.append((role, sha256(message).hexdigest()))
            if role == "drift":
                private_authority.write_bytes(private_authority.read_bytes() + b"\n")
            key = keys[sources.MARKET if role == "market" else sources.TARGET]
            self.request.sendall(key.sign(message).hex().encode() + b"\n")
    with TCPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield server.server_address[1], messages
        finally:
            server.shutdown()
            worker.join(timeout=5)


def child(action, state, registry, at, args, *, canonical=False):
    namespace = adapter.__dict__
    path = HERE / "managed_open_target.py"
    if canonical:
        assert fixture.pin(Path(adapter.__file__)) == fixture.pin(path)
    elif fixture.pin(Path(adapter.__file__)) != fixture.pin(path):
        exec(compile(path.read_bytes(), str(path), "exec"), namespace)
    sys.argv = [action, *args]
    if registry == "-":
        return adapter.main()
    private = Path(registry)
    options = {"control_registry": private, "control_sha": fixture.pin(private)}
    expected = Path(state)
    clock = fixture.instant(at)
    shared = replay.shared_store
    publish = adapter.publish
    register = sources.register

    def store_clock(path):
        store = shared(path)
        assert store.path.is_relative_to(expected), store.path
        store.clock = lambda: clock
        return store

    def isolated_publish(actual, *values):
        assert actual == expected
        return publish(actual, *values, **options)

    def isolated_register(actual, *values):
        assert actual == expected
        return register(actual, *values, **options)

    with (patch.object(sources, "CONTROL_DIR", HERE), patch.object(adapter, "CONTROL_DIR", HERE),
          patch.object(replay, "now", lambda: clock), patch.object(replay, "shared_store", store_clock),
          patch.object(adapter, "publish", isolated_publish), patch.object(sources, "register", isolated_register)):
        return adapter.main() if action == "publisher" else sources.main()


def invoke(root, case, action, state, registry, at, args, exit_code, reason=None):
    command = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "native-child" if CANONICAL else "child", action, str(state),
               str(registry), at, *map(str, args)]
    process = subprocess.run(command, cwd=fixture.ENGINE, capture_output=True, text=True, timeout=25, check=False)
    assert process.returncode == exit_code and not process.stderr, (case, process.returncode, process.stdout, process.stderr)
    result = json.loads(process.stdout)
    if reason is not None:
        assert result == {"status": "rejected", "reason": reason}, result
    fixture.write(root / (case + ".json"), {"exit": process.returncode, "result": result})
    return result


def verification(root):
    files = [Path(adapter.__file__), Path(sources.__file__), fixture.native.REGISTRY,
             fixture.ENGINE / "local/policies.sqlite3", fixture.REAL_TARGET]
    protected = {str(x): fixture.pin(x) for x in files}
    state, previous, plan, run, _ = fixture.setup(root / "private", cap="100")
    keys = {role: Ed25519PrivateKey.generate() for role in (sources.TARGET, sources.MARKET, adapter.REVIEW_ROLE)}
    authority = fixture.read(previous)
    authority["calendar"] = fixture.native.registry()["calendar"]
    current_calendar = fixture.write(state.parent / "private-authority-current-calendar.json", authority)
    registry = fixture.pin_roles(state.parent, current_calendar, run, keys)
    clock = fixture.instant("2026-12-04T21:00:03Z")
    shared = replay.shared_store

    def admission_clock(path):
        store = shared(path)
        store.clock = lambda: clock
        return store

    with (patch.object(opening, "CONTROL_DIR", HERE), patch.object(replay, "now", lambda: clock),
          patch.object(replay, "shared_store", admission_clock)):
        opened = opening.admit(state, plan, plan_sha256=fixture.pin(plan), approved_registry_path=registry,
                               registry_sha256=fixture.pin(registry))
    assert opened["status"] == "admitted"
    cases = {}
    for label in ("approved", "real_but_historical", "legal_empty"):
        proof = fixture.packages(state.parent, state.parent / "02-target.json",
                                 keys[adapter.REVIEW_ROLE], run, variant=label)
        cases[label] = fixture.write(root / f"review-{label}.json", proof)
    private_policy = state / "policies.sqlite3"
    before_publish = fixture.pin(private_policy)
    with signer(keys, registry) as (port, calls):
        def arguments(review, *, mode="target", session=fixture.SESSION, run_id=run, where=state, digest=None):
            return ["publish", "--state", where, "--run", run_id, "--session", session,
                    "--reviewed-selection", review, "--review-sha256", digest or fixture.pin(review),
                    "--signer", sys.executable, f"--signer-arg={HERE / 'fixture_signer.py'}",
                    f"--signer-arg={port}", f"--signer-arg={mode}"]

        def publish(label, args, exit_code=0, reason=None):
            return invoke(root, label, "publisher", state, registry, fixture.SIGN_AT, args, exit_code, reason)

        denied = invoke(root, "actual_no_current_approval", "publisher", opening.LOCAL_STATE, "-", fixture.SIGN_AT,
                        arguments(cases["approved"], run_id="0" * 64, where=opening.LOCAL_STATE), 2,
                        "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")
        wrong_target = publish("unrelated_actual_historical_target", arguments(cases["real_but_historical"]),
                               2, "02_OPEN_ORIGINAL_TARGET_OR_VERSION_DRIFT")
        wrong_hash = publish("wrong_input_digest", arguments(cases["approved"], digest="2" * 64),
                             2, "OPENING_FILE_DIGEST_DRIFT")
        wrong_session = publish("wrong_session", arguments(cases["approved"], session="2026-12-08"),
                                2, "02_OPEN_BATCH_MISSING_INCOMPLETE_OR_WRONG_VERSION")
        missing = publish("missing_arguments", ["publish", "--state", state, "--run", run], 2,
                          "02_OPEN_PUBLISH_ARGUMENTS_REQUIRED")
        empty = publish("legal_empty", arguments(cases["legal_empty"]))
        assert empty["status"] == "NO_TARGET" and empty["reason"] == "COMPLETE_EMPTY" and "envelope" not in empty
        assert not calls
        publisher_failure = publish("signer_failure", arguments(cases["approved"], mode="failed"),
                                    2, "02_OPEN_LOCAL_SIGNER_FAILED")
        malformed = publish("signer_malformed", arguments(cases["approved"], mode="malformed"),
                            2, "02_OPEN_LOCAL_SIGNER_INVALID_SIGNATURE")
        wrong_signer = publish("signer_wrong_role", arguments(cases["approved"], mode="market"),
                               2, "OPEN_INPUT_SIGNATURE_INVALID")
        signed = publish("signed", arguments(cases["approved"]))
        assert signed["status"] == "SIGNED_TARGET" and len(signed["envelope"]["signature"]) == 128
        producer = signed["envelope"]["producer_id"]
        canonical, _ = fixture.document([sources.TARGET, producer, signed["envelope"]["payload"]])
        digest = sha256(canonical.encode()).hexdigest()
        before_drift = registry.read_bytes()
        try:
            authority_drift = publish("actual_approval_file_changed_while_signing",
                                      arguments(cases["approved"], mode="drift"),
                                      2, "OPENING_FILE_DIGEST_DRIFT")
        finally:
            registry.write_bytes(before_drift)
        assert calls == [("market", digest), ("target", digest), ("drift", digest)], calls
        assert fixture.pin(private_policy) == before_publish
        envelope = fixture.write(root / "envelope-for-native03.json", signed["envelope"])
        receiver_args = ["register", "--state", state, "--run", run, "--session", fixture.SESSION,
                         "--role", sources.TARGET, "--envelope", envelope]
        registered = invoke(root, "actual03_registered", "receiver", state, registry, "2026-12-07T14:29:04Z",
                            receiver_args, 0)
        assert registered["status"] == "registered" and registered["receipt"]["target_id"] == signed["target_id"]
        first_version = fixture.pin(private_policy)
        reopened = invoke(root, "actual03_replayed_after_reopen", "receiver", state, registry, "2026-12-07T14:29:05Z",
                          receiver_args, 0)
        assert reopened == {"status": "replayed", "receipt": registered["receipt"]}
        assert fixture.pin(private_policy) == first_version
    assert protected == {str(x): fixture.pin(x) for x in files}
    return {"status": "NATIVE_02_CLI_ED25519_SIGNED_NATIVE_03_REGISTERED_AND_REOPENED",
            "original_authorization_negative": denied,
            "isolated_rejections": [wrong_target, wrong_hash, wrong_session, missing, publisher_failure, malformed, wrong_signer, authority_drift],
            "legal_empty": empty, "sender_state_read_only": True, "edge_signer_canonical_sha256": digest,
            "cli_loaded_from_applied_canonical": fixture.pin(Path(adapter.__file__)) == fixture.pin(HERE / "managed_open_target.py"),
            "native_02_signed_target_id": signed["target_id"], "original_02_producer_id": producer,
            "original_03_registered_and_reopened": registered["receipt"], "canonical_sha256_unchanged": protected,
            "canonical_module": CANONICAL, "signature_keys_persisted": 0, "network_outside_loopback": 0, "production_writes": 0,
            "orders_sent": 0}


if __name__ == "__main__":
    if sys.argv[1] in {"child", "native-child"}:
        raise SystemExit(child(*sys.argv[2:6], sys.argv[6:], canonical=sys.argv[1] == "native-child"))
    label = sys.argv[1]
    CANONICAL = sys.argv[2:] == ["--canonical"]
    assert CANONICAL or len(sys.argv) == 2
    output = HERE / label
    assert output.parent == HERE and output.name.startswith("run-")
    output.mkdir()
    print(fixture.write(output / "RESULT.json", verification(output)))
