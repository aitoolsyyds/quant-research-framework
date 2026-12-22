"""Replay the CLI through a real local signer and original isolated 03 receivers."""
from contextlib import ExitStack, redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
ORIGINAL = ENGINE / "domains/data_support/managed_open_market.py"
CANDIDATE = ORIGINAL if "--canonical" in sys.argv[1:] else HERE / "managed_open_market.py"
sys.path[:0] = [str(ENGINE), str(HERE.parent / "managed_open_market_publisher_candidate")]

import verify_canonical_publisher as fixture
from domains.user_config import managed_increment
from performance import instant

sources = fixture.sources
opening = fixture.opening
replay = fixture.replay
native = fixture.native
SESSION = fixture.SESSION

SIGNER_CODE = """from pathlib import Path
import sys
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
mode, marker, key = sys.argv[1:]
with Path(marker).open("a") as stream:
    stream.write(mode + "\\n")
if mode == "fail":
    print("private-stderr-marker", file=sys.stderr)
    raise SystemExit(3)
if mode == "short":
    print("ab" * 63)
    raise SystemExit(0)
if mode == "extra":
    print("12" * 64 + " xyz")
    raise SystemExit(0)
message = sys.stdin.buffer.read()
print(Ed25519PrivateKey.from_private_bytes(Path(key).read_bytes()).sign(message).hex())
"""


def load():
    spec = spec_from_file_location("domains.data_support._managed_open_market_cli_candidate", CANDIDATE)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(root):
    candidate = load()
    protected = [ORIGINAL, native.REGISTRY, ENGINE / "local/policies.sqlite3",
                 Path(sources.__file__), Path(managed_increment.__file__)]
    pins = {path: fixture.digest(path) for path in protected}
    state, prior, plan, run, target = fixture.setup(root / "private", cap="100")
    prior_body = fixture.read(prior)
    calendar_rebound = prior_body["calendar"] != native.registry()["calendar"]
    prior_body["calendar"] = native.registry()["calendar"]
    prior = fixture.write(state.parent / "authority-with-current-calendar.json", prior_body)
    keys = {role: Ed25519PrivateKey.generate() for role in (sources.TARGET, sources.MARKET, candidate.SOURCE_ROLE)}
    registry = fixture.make_authority(state.parent, prior, run, keys)
    no_feed = fixture.make_authority(state.parent, prior, run, keys, with_feed=False)
    ref = fixture.source_case(state.parent, run, target, keys, "approved")
    wrong_receiver = fixture.source_case(state.parent, run, target, keys, "wrong_ingestor_key")
    source_path = replay.PROJECT / ref["path"]
    control = {"control_registry": registry, "control_sha": fixture.digest(registry)}
    active = control
    clock = instant("2026-12-04T21:00:03Z")
    original_approval = sources.run_approval
    original_store = replay.shared_store
    marker = root / "signer-invocations.txt"
    path = root / "private-signer.py"
    path.write_text(SIGNER_CODE)
    own = root / "approved-test-key"
    wrong = root / "unapproved-test-key"
    own.write_bytes(keys[sources.MARKET].private_bytes_raw())
    wrong.write_bytes(keys[sources.TARGET].private_bytes_raw())
    own.chmod(0o600)
    wrong.chmod(0o600)
    source_before = fixture.digest(source_path)

    def scoped_approval(state_path, run_id, **supplied):
        if state_path == state and not supplied.get("control_registry"):
            supplied = active
        return original_approval(state_path, run_id, **supplied)

    def private_store(db):
        assert db.resolve().is_relative_to(root)
        store = original_store(db)
        store.clock = lambda: clock
        return store

    def invoke(arguments, status, reason=None):
        output = StringIO()
        with redirect_stdout(output):
            assert candidate.main(arguments) == status
        result = json.loads(output.getvalue())
        if reason:
            assert result == {"status": "rejected", "reason": reason}, result
        return result

    def args(source=ref, mode="valid", key=own, executable=sys.executable):
        return ["publish", "--state", str(state), "--run", run, "--session", SESSION, "--target", target,
                "--source-receipt", source["path"], "--source-sha256", source["sha256"],
                "--signer", executable, *(f"--signer-arg={part}" for part in (path, mode, marker, key))]

    missing_run = args()
    missing_run[missing_run.index("--state") + 1] = str(opening.LOCAL_STATE)
    missing_run[missing_run.index("--run") + 1] = "0" * 64
    refusals = {"real_registry_no_current_run": invoke(missing_run, 2, "OPEN_INPUT_NO_APPROVED_CURRENT_RUN")}

    with ExitStack() as stack:
        for module in (candidate, sources, opening, managed_increment):
            stack.enter_context(patch.object(module, "CONTROL_DIR", root))
        stack.enter_context(patch.object(sources, "run_approval", scoped_approval))
        stack.enter_context(patch.object(replay, "now", lambda: clock))
        stack.enter_context(patch.object(replay, "shared_store", private_store))
        opening.admit(state, plan, plan_sha256=fixture.digest(plan), approved_registry_path=registry,
                      registry_sha256=control["control_sha"])
        clock = instant("2026-12-07T14:29:02Z")
        target_doc = fixture.read(state.parent / "02-target.json")
        target_receipt = sources.register(state, run, SESSION, sources.TARGET,
                                          fixture.signed(sources.TARGET, "private-02", target_doc, keys[sources.TARGET]),
                                          **control)["receipt"]
        clock = instant(fixture.SIGN_AT)

        active = {"control_registry": no_feed, "control_sha": fixture.digest(no_feed)}
        refusals["close_only_grant"] = invoke(args(), 2, "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
        active = control
        probe = invoke(["probe", "--state", str(state), "--run", run], 0)
        assert probe["status"] == "approved_05_open_market_publisher"
        refusals["altered_source_digest"] = invoke(args(ref | {"sha256": "0" * 64}), 2, "OPENING_FILE_DIGEST_DRIFT")
        refusals["forged_source_signature"] = invoke(args(wrong_receiver), 2, "OPEN_INPUT_SIGNATURE_INVALID")
        required = args()
        del required[required.index("--source-receipt"):required.index("--source-receipt") + 2]
        refusals["no_source_receipt"] = invoke(required, 2, "05_OPEN_PUBLISH_ARGUMENTS_REQUIRED")
        clock = instant("2026-12-07T14:36:00Z")
        refusals["past_expiry_before_execution"] = invoke(args(), 2, "05_OPEN_PUBLICATION_OUTSIDE_EXECUTABLE_WINDOW")
        clock = instant(fixture.SIGN_AT)
        assert not marker.exists()
        refusals["relative_signer"] = invoke(args(executable="python3"), 2, "05_OPEN_SIGNER_EXECUTABLE_REQUIRED")
        refusals["malformed_hex"] = invoke(args(mode="short"), 2, "05_OPEN_SIGNER_INVALID_OUTPUT")
        refusals["extra_output"] = invoke(args(mode="extra"), 2, "05_OPEN_SIGNER_INVALID_OUTPUT")
        refusals["nonzero_no_stderr_leak"] = invoke(args(mode="fail"), 2, "05_OPEN_SIGNER_COMMAND_FAILED")
        refusals["unapproved_05_key"] = invoke(args(key=wrong), 2, "OPEN_INPUT_SIGNATURE_INVALID")

        package = invoke(args(), 0)
        assert package["status"] == "SIGNED_MARKET" and package["target_receipt_id"] == target_receipt["receipt_id"]
        assert package["signed_source_receipt_sha256"] == ref["sha256"]
        assert package["envelope"]["payload"]["quotes"] == {
            fixture.SECURITY: {"raw_open": "100", "executable_quantity": "50"}}
        assert len(bytes.fromhex(package["envelope"]["signature"])) == 64
        _, _, publishers, _ = original_approval(state, run, **control)
        approved_public_key = publishers["publishers"][sources.MARKET]["public_key"]
        clock = instant("2026-12-07T14:30:04Z")
        market = sources.register(state, run, SESSION, sources.MARKET, package["envelope"], **control)
        assert market["status"] == "registered"
        assert market["receipt"]["target_receipt_id"] == target_receipt["receipt_id"]
        assert market["receipt"]["received_at"] == "2026-12-07T14:30:04Z"
        pair = sources.read_pair(state, run, SESSION, target, clock.isoformat(), **control)
        assert pair["market_receipt_id"] == market["receipt"]["receipt_id"]
        assert pair["market"]["source_record_sha256"] == ref["sha256"]
        clock = instant("2026-12-07T14:30:05Z")
        execution = managed_increment.receive(state, run, SESSION, target, **control)
        assert execution["status"] == "admitted"
        assert execution["receipt"]["open_input_receipts"]["market_receipt_id"] == market["receipt"]["receipt_id"]
        assert managed_increment.receive(state, run, SESSION, target, **control) == {
            "status": "replayed", "receipt": execution["receipt"]}
        refusals["stale_book_after_execution"] = invoke(args(), 2, "OPEN_INPUT_STALE_OR_WRONG_BOOK")
        invoked = marker.read_text().splitlines()
        assert invoked == ["short", "extra", "fail", "valid", "valid"]

    assert source_before == fixture.digest(source_path)
    assert pins == {path: fixture.digest(path) for path in protected}
    return {"status": "PASS_PRIVATE_05_OPEN_PUBLISH_CLI_TO_ORIGINAL_03", "fixture_scope": sources.CONTROL,
            "old_fixture_calendar_rebound_to_current_original": calendar_rebound,
            "candidate_sha256": fixture.digest(CANDIDATE), "canonical_module": CANDIDATE == ORIGINAL, "command_signer_invocations": invoked,
            "probe": probe, "refusals": refusals, "private_approved_ed25519_public_key": approved_public_key,
            "published": package, "03_registered": market,
            "03_execution": execution, "03_replay_same_receipt": True,
            "protected_paths_unchanged": {str(path): value for path, value in pins.items()},
            "formal_writes": 0, "live_orders": 0, "external_calls": 0}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="private-cli-", dir=HERE) as work:
        result = main(Path(work))
    print(json.dumps(result, ensure_ascii=False, indent=2))
