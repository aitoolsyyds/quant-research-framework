"""Stage and verify an immutable append-only 05 catalog version in private state."""
from argparse import ArgumentParser
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = HERE.parents[4]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SOURCE = OS / "domains/data_support"
MODULE = SOURCE / "close_batches.py"
BASE = SOURCE / "close_batch_authority.json"
PROPOSAL = PORTAL / "close_authority_release_candidate/proposal-sc9r_2_y/close_batch_authority.json"
ORIGINAL = "sharadar-20261208-052350-original"
CONTROL = "p1-synthetic-20261208-052400-correction"
PATH_LINE = re.compile(r'^AUTHORITY = HERE / "([^"]+)"$', re.MULTILINE)
PIN_LINE = re.compile(r'^AUTHORITY_SHA = "([a-f0-9]{64})"$', re.MULTILINE)
CLI = """
import importlib.util
from pathlib import Path
import sys
path = Path(sys.argv.pop(1))
spec = importlib.util.spec_from_file_location("domains.data_support._isolated_close_release", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
module.main()
"""
LOADED = """
import importlib.util
import json
from pathlib import Path
import sys
path = Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("domains.data_support._isolated_close_running", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
print(json.dumps({"authority": str(module.AUTHORITY), "authority_sha256": module.AUTHORITY_SHA}), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    try:
        proof = module.read(Path(request["state"]), request["as_of"], True, batch=request["batch"])
        response = {"exit": 0, "body": proof}
    except ValueError as error:
        response = {"exit": 2, "body": {"status": "rejected", "reason": str(error)}}
    print(json.dumps(response), flush=True)
"""


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(body):
    return sha256(body).hexdigest()


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": digest(path.read_bytes())}


def now():
    return datetime.now(timezone.utc).isoformat()


def put(path, body):
    path.write_text(json.dumps(body, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def code_pair(source, path_name, expected):
    changed, path_count = PATH_LINE.subn(f'AUTHORITY = HERE / "{path_name}"', source)
    changed, pin_count = PIN_LINE.subn(f'AUTHORITY_SHA = "{expected}"', changed)
    require(path_count == pin_count == 1, "ORIGINAL_NATIVE_PATH_OR_PIN_SHAPE_CHANGED")
    return changed


def stage_append(out, proposal):
    raw_code = MODULE.read_text()
    active_names = PATH_LINE.findall(raw_code)
    require(len(active_names) == 1, "05_ACTIVE_CATALOG_PATH_UNKNOWN")
    active = SOURCE / active_names[0]
    base_bytes = active.read_bytes()
    require(PIN_LINE.findall(raw_code) == [digest(base_bytes)], "05_ACTIVE_CATALOG_PAIR_DRIFT")
    candidate = proposal.read_bytes()
    base_body, merged = map(json.loads, (base_bytes, candidate))
    require({key: value for key, value in base_body.items() if key != "batches"}
            == {key: value for key, value in merged.items() if key != "batches"}
            and merged["batches"].keys() > base_body["batches"].keys()
            and all(merged["batches"][key] == spec for key, spec in base_body["batches"].items()),
            "PROPOSED_AUTHORITY_IS_NOT_APPEND_ONLY")
    output = out / "immutable_catalog_and_module"
    output.mkdir()
    sha = digest(candidate)
    catalog_name = f"close_batch_authority.{sha}.json"
    catalog = output / catalog_name
    catalog.write_bytes(candidate)
    code = output / MODULE.name
    code.write_text(code_pair(raw_code, catalog_name, sha))
    receipt = {
        "published": False, "active_catalog": ref(active), "active_code": ref(MODULE),
        "input_prepared_catalog": ref(proposal), "immutable_proposed_catalog": ref(catalog),
        "proposed_module": ref(code),
        "preserved_batch_ids": sorted(base_body["batches"]),
        "new_batch_ids": sorted(merged["batches"].keys() - base_body["batches"].keys()),
    }
    put(out / "STAGED_PAIR.json", receipt)
    return receipt


def cli(module, operation, batch_id, cutoff, *, state=None, control=False):
    argv = [sys.executable, "-B", "-c", CLI, str(module), operation, "--batch-id", batch_id, "--as-of", cutoff]
    if state is not None:
        argv.extend(["--state", str(state)])
    if control:
        argv.append("--control")
    process = subprocess.run(argv, cwd=OS, capture_output=True, text=True, timeout=30)
    require(process.returncode in (0, 2), f"NATIVE_CLOSE_CLI_FAILED {process.stderr}")
    return {"exit": process.returncode, "body": json.loads(process.stdout)}


def denied(reply, code):
    require(reply == {"exit": 2, "body": {"status": "rejected", "reason": code}}, f"EXPECTED_NATIVE_{code}")


def next_line(child):
    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ)
        require(bool(selector.select(timeout=20)), "OLD_LOADED_PROCESS_NO_RESPONSE")
        return json.loads(child.stdout.readline())


@contextmanager
def loaded(file):
    argv = [sys.executable, "-B", "-u", "-c", LOADED, str(file)]
    with subprocess.Popen(argv, cwd=OS, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            yield child, next_line(child)
        finally:
            child.stdin.close()
            child.wait(timeout=10)


def read_loaded(child, state, cutoff):
    child.stdin.write(json.dumps({"state": str(state), "as_of": cutoff, "batch": ORIGINAL}) + "\n")
    child.stdin.flush()
    return next_line(child)


def verify(out, proposal):
    staged = stage_append(out, proposal)
    active = Path(staged["active_catalog"]["path"])
    require(staged["preserved_batch_ids"] == [ORIGINAL] and staged["new_batch_ids"] == [CONTROL],
            "PRIVATE_TEST_EXPECTED_TRUE_ORIGINAL_AND_ONE_EXISTING_CONTROL")
    baseline_code = MODULE.read_text()
    baseline_bytes = active.read_bytes()
    newer_catalog = Path(staged["immutable_proposed_catalog"]["path"])
    newer_code = Path(staged["proposed_module"]["path"])
    cutoff = now()
    canonical = cli(MODULE, "inspect", ORIGINAL, cutoff)
    require(canonical["exit"] == 0, "REAL_ORIGINAL_05_PROOF_UNAVAILABLE")

    # Each test has a genuine half-published pair. Neither touches canonical files.
    bad = {}
    for name, code, body in (
        ("code_first", code_pair(baseline_code, active.name, digest(newer_catalog.read_bytes())), baseline_bytes),
        ("registry_first", baseline_code, newer_catalog.read_bytes()),
    ):
        folder = out / name
        folder.mkdir()
        (folder / active.name).write_bytes(body)
        module = folder / MODULE.name
        module.write_text(code)
        bad[name] = cli(module, "inspect", ORIGINAL, cutoff)
        denied(bad[name], "CLOSE_BATCH_AUTHORITY_HASH_MISMATCH")

    deployed = out / "isolated_release"
    deployed.mkdir()
    stable_module = deployed / MODULE.name
    stable_module.write_text(baseline_code)
    old_catalog = deployed / active.name
    old_catalog.write_bytes(baseline_bytes)
    state = out / "private_control_store"
    state.mkdir()
    previous = cli(stable_module, "register", ORIGINAL, cutoff, state=state, control=True)
    require(previous["exit"] == 0 and previous["body"]["proof"] == canonical["body"],
            "LICENSED_ORIGINAL_NOT_REGISTERED_IN_PRIVATE_CONTROL")
    old_cutoff = previous["body"]["registered_at"]
    with loaded(stable_module) as (process, base):
        require(base["authority"] == str(old_catalog), "OLD_PROCESS_EXPECTED_BASE")
        old_before = read_loaded(process, state, old_cutoff)
        require(old_before == previous, "OLD_RUNNING_PROCESS_EXPECTED_OLD_PROOF")

        # Already-staged registry appears at a new filename while both old readers
        # and existing files continue to use the original path and original SHA.
        release_json = deployed / newer_catalog.name
        release_json.write_bytes(newer_catalog.read_bytes())
        while_staged = cli(stable_module, "inspect", ORIGINAL, now())
        require(while_staged == canonical and read_loaded(process, state, old_cutoff) == previous,
                "OLD_PROOF_DRIFT_WHILE_IMMUTABLE_CATALOG_STAGED")
        staged_code = deployed / "next-close-module.py"
        staged_code.write_bytes(newer_code.read_bytes())
        os.replace(staged_code, stable_module)
        fresh_packet = cli(stable_module, "inspect", ORIGINAL, now())
        old_after_switch = read_loaded(process, state, old_cutoff)
        require(fresh_packet == canonical and old_after_switch == previous and old_catalog.read_bytes() == baseline_bytes,
                "ATOMIC_MODULE_SWITCH_INTERRUPTED_ORIGINAL_05_PROOF")
        denied(cli(stable_module, "inspect", CONTROL, now()), "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
        require(cli(stable_module, "inspect", CONTROL, now(), control=True)["exit"] == 0,
                "EXISTING_AUTHORIZED_CONTROL_NOT_VISIBLE_TO_NEW_LOADER")

        # Simulate the unsafe ordering by leaving this old runtime alive until
        # a new record really enters its (segregated) SQLite stream.
        new_record = cli(stable_module, "register", CONTROL, now(), state=state, control=True)
        require(new_record["exit"] == 0 and new_record["body"]["append_seq"] == 2,
                "NEW_ISOLATED_CONTROL_NOT_ACTUALLY_REGISTERED")
        loaded_after_new = read_loaded(process, state, old_cutoff)
        denied(loaded_after_new, "CLOSE_BATCH_UNKNOWN")
        fresh_old = cli(stable_module, "read-batch", ORIGINAL, old_cutoff, state=state, control=True)
        require(fresh_old == previous, "NEW_LOADER_CANNOT_REPLAY_ORIGINAL_AS_OF")
        rollback = deployed / "rollback-close-module.py"
        rollback.write_text(baseline_code)
        os.replace(rollback, stable_module)
        bad_rollback = cli(stable_module, "read-batch", ORIGINAL, old_cutoff, state=state, control=True)
        denied(bad_rollback, "CLOSE_BATCH_UNKNOWN")
        recover = deployed / "recover-close-module.py"
        recover.write_bytes(newer_code.read_bytes())
        os.replace(recover, stable_module)
        recovered = cli(stable_module, "read-batch", ORIGINAL, old_cutoff, state=state, control=True)
        require(recovered == previous, "REACTIVATED_IMMUTABLE_CATALOG_DID_NOT_RECOVER_OLD_PROOF")

    require(ref(active) == staged["active_catalog"] and ref(MODULE) == staged["active_code"],
            "CANONICAL_05_PAIR_TOUCHED_DURING_PRIVATE_TEST")
    result = {
        "status": "IMMUTABLE_CATALOG_PUBLISH_PRESERVES_RUNNING_READS_UNTIL_NEW_REGISTRATION",
        "actual_checked_at": now(), "both_half_publish_orders_fail": bad,
        "old_loaded_process": {"pid": process.pid, **base, "can_reopen_at_switch": old_after_switch == previous,
                               "after_real_control_registration": loaded_after_new},
        "actual_licensed_batch_proof_unchanged_before_and_after_switch": fresh_packet == canonical,
        "existing_licensed_batch_original_proof_sha256": digest(
            json.dumps(canonical["body"], sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()),
        "existing_actual_provider_receipt_at": canonical["body"]["source_received_at"],
        "isolated_registration_before_switch": {"append_seq": previous["body"]["append_seq"], "registered_at": old_cutoff},
        "isolated_control_registration_after_switch": {"append_seq": new_record["body"]["append_seq"], "batch": CONTROL,
                                                       "registered_at": new_record["body"]["registered_at"]},
        "fresh_reader_reopens_same_old_asof": fresh_old == previous,
        "rollback_after_new_record": bad_rollback, "same_stream_recovery_after_rollback": recovered == previous,
        "rehearsal_control_became_formal": False, "canonical_files_changed": False, "production_lock_opened": False,
        "formal_db_writes": 0, "external_calls": 0, "source_credential_access": 0,
    }
    put(out / "RESULT.json", result)
    return ref(out / "RESULT.json")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("verify", "stage"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--prepared-catalog", type=Path, default=PROPOSAL)
    args = parser.parse_args()
    out, old = args.output.resolve(), args.prepared_catalog.resolve()
    require(out.is_relative_to(HERE) and out != HERE and old.is_relative_to(PROJECT), "CANDIDATE_SCOPE_REQUIRED")
    out.mkdir(exist_ok=False)
    result = verify(out, old) if args.operation == "verify" else stage_append(out, old)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
