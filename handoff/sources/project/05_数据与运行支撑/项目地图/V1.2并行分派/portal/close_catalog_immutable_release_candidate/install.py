"""Validate and atomically install an inspected 05 pair in a private target."""
from argparse import ArgumentParser
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
from tempfile import mkstemp

from verify import (HERE, MODULE, PATH_LINE, PIN_LINE, PORTAL, SOURCE, cli, code_pair, digest,
                    now, put, ref, require)

LICENSED = "licensed_provider_observation"
CONTROL = "isolated_synthetic_test_only"
PREPARER = PORTAL / "close_authority_release_candidate"
VERSION_NAME = re.compile(r"close_batch_authority\.[0-9a-f]{64}\.json")


def scoped(path):
    return path.is_relative_to(HERE) or path.is_relative_to(PREPARER)


def regular(path):
    require(path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1,
            "INSTALL_EXPECTED_PRIVATE_REGULAR_FILE")
    return path


def checked(binding):
    path = Path(binding["path"])
    require(path.is_absolute() and path == path.resolve() and scoped(path), "INSTALL_PROPOSAL_OUTSIDE_REVIEW_SCOPE")
    body = regular(path).read_bytes()
    require(len(body) == binding["bytes"] and digest(body) == binding["sha256"], "INSTALL_STAGED_BYTES_CHANGED")
    return path, body


def proposal(path):
    require(path == path.resolve() and scoped(path), "INSTALL_PROPOSAL_OUTSIDE_REVIEW_SCOPE")
    data = json.loads(regular(path).read_bytes())
    if "original" in data:
        require(data["status"] == "CLOSE_AUTHORITY_APPEND_PROPOSAL_ORIGINAL_CLI_INSPECTED"
                and data["publication"] is False and data["formal_database_write"] is False
                and data["operator_grant_created"] is False, "INSTALL_PROPOSAL_STATUS_INVALID")
        return {
            "old_module": data["original"]["module"], "old_catalog": data["original"]["authority"],
            "new_module": data["proposal"]["module"], "new_catalog": data["proposal"]["authority"],
            "added": [data["batch_id"]], "scope": data["scope"],
            "old_proofs": data["existing_proofs_unchanged"], "new_proof": data["proposed_proof"],
        }
    require(data["published"] is False, "INSTALL_PROPOSAL_STATUS_INVALID")
    return {
        "old_module": data["active_code"], "old_catalog": data["active_catalog"],
        "new_module": data["proposed_module"], "new_catalog": data["immutable_proposed_catalog"],
        "added": data["new_batch_ids"], "preserved": data["preserved_batch_ids"],
    }


def validated(target, receipt, allow_control):
    original = regular(target / MODULE.name)
    baseline = original.read_bytes()
    old_path, old_pin = PATH_LINE.findall(baseline.decode()), PIN_LINE.findall(baseline.decode())
    require(len(old_path) == len(old_pin) == 1, "INSTALL_BASE_PIN_AMBIGUOUS")
    require(Path(receipt["old_module"]["path"]) == MODULE
            and ref(MODULE) == receipt["old_module"]
            and digest(baseline) == receipt["old_module"]["sha256"]
            and len(baseline) == receipt["old_module"]["bytes"], "INSTALL_BASE_CODE_NOT_PREPARED")
    require(old_path[0] == "close_batch_authority.json" or VERSION_NAME.fullmatch(old_path[0]),
            "INSTALL_BASE_CATALOG_NAME_INVALID")
    old_file = regular(target / old_path[0])
    old_bytes = old_file.read_bytes()
    require(Path(receipt["old_catalog"]["path"]) == SOURCE / old_file.name
            and ref(SOURCE / old_file.name) == receipt["old_catalog"]
            and digest(old_bytes) == old_pin[0] == receipt["old_catalog"]["sha256"], "INSTALL_BASE_CATALOG_NOT_PREPARED")

    prepared_file, new_bytes = checked(receipt["new_catalog"])
    prepared_module, new_module = checked(receipt["new_module"])
    require(prepared_module.name == MODULE.name and prepared_module.parent == prepared_file.parent,
            "INSTALL_PROPOSAL_PAIR_LAYOUT_INVALID")
    require(prepared_file.name == f"close_batch_authority.{digest(new_bytes)}.json" and prepared_file.name != old_file.name,
            "INSTALL_CATALOG_FILENAME_NOT_UNIQUE_HASH")
    require(new_module == code_pair(baseline.decode(), prepared_file.name, digest(new_bytes)).encode(),
            "INSTALL_MODULE_CHANGED_BEYOND_CATALOG_PATH_OR_HASH")

    old, new = map(json.loads, (old_bytes, new_bytes))
    existing = old["batches"].keys()
    added = new["batches"].keys() - existing
    require(bool(added) and added == set(receipt["added"])
            and existing <= new["batches"].keys()
            and all(new["batches"][key] == old["batches"][key] for key in existing)
            and {key: value for key, value in new.items() if key != "batches"}
                == {key: value for key, value in old.items() if key != "batches"}
            and set(receipt.get("preserved", existing)) == existing, "INSTALL_CATALOG_NOT_EXACT_APPEND")
    require(all(old["batches"][key]["scope"] == LICENSED for key in existing),
            "INSTALL_BASE_HAS_UNTRUSTED_SCOPE")
    scopes = {new["batches"][key]["scope"] for key in added}
    require(scopes <= ({LICENSED, CONTROL} if allow_control else {LICENSED}),
            "INSTALL_CONTROL_OR_UNTRUSTED_BATCH_REFUSED")
    require("scope" not in receipt or scopes == {receipt["scope"]}, "INSTALL_RECEIPT_SCOPE_DIFFERS")
    return original, old_file, prepared_module, prepared_file, sorted(existing), sorted(added), new


def fsync_dir(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def sibling_bytes(destination, body, permission):
    descriptor, filename = mkstemp(prefix=f".{destination.name}.", dir=destination.parent)
    path = Path(filename)
    try:
        with os.fdopen(descriptor, "wb") as data:
            os.fchmod(data.fileno(), permission)
            data.write(body)
            data.flush()
            os.fsync(data.fileno())
        yield path
    finally:
        path.unlink(missing_ok=True)


def install_catalog(destination, body, permission):
    with sibling_bytes(destination, body, permission) as path:
        try:
            os.link(path, destination)
        except FileExistsError:
            require(regular(destination).read_bytes() == body, "INSTALL_IMMUTABLE_CATALOG_COLLISION")
    fsync_dir(destination.parent)
    require(regular(destination).read_bytes() == body, "INSTALL_IMMUTABLE_CATALOG_READBACK_CHANGED")


def install(target, audit, receipt_path, allow_control, stop_before_switch):
    require(target == target.resolve() and target.is_relative_to(HERE) and target != HERE and target.is_dir(),
            "INSTALL_PRIVATE_TARGET_REQUIRED")
    require(audit == audit.resolve() and audit.is_relative_to(HERE) and not audit.is_relative_to(target)
            and not target.is_relative_to(audit), "INSTALL_SEPARATE_PRIVATE_AUDIT_DIRECTORY_REQUIRED")
    audit.mkdir(exist_ok=False)
    prepared = proposal(receipt_path)
    lock_path = target / ".install-private.lock"
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "r+") as lock:
        lock_stat = os.fstat(lock.fileno())
        require(stat.S_ISREG(lock_stat.st_mode) and lock_stat.st_nlink == 1, "INSTALL_PRIVATE_LOCK_NOT_EXCLUSIVE_FILE")
        fcntl.flock(lock, fcntl.LOCK_EX)
        old, old_catalog, module, catalog, preserved, added, body = validated(target, prepared, allow_control)
        old_snapshot, old_catalog_snapshot = ref(old), ref(old_catalog)
        receipt_snapshot = ref(receipt_path)
        proof_at = now()
        old_proofs = {key: cli(old, "inspect", key, proof_at) for key in preserved}
        require(all(value["exit"] == 0 for value in old_proofs.values()), "INSTALL_NATIVE_OLD_PRECHECK_FAILED")
        pending_old = {key: cli(module, "inspect", key, proof_at) for key in preserved}
        pending_new = {key: cli(module, "inspect", key, proof_at,
                                control=body["batches"][key]["scope"] == CONTROL) for key in added}
        put(audit / "NATIVE_PRECHECK.json", {"at": proof_at, "old": old_proofs,
                                            "candidate_old": pending_old, "candidate_added": pending_new})
        require(old_proofs == pending_old and all(value["exit"] == 0 for value in pending_new.values()),
                "INSTALL_NATIVE_PROPOSED_PRECHECK_FAILED")
        if "old_proofs" in prepared:
            require({key: value["body"] for key, value in old_proofs.items()} == prepared["old_proofs"]
                    and [value["body"] for value in pending_new.values()] == [prepared["new_proof"]],
                    "INSTALL_NATIVE_PREPARER_PROOF_DRIFT")
        installed_catalog = target / catalog.name
        _, catalog_bytes = checked(prepared["new_catalog"])
        _, module_bytes = checked(prepared["new_module"])
        install_catalog(installed_catalog, catalog_bytes, stat.S_IMODE(old_catalog.stat().st_mode))
        (audit / "PREVIOUS_MODULE.py").write_bytes(old.read_bytes())
        pending_file = audit / "PRE_SWITCH.json"
        put(pending_file, {
            "status": "IMMUTABLE_CATALOG_STAGED_PRIVATE_CODE_NOT_SWITCHED", "at": now(), "old_code": old_snapshot,
            "old_catalog": old_catalog_snapshot, "staged_catalog": ref(installed_catalog),
            "candidate_module": ref(module), "receipt": receipt_snapshot, "native_old": old_proofs,
            "native_candidate_old": pending_old, "native_candidate_added": pending_new,
            "registration_attempted": False, "restart_attempted": False,
        })
        if stop_before_switch:
            os.kill(os.getpid(), signal.SIGSTOP)
        require(ref(old) == old_snapshot and ref(old_catalog) == old_catalog_snapshot
                and ref(receipt_path) == receipt_snapshot and installed_catalog.read_bytes() == catalog_bytes,
                "INSTALL_STATE_CHANGED_BEFORE_ATOMIC_SWITCH")
        with sibling_bytes(old, module_bytes, stat.S_IMODE(old.stat().st_mode)) as staged:
            os.replace(staged, old)
        fsync_dir(target)
        require(old.read_bytes() == module_bytes and ref(old_catalog) == old_catalog_snapshot,
                "INSTALL_ATOMIC_SWITCH_READBACK_MISMATCH")
        current_old = {key: cli(old, "inspect", key, proof_at) for key in preserved}
        current_new = {key: cli(old, "inspect", key, proof_at,
                                control=body["batches"][key]["scope"] == CONTROL) for key in added}
        require(current_old == old_proofs and current_new == pending_new, "INSTALL_POST_SWITCH_NATIVE_PROOF_DRIFT")
        result = audit / "RESULT.json"
        put(result, {
            "status": "PRIVATE_ATOMIC_MODULE_SWITCH_READ_BACK", "at": now(), "module": ref(old),
            "immutable_catalog": ref(installed_catalog), "previous_catalog": ref(old_catalog),
            "previous_module_audit_copy": ref(audit / "PREVIOUS_MODULE.py"), "pre_switch": ref(pending_file),
            "original_proofs_identical": current_old == old_proofs, "new_proofs_identical": current_new == pending_new,
            "registration_attempted": False, "restart_attempted": False, "production_write": False,
        })
    return ref(result)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--target", type=Path, required=True)
    parser.add_argument("--audit", type=Path, required=True)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--allow-isolated-control", action="store_true")
    parser.add_argument("--test-stop-before-switch", action="store_true", help="Pause the private process before atomic switch.")
    args = parser.parse_args()
    try:
        result = install(args.target.absolute(), args.audit.absolute(), args.prepared.absolute(),
                         args.allow_isolated_control, args.test_stop_before_switch)
    except (ValueError, OSError, TypeError, KeyError) as exc:
        print(json.dumps({"status": "REJECTED", "reason": str(exc)}, ensure_ascii=False))
        raise SystemExit(2) from exc
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
