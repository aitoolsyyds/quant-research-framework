"""Validate an append-only 05 authority proposal through the original close CLI."""

import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import mkdtemp


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SOURCE = ENGINE / "domains/data_support"
MODULE = SOURCE / "close_batches.py"
AUTHORITY_PATH_LITERAL = re.compile(r'^AUTHORITY = HERE / "(close_batch_authority(?:\.[0-9a-f]{64})?\.json)"$', re.MULTILINE)
AUTHORITY_LITERAL = re.compile(r'^AUTHORITY_SHA = "([0-9a-f]{64})"$', re.MULTILINE)
BATCH_ID = re.compile(r"[A-Za-z0-9._-]+")
BATCH_FIELDS = {"scope", "receipt", "payload", "dates", "tickers", "corrections", "calendar_version"}
LICENSED = "licensed_provider_observation"
CONTROL = "isolated_synthetic_test_only"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(body):
    return sha256(body).hexdigest()


def reference(path):
    body = path.read_bytes()
    return {"path": str(path), "bytes": len(body), "sha256": digest(body)}


def write(path, body):
    with path.open("xb") as target:
        target.write(body)
    need(path.read_bytes() == body, "CLOSE_AUTHORITY_CANDIDATE_WRITE_DRIFT")


def active_authority(module, body):
    code = body.decode()
    matching = AUTHORITY_PATH_LITERAL.findall(code)
    need(len(matching) == 1, "CLOSE_AUTHORITY_ACTIVE_CATALOG_PATH_INVALID")
    name = matching[0]
    authority = module.parent / name
    need(authority.resolve() == authority and authority.is_file(), "CLOSE_AUTHORITY_ACTIVE_CATALOG_IDENTITY_INVALID")
    raw = authority.read_bytes()
    actual = digest(raw)
    need(AUTHORITY_LITERAL.findall(code) == [actual]
         and name in ("close_batch_authority.json", f"close_batch_authority.{actual}.json"),
         "CLOSE_AUTHORITY_ORIGINAL_PAIR_HASH_MISMATCH")
    return authority, raw


def inspect(module, batch_id, cutoff, *, control=False):
    args = [sys.executable, "-B", str(module), "inspect", "--as-of", cutoff, "--batch-id", batch_id]
    if control:
        args.append("--control")
    scope = os.environ | {"PYTHONPATH": os.pathsep.join((str(ENGINE), str(PORTAL)))}
    completed = subprocess.run(args, cwd=ENGINE, env=scope, capture_output=True, check=False, text=True, timeout=40)
    return completed.returncode, json.loads(completed.stdout)


def prepare(grant, batch_id, cutoff, control):
    need(grant.resolve() == grant and grant.is_relative_to(PROJECT) and grant.is_file(),
         "CLOSE_AUTHORITY_REQUIRES_EXISTING_PROJECT_INPUT")
    need(BATCH_ID.fullmatch(batch_id), "CLOSE_AUTHORITY_BATCH_ID_INVALID")
    old_module = MODULE.read_bytes()
    authority, old_authority = active_authority(MODULE, old_module)
    current = json.loads(old_authority)
    grant_body = grant.read_bytes()
    spec = json.loads(grant_body)["batches"][batch_id]
    need(set(spec) == BATCH_FIELDS and spec["scope"] == (CONTROL if control else LICENSED),
         "CLOSE_AUTHORITY_WRONG_BATCH_FIELDS_OR_PROOF_SCOPE")
    need(batch_id not in current["batches"], "CLOSE_AUTHORITY_EXISTING_BATCH_ID_PRESERVED")
    proposal = current | {"batches": current["batches"] | {batch_id: spec}}
    registry_body = (json.dumps(proposal, ensure_ascii=False, indent=2) + "\n").encode()
    new_sha = digest(registry_body)
    filename = f"close_batch_authority.{new_sha}.json"
    code, path_changes = AUTHORITY_PATH_LITERAL.subn(f'AUTHORITY = HERE / "{filename}"', old_module.decode())
    code, changed = AUTHORITY_LITERAL.subn(f'AUTHORITY_SHA = "{new_sha}"', code)
    need(path_changes == changed == 1, "CLOSE_AUTHORITY_EXPECTED_ONE_ORIGINAL_PATH_AND_DIGEST")

    path = Path(mkdtemp(prefix="proposal-", dir=HERE)).resolve()
    new_module, new_registry = path / MODULE.name, path / filename
    write(new_module, code.encode())
    write(new_registry, registry_body)
    preserved = {}
    for existing_id in current["batches"]:
        exit_old, old = inspect(MODULE, existing_id, cutoff)
        exit_new, new = inspect(new_module, existing_id, cutoff)
        need(exit_old == exit_new == 0 and old == new, "CLOSE_AUTHORITY_EXISTING_NATIVE_PROOF_CHANGED")
        preserved[existing_id] = old
    exit_code, candidate = inspect(new_module, batch_id, cutoff, control=control)
    need(exit_code == 0 and candidate["batch_id"] == batch_id and candidate["scope"] == spec["scope"],
         "CLOSE_AUTHORITY_ORIGINAL_CANDIDATE_REFUSED:" + json.dumps(candidate, ensure_ascii=False))
    if control:
        denied_exit, denied = inspect(new_module, batch_id, cutoff)
        need(denied_exit == 2 and denied["reason"] == "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED",
             "CLOSE_AUTHORITY_CONTROL_BECAME_VISIBLE_TO_PRODUCTION_SCOPE")
    need(authority.read_bytes() == old_authority and MODULE.read_bytes() == old_module
         and grant.read_bytes() == grant_body,
         "CLOSE_AUTHORITY_CANONICAL_RELEASE_CHANGED_DURING_READ")
    result = {
        "status": "CLOSE_AUTHORITY_APPEND_PROPOSAL_ORIGINAL_CLI_INSPECTED",
        "source_batch_document": reference(grant), "scope": spec["scope"], "batch_id": batch_id,
        "original": {"authority": reference(authority), "module": reference(MODULE)},
        "proposal": {"authority": reference(new_registry), "module": reference(new_module)},
        "existing_proofs_unchanged": preserved, "proposed_proof": candidate,
        "publication": False, "formal_database_write": False, "operator_grant_created": False,
    }
    receipt = path / "RESULT.json"
    write(receipt, (json.dumps(result, ensure_ascii=False, indent=2) + "\n").encode())
    return reference(receipt)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--grant", type=Path, required=True)
    cli.add_argument("--batch-id", required=True)
    cli.add_argument("--as-of", default=datetime.now(timezone.utc).isoformat())
    cli.add_argument("--control", action="store_true")
    options = cli.parse_args()
    grant = options.grant if options.grant.is_absolute() else PROJECT / options.grant
    print(json.dumps(prepare(grant, options.batch_id, options.as_of, options.control), ensure_ascii=False))
