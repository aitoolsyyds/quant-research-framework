"""Independently read only the fiscal tables already committed by Wave22."""

import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
from time import time_ns

from readiness import HERE, SCOPE, pin, pinned_json, require


ORIGINAL = HERE.with_name("wave20") / "readback_commits.py"


def read_commits(owner, period):
    attempt = HERE / "native_candidate" / owner
    run = attempt / "run-001"
    stage = pin(attempt / "STAGING.json")
    custody = {label: pin(run / name) for label, name in (
        ("admission", "admission.json"), ("native_identity", "compute.identity.json"),
        ("native_launch", "compute.launch.json"),
    )}
    admission, identity, launch = (pinned_json(info) for info in custody.values())
    require(pinned_json(stage)["scope"] == SCOPE
            and admission["staged"] == stage and identity["staged_sha256"] == stage["sha256"]
            and admission["pid"] == identity["ppid"] and launch["pid"] == identity["pid"]
            and admission["lock_inode"] == identity["inherited_lock_inode"] == launch["heavy_lock_inode"]
            and admission["lock_device"] == identity["inherited_lock_device"] == launch["heavy_lock_device"],
            "WAVE22_COMMITTED_OUTPUT_HAS_WRONG_ATTEMPT_OR_LOCK")
    spec = spec_from_file_location("_original_fiscal_commit_verifier", ORIGINAL)
    verifier = module_from_spec(spec)
    spec.loader.exec_module(verifier)
    checked = verifier.read_period(period, preflight=attempt / "STAGING.json", output=run / "output")
    require(checked["frozen_scope"] == stage and pin(attempt / "STAGING.json") == stage,
            "WAVE22_FROZEN_SCOPE_CHANGED_DURING_READBACK")
    return checked | custody | {"attempt": owner, "independent_structure_verifier": pin(ORIGINAL)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period", choices=("201910", "201911"))
    parser.add_argument("--attempt", choices=("attempt-001", "attempt-002"), default="attempt-001")
    args = parser.parse_args()
    result = read_commits(args.attempt, args.period)
    receipt = HERE / f"MODERATOR_{args.period}_COMMITTED_{time_ns()}.json"
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    require(pinned_json(pin(receipt)) == result, "WAVE22_STRUCTURAL_RECEIPT_READBACK_FAILED")
    print(json.dumps({k: v for k, v in result.items() if k != "commit_refs"}, ensure_ascii=False))
    print(receipt)
