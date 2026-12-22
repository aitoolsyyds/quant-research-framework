"""Generate scheduler MONTH61 check argv and one reusable registry entry from approved policy metadata."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

import check

PYTHON = check.PROJECT.parent/".venv-qlib/bin/python"
ENTRY = check.HERE/"check.py"
SCOPE_PATTERN = check.SCOPE.pattern
COMPARISON_CLASS = "month61_comparison"


def pin(path, expected=None):
    raw = path.read_bytes()
    digest = sha256(raw).hexdigest()
    check.require(expected is None or digest == expected, f"REGISTRATION_SOURCE_CODE_DRIFT:{path.name}")
    return dict(path=str(path), bytes=len(raw), sha256=digest)


def build(scope, policy_path, policy_sha, entry_sha, inventory_sha, *, preflight=False):
    bucket, year = check.slot_of(scope)
    check.require(policy_path == policy_path.resolve() and policy_path.suffix == ".json"
                  and policy_path.is_relative_to(check.ADAPTERS), "REGISTRATION_D_POLICY_PATH")
    producer = check.load_producer(entry_sha, inventory_sha)
    policy_ref, policy = producer.config(policy_path, policy_sha, execution=not preflight)
    _,_,axis,prepared,selection = producer.month_controls(policy,bucket,year,execution=not preflight)
    check.require(axis["overlay_keys"] == 0, "UNRESOLVED_OVERLAY_RESULTS_CANNOT_BE_ADOPTED")
    out_root = check.ADAPTERS/"runs"/scope
    prefix = [str(PYTHON),"-B","-u",str(ENTRY)]
    command = [*prefix,"annual",scope,str(policy_path),policy_sha,str(out_root),entry_sha,inventory_sha]
    # Same registry entry for every authorized annual scope under this policy.
    registry = dict(role="check", argv_prefix=prefix, cwd=str(check.ADAPTERS),
                    tail_regex=["annual",SCOPE_PATTERN,re.escape(str(policy_path)),policy_sha,
                                re.escape(str(out_root.parent))+"/"+SCOPE_PATTERN,entry_sha,inventory_sha],
                    pins=[pin(PYTHON),pin(ENTRY),pin(check.VALIDATION/"validate.py",check.VALIDATE_SHA),
                          pin(check.B108,check.B108_SHA),pin(check.ADAPTERS/"entry.py",entry_sha),
                          pin(check.ADAPTERS/"inventory.py",inventory_sha)], checkpoint_safe=False,
                    output_schema="validator_receipt_v1",
                    limits=dict(rss_bytes=check.CAP["rss"],threads=2,output_bytes=check.CAP["output"],timeout_seconds=7200))
    return dict(schema_version=1,stage=check.STAGE,efficacy_authorized=False,preflight_only=preflight,
                production_policy_enabled=policy["execution_enabled"],scope=scope,
                prepared=prepared, expected=selection["expected_ready"], formal_keys=axis["expected_keys"],
                formal_key_sha256=axis["expected_key_sha256"], output=str(out_root),
                check_command=command, registry=registry, check_resource_class=COMPARISON_CLASS,
                resource_class_spec=dict(lane="comparison",rss_bytes=check.CAP["rss"],threads=2,
                                         output_bytes=check.CAP["output"]),
                inputs=[policy_ref,prepared,selection["expected_ready"],selection["input_acceptance"],selection["oracle_scope"]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preflight",action="store_true")
    parser.add_argument("scope")
    parser.add_argument("policy",type=Path)
    parser.add_argument("policy_sha")
    parser.add_argument("entry_sha")
    parser.add_argument("inventory_sha")
    args=parser.parse_args()
    print(json.dumps(build(args.scope,args.policy,args.policy_sha,args.entry_sha,args.inventory_sha,
                           preflight=args.preflight),ensure_ascii=False,sort_keys=True))


if __name__ == "__main__":
    sys.exit(main())
