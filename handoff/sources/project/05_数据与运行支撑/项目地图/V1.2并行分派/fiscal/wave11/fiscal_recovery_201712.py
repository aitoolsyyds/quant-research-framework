"""Bind the existing isolated fiscal evidence verifier to the December–January pair."""
from functools import cache
from pathlib import Path
from types import FunctionType

import fiscal_recovery_201710 as previous

HOME = Path(__file__).resolve().parent
TASK = "fiscal162.201712.201801"
PERIODS = ("201712", "201801")
KEYS = 753462
ROUTE = "ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201712_201801"
PROOF_SHA = "ff1e4798dd7e8b718d4e50f83bbebb3e50b0a6784d337b22785cbd33555cfead"
PRIOR = previous.PRIOR | {previous.TASK: "wave10/moderator_acceptance/FORMAL_ACCEPTANCE.json"}


def home(target):
    assert target.v1.evidence.CTL.parents[2] in HOME.parents
    return HOME


def verified_body(target, core_key, binding_wire):
    body = scoped_verified_body(target, core_key, binding_wire)
    _, binding, proof, _, _, _, _, _, _ = body
    terminal = previous.common.read_ref(target, binding["terminal"])
    independent = previous.common.read_ref(target, binding["controller_readback"])
    assert Path(binding["terminal"]["path"]) == HOME / "DAILY6_FISCAL_TERMINAL.json"
    assert Path(binding["controller_readback"]["path"]) == HOME / "MODERATOR_TWO_MONTH_INDEPENDENT_READBACK.json"
    assert terminal["scope"] == TASK and terminal["exit_code"] == 0
    assert terminal["original_queue_exit_code"] == 1 and terminal["readback_only_recovered_under_reacquired_flock"]
    assert terminal["verification"] == independent["production_proof"] == binding["verification"]
    assert terminal["verified_parquets"] == independent["parquets"] == 896
    assert independent["keys"] == {month: row["keys"] for month, row in proof["structure"].items()}
    assert independent["independent_samples"] == 5832 and independent["difference_count"] == 0
    return body


# These checks already enforce the native process, prepared inputs, output closure and transaction contract.
scope = previous.__dict__.copy()
scope.update(previous=previous, TASK=TASK, PERIODS=PERIODS, KEYS=KEYS, ROUTE=ROUTE,
             PROOF_SHA=PROOF_SHA, PRIOR=PRIOR, home=home, verified_body=verified_body)
for function in ("pinned_read", "native_phase", "candidate", "accepted_records",
                 "read_ledger", "verify_prior", "changes_for"):
    scope[function] = FunctionType(getattr(previous, function).__code__, scope)
scoped_verified_body = cache(FunctionType(previous.verified_body.__wrapped__.__code__, scope))
candidate = scope["candidate"]
accepted_records = scope["accepted_records"]
read_ledger = scope["read_ledger"]
verify_prior = scope["verify_prior"]
changes_for = scope["changes_for"]
