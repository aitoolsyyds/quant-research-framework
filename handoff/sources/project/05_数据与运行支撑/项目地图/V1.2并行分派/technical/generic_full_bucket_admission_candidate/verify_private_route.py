"""Exercise the exact posting rules against private, deliberately synthetic evidence."""

from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import FunctionType

import preflight as probe


def bind_globals(function, **overrides):
    return FunctionType(function.__code__, function.__globals__ | overrides)


def rejection(case, label):
    try:
        case()
    except ValueError as error:
        assert label in str(error), str(error)
    else:
        raise AssertionError(f"Missing expected rejection: {label}")
    return label


def check():
    evidence, _, partition, days, declared = probe.frozen()
    sys.path.insert(0, str(probe.COLLECTOR))
    try:
        post = probe.load_module(probe.COLLECTOR / "post.py", "_price265_whole_bucket_original_post")
    finally:
        sys.path.pop(0)
    snapshot = post.S.snapshot(probe.FORMAL)
    assert post.changes(probe.FORMAL, snapshot, []) == ([], {})
    actual = probe.calculate()
    assert not actual["already_official_bucket"] and actual["missing_natives"] and actual["formal_bucket_credit_increment"] == 0
    assert actual["candidate_frozen_samples"] == sum(map(len, declared.values()))
    n = next(n for n in days if not declared[n])
    assert n in days and not declared[n]
    evidence.original.validate_counts(
        {"structure": {"mode": "full", "expected": 316, "checked": 316, "differences": 0},
         "numeric": {"mode": "prespecified_sample", "expected": 0, "checked": 0, "differences": 0}},
        316, 0,
    )
    first, = [r for r in actual["verified_candidate_owners"] if r["native"] == 107907]
    membership_negatives = [
        rejection(lambda: probe.validate_membership(evidence, days, [first, first]), "DUPLICATE_NATIVE_OR_ACTIVE_OUTPUT"),
        rejection(lambda: probe.validate_membership(evidence, days, [first | {"native": -1}]), "FOREIGN_NATIVE_IN_BUCKET"),
    ]
    job_2010 = evidence.original.doc(partition["year_scope"])["jobs"]
    first_job, = (r for r in job_2010 if r["native"] == first["native"])
    membership_negatives.append(rejection(
        lambda: probe.validate_target(evidence, first["native"], days[first["native"]][1:], first_job),
        "WRONG_FROZEN_NATIVE_TARGET",
    ))

    with TemporaryDirectory(prefix="synthetic_transaction_", dir=probe.HERE) as directory:
        private = Path(directory)
        accepted = private / "accepted"
        accepted.mkdir()
        certificate = accepted / (probe.SCOPE + ".json")
        record = {
            "scope_id": probe.SCOPE, "year": "2010", "bucket": 3, "keys": partition["keys"],
            "natives": partition["native_years"], "prespecified_cases": 56, "finite_arithmetic_cases": 48,
            "states": {"SYNTHETIC_ONLY": partition["keys"]}, "full_scope_partition_sha256": evidence.digest(partition),
        }
        body = record | {
            "status": "COMPLETE_TECH265_BUCKETYEAR_STRUCTURE_AND_PRESPECIFIED_SAMPLES_VERIFIED",
            "synthetic_fixture": True, "all_keys_independent_arithmetic": False, "accepted_usable_factor_definitions": 0,
            "full_history_complete": False, "efficacy_authorized": False, "effects": False,
            "full_scope_partition": partition, "full_scope_manifest": evidence.pin(probe.FULL),
        }
        certificate.write_text(json.dumps(body))
        record["evidence"] = evidence.pin(certificate)

        def private_artifact(ref):
            post.need(ref["path"] == str(certificate) and evidence.pin(certificate) == ref,
                      "TEST_PRIVATE_EVIDENCE_VERSION_DRIFT")
            return certificate

        verify = bind_globals(post.verify_record, HERE=private, checked=private_artifact)
        changes = bind_globals(post.changes, verify_record=verify)
        added, planned = changes(private, snapshot, [record])
        assert added == [probe.SCOPE] and planned[post.L.INDEX] == snapshot["raw"][post.L.INDEX]
        old_progress = json.loads(snapshot["raw"][post.L.PROGRESS])
        new_progress = json.loads(planned[post.L.PROGRESS])
        assert {k: v for k, v in new_progress.items() if k != post.AXIS} == {
            k: v for k, v in old_progress.items() if k != post.AXIS
        }
        assert planned[post.L.EVENTS].startswith(snapshot["raw"][post.L.EVENTS])
        assert changes(private, {"raw": planned}, [record]) == ([], {})
        wrong_hash = record | {"full_scope_partition_sha256": "0" * 64}
        transaction_negatives = [
            rejection(lambda: changes(private, snapshot, [record, record]), "DUPLICATE_SCOPE_INPUT"),
            rejection(lambda: changes(private, snapshot, [wrong_hash]), "EXACT_FULLSCOPE_PARTITION_BINDING"),
        ]
        drifted = deepcopy(planned)
        matching, = (event for event in planned[post.L.EVENTS].splitlines()
                     if json.loads(event).get("event") == post.EVENT and json.loads(event)["scope_id"] == probe.SCOPE)
        event = json.loads(matching)
        event["prespecified_cases"] -= 1
        drifted[post.L.EVENTS] = planned[post.L.EVENTS].replace(matching, json.dumps(event).encode(), 1)
        transaction_negatives.append(rejection(
            lambda: changes(private, {"raw": drifted}, []), "PRIOR_TECHNICAL_EVIDENCE_DRIFT",
        ))
        certificate.write_text(json.dumps(body | {"synthetic_version_changed": True}))
        transaction_negatives.append(rejection(
            lambda: changes(private, snapshot, [record]), "TEST_PRIVATE_EVIDENCE_VERSION_DRIFT",
        ))
    after = post.S.snapshot(probe.FORMAL)
    assert after == snapshot
    return {
        "status": "PASS_PRIVATE_TRANSACTION_RULES_ACTUAL_SCOPE_PENDING",
        "production_writer_or_lock_called": False, "official_three_files_unchanged": True,
        "actual_scope_can_post": False, "actual_full_scope_missing_natives": len(actual["missing_natives"]),
        "original_zero_sample_structure_valid": True,
        "synthetic_new_scope_exactly_once_and_replay_noop": True,
        "synthetic_other_axes_and_index_preserved": True,
        "tested_rejections": membership_negatives + transaction_negatives,
    }


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    print(json.dumps(check(), ensure_ascii=False, indent=2))
