"""Bind a dated 05 receipt to the original catalog release and its separate approval."""

import argparse
from datetime import date
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent


def load(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


intake = load("dated_close_intake", HERE.parent / "ingest.py")
release = load("native_close_publisher",
               intake.PORTAL / "close_catalog_immutable_release_candidate/publish_current_05.py")
CLOSE, PREPARE, PROJECT = intake.close05, intake.prepare, intake.native.PROJECT
need, stamp = release.require, release.instant
PRIVATE_CONTROLLER = "00000000-0000-0000-0000-000000000001"


def read_ref(path, sha=None):
    body, binding = intake.bytes_with_ref(path)
    need(sha is None or binding["sha256"] == sha, "DATED_PUBLISH_INPUT_SHA_MISMATCH")
    return json.loads(body), binding


def bound_record(binding):
    body, actual = read_ref(Path(binding["path"]), binding["sha256"])
    need(actual == binding, "DATED_PUBLISH_BOUND_INPUT_DRIFT")
    return body


def verified_source(session, record, *, control):
    expected = "ISOLATED_CONTROL_ONLY" if control else "LOCAL_05_PROPOSAL_READY_FOR_REVIEW"
    need(record["status"] == expected and record["session"] == session.isoformat()
         and record["publication"] is False and record["formal_database_write"] is False
         and record["operator_grant_created"] is False, "DATED_PUBLISH_INTAKE_SCOPE_OR_SESSION_MISMATCH")
    incoming = record["inputs"]
    receipt = Path(incoming["receipt"]["path"])
    scope = incoming["controller_scope"]
    spec, current, _ = intake.validate(session, receipt.parent, Path(scope["path"]), scope["sha256"],
                                      incoming["receipt"]["sha256"], control=control)
    need(incoming == current, "DATED_PUBLISH_ORIGINAL_SOURCE_MIXED_OR_CHANGED")
    grant_ref = record["proposed_grant"]
    grant = bound_record(grant_ref)
    batch = record["batch_id"]
    prefix = "control-close" if control else "sharadar-close"
    need(batch == f"{prefix}-{session:%Y%m%d}-{spec['receipt']['sha256'][:16]}"
         and grant == {"batches": {batch: spec}}, "DATED_PUBLISH_GRANT_DIFFERS_FROM_ORIGINAL_SOURCE")
    intake_prepared = bound_record(record["original_05_proposal_result"])
    need(intake_prepared["status"] == "CLOSE_AUTHORITY_APPEND_PROPOSAL_ORIGINAL_CLI_INSPECTED"
         and intake_prepared["source_batch_document"] == grant_ref and intake_prepared["batch_id"] == batch
         and intake_prepared["scope"] == spec["scope"]
         and intake_prepared["publication"] is False and intake_prepared["formal_database_write"] is False
         and intake_prepared["operator_grant_created"] is False, "DATED_PUBLISH_INTAKE_NATIVE_PREPARATION_MISMATCH")
    return spec, intake_prepared


def new_session(day, baseline, *, control):
    if not control:
        need(all(day > observed for item in baseline["batches"].values() if item["scope"] == CLOSE.ACTUAL
                 for observed in item["dates"]), "DATED_PUBLISH_OLD_OR_ALREADY_CATALOGED_SESSION")


def target_scope(target, audit, *, control):
    need(audit == audit.resolve() and audit.is_relative_to(release.HERE) and audit != release.HERE,
         "PUBLISH_AUDIT_OUTSIDE_CANDIDATE")
    if control:
        need(target == target.resolve() and target.is_dir() and target.is_relative_to(release.HERE)
             and target != release.HERE and not target.is_relative_to(audit) and not audit.is_relative_to(target),
             "DATED_PUBLISH_PRIVATE_TARGET_REQUIRED")
    else:
        need(target == release.SOURCE, "DATED_PUBLISH_CANONICAL_TARGET_REQUIRED")


def evaluate(session, incoming, prepared_ref, target, audit, verified_at, *, control, recovering=False):
    target_scope(target, audit, control=control)
    record = bound_record(incoming)
    spec, intake_prepared = verified_source(session, record, control=control)
    prepared_path, _ = release.checked(prepared_ref)
    need(prepared_path.parent.parent == release.PREPARER and prepared_path.name == "RESULT.json",
         "PUBLISH_UNBOUND_ORIGINAL_PROPOSAL_RESULT")
    stage = bound_record(prepared_ref)
    need(stage["source_batch_document"] == record["proposed_grant"]
         and stage["original"] == intake_prepared["original"]
         and stage["existing_proofs_unchanged"] == intake_prepared["existing_proofs_unchanged"]
         and stage["proposed_proof"] == intake_prepared["proposed_proof"],
         "DATED_PUBLISH_ACCEPTED_PREPARATION_DIFFERS_FROM_INTAKE")
    prepared = release.proposal(prepared_path)
    if recovering:
        pending, module, catalog, preserved, added, merged = release.recovery_pair(target, prepared, audit)
        old_catalog = Path(pending["old_catalog"]["path"])
    else:
        _, old_catalog, module, catalog, preserved, added, merged = release.validated(target, prepared, control)
    new_session(session.isoformat(), release.read(old_catalog), control=control)
    need(added == [record["batch_id"]] and merged["batches"][added[0]] == spec
         and prepared["scope"] == spec["scope"], "DATED_PUBLISH_CATALOG_DIFFERS_FROM_ORIGINAL_SOURCE")
    proof = prepared["new_proof"]
    source_received = stamp(proof["source_received_at"])
    cutoff = release.now()
    need(source_received <= stamp(record["as_of"]) <= stamp(verified_at) <= stamp(cutoff),
         "DATED_PUBLISH_PREVIEW_CLOCK_INVALID")
    replay = release.cli(module, "inspect", added[0], cutoff, control=control)
    need(replay == {"exit": 0, "body": proof}, "DATED_PUBLISH_ORIGINAL_PROOF_REPLAY_FAILED")
    bindings = {
        "session": session.isoformat(), "batch_id": added[0], "scope": spec["scope"],
        "intake_result_sha256": incoming["sha256"], "original_proposal_result_sha256": prepared_ref["sha256"],
        "original_source": record["inputs"], "grant_sha256": record["proposed_grant"]["sha256"],
        "old_code_sha256": prepared["old_module"]["sha256"], "old_catalog_sha256": prepared["old_catalog"]["sha256"],
        "candidate_code_sha256": release.ref(module)["sha256"], "candidate_catalog_sha256": release.ref(catalog)["sha256"],
        "target": str(target), "audit": str(audit),
    }
    return {"status": "ISOLATED_CONTROL_CONFIRMATION_REQUIRED" if control else
            "PREVIEW_READY_CONTROLLER_CONFIRMATION_REQUIRED", "source_received_at": source_received.isoformat(),
            "follow_verified_at": verified_at, "publish_bindings": bindings, "intake_result": incoming,
            "original_proposal_result": prepared_ref, "preserved_batches": preserved,
            "formal_published": False, "registered": False, "restarted": False}, prepared


def preview(session, intake_path, intake_sha, target, audit, label, *, control):
    target_scope(target, audit, control=control)
    need(re.fullmatch(r"preview-[A-Za-z0-9][A-Za-z0-9._-]*", label), "DATED_PUBLISH_FRESH_PREVIEW_LABEL_REQUIRED")
    need(not audit.exists(), "DATED_PUBLISH_NEW_PREVIEW_REQUIRES_FRESH_AUDIT")
    root = intake_path.parent
    need(intake_path.name == "RESULT.json" and root.name.startswith("run-")
         and (root.is_relative_to(intake.HERE) if control else root.parent == intake.HERE),
         "DATED_PUBLISH_INTAKE_RESULT_PATH_REQUIRED")
    record, incoming = read_ref(intake_path, intake_sha)
    _, prior = verified_source(session, record, control=control)
    registry = CLOSE.authority()
    new_session(session.isoformat(), registry, control=control)
    current_catalog, _ = PREPARE.active_authority(PREPARE.MODULE, PREPARE.MODULE.read_bytes())
    need(prior["original"] == {"module": release.ref(PREPARE.MODULE), "authority": release.ref(current_catalog)},
         "DATED_PUBLISH_INTAKE_BASELINE_STALE")
    out = HERE / label
    out.mkdir(mode=0o700)
    # Use the original PREPARER and its original output location. The publisher's path guard remains unchanged.
    prepared_ref = PREPARE.prepare(Path(record["proposed_grant"]["path"]), record["batch_id"], release.now(), control)
    data, _ = evaluate(session, incoming, prepared_ref, target, audit, release.now(), control=control)
    path = out / "PREVIEW.json"
    intake.native.document(path, data)
    return {"preview": release.ref(path), **data}


def publish(session, preview_path, preview_sha, approval, approval_sha, controller, *, control):
    need(preview_path.parent.parent == HERE and preview_path.name == "PREVIEW.json",
         "DATED_PUBLISH_RECORDED_PREVIEW_REQUIRED")
    data, preview_ref = read_ref(preview_path, preview_sha)
    bindings = data["publish_bindings"]
    target, audit = Path(bindings["target"]), Path(bindings["audit"])
    expected_controller = PRIVATE_CONTROLLER if control else intake.CONTROLLER
    need(controller == expected_controller and bindings["session"] == session.isoformat()
         and bindings["scope"] == (CLOSE.CONTROL if control else CLOSE.ACTUAL),
         "DATED_PUBLISH_SESSION_OR_CONTROLLER_MISMATCH")
    need(approval.is_relative_to(PROJECT) and approval != preview_path
         and (approval.is_relative_to(HERE) if control else not approval.is_relative_to(HERE)),
         "DATED_PUBLISH_SEPARATE_CONTROLLER_APPROVAL_REQUIRED")
    recovery = (audit / "PRE_SWITCH.json").is_file()

    def recheck(*, recovering=False):
        need(release.ref(preview_path) == preview_ref, "DATED_PUBLISH_RECORDED_PREVIEW_CHANGED")
        fresh, prepared = evaluate(session, data["intake_result"], data["original_proposal_result"], target, audit,
                                   data["follow_verified_at"], control=control, recovering=recovering)
        need(fresh == data, "DATED_PUBLISH_APPROVED_PREVIEW_CHANGED")
        return prepared

    authorization = release.confirmation(data, approval, approval_sha, controller, stamp(release.now()))
    prepared = recheck(recovering=recovery)
    if recovery:
        need(release.ref(approval) == authorization, "PUBLISH_APPROVED_ORIGINAL_SOURCE_CHANGED")
        return release.complete_readback(target, prepared, audit, authorization, recovered=True)

    def latest():
        recheck()
        need(release.ref(approval) == authorization, "PUBLISH_APPROVED_ORIGINAL_SOURCE_CHANGED")

    return release.switch_pair(target, prepared, audit, release.now(), allow_private_control=control,
                               verify_unchanged=latest, authorization=authorization)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    pre = sub.add_parser("preview")
    pre.add_argument("--intake", type=Path, required=True)
    pre.add_argument("--intake-sha256", required=True)
    pre.add_argument("--label", required=True)
    pre.add_argument("--target", type=Path, default=release.SOURCE)
    pre.add_argument("--audit", type=Path, required=True)
    action = sub.add_parser("publish")
    action.add_argument("--preview", type=Path, required=True)
    action.add_argument("--preview-sha256", required=True)
    action.add_argument("--approval", type=Path, required=True)
    action.add_argument("--approval-sha256", required=True)
    action.add_argument("--controller", required=True)
    for option in (pre, action):
        option.add_argument("--session", type=date.fromisoformat, required=True)
        option.add_argument("--control", action="store_true")
    args = parser.parse_args()
    try:
        if args.operation == "preview":
            data = preview(args.session, args.intake, args.intake_sha256, args.target, args.audit, args.label,
                           control=args.control)
        else:
            data = publish(args.session, args.preview, args.preview_sha256, args.approval, args.approval_sha256,
                           args.controller, control=args.control)
    except (ValueError, OSError, KeyError, TypeError) as error:
        print(json.dumps({"status": "REJECTED", "reason": str(error)}, ensure_ascii=False))
        return 2
    print(json.dumps(data, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
