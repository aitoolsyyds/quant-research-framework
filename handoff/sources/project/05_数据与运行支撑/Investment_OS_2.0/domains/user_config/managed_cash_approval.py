"""Review and register a cash opening approved in the original native chat."""
import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys

HERE = Path(__file__).resolve().parent
DATA = next(path for path in HERE.parents if path.name == "05_数据与运行支撑")
CASE = DATA / "项目地图/V1.2并行分派/portal/current_opening_authority_review_candidate"
REVIEW = CASE / "canonical_cash_approval_candidate/reviews"
DONOR = CASE / "approval_release_candidate"
DONOR_SHA256 = {
    "issuer.py": "1885d1cf4cb0188ccf9b6b5648e80cef427d48141f0bc650d90eb72dcbb9636c",
    "provenance_v2.py": "b375f2ab2b39c7b4470a429d7e1c51d576ef0e95b2661f7ef787f6cc1f850560",
}
for filename, digest in DONOR_SHA256.items():
    source = DONOR / filename
    if source.resolve() != source or sha256(source.read_bytes()).hexdigest() != digest:
        raise ValueError("CASH_APPROVAL_REVIEWED_DEPENDENCY_CHANGED")
sys.path.insert(0, str(DONOR))
from issuer import io
from provenance_v2 import presentation, verify_native_read_only
from domains.user_config import managed_cash_proposal as proposal, managed_close as native
from domains.user_config import managed_opening as opening, managed_registry_release as registry, replay
from domains.user_config import managed_open_approval_scope as execution
from domains.user_config.store import ACCOUNT
from performance import document, instant, require


def digest_file(path):
    return sha256(path.read_bytes()).hexdigest()


def artifact(output, name, ref):
    require(set(ref) == {"path", "sha256"} and native.DIGEST.fullmatch(ref["sha256"]),
            "CASH_APPROVAL_ARTIFACT_REFERENCE_REQUIRED")
    path = replay.PROJECT / ref["path"]
    require(output == output.resolve() and path == output / f"{name}-{ref['sha256']}.json",
            "CASH_APPROVAL_PROPOSAL_PATH_NOT_CANONICAL")
    data = opening.pinned_json(path, ref["sha256"])
    require(sha256(document(data)[0].encode() + b"\n").hexdigest() == ref["sha256"],
            "CASH_APPROVAL_ARTIFACT_NOT_CANONICAL")
    return data


def cash_application(output, ref):
    application = artifact(output, "application", ref)
    require(application["schema"] == proposal.APP_SCHEMA and application["scope"] == native.CURRENT
            and application["input_origin"] == "canonical_portal_state"
            and application["bundle"]["status"] == proposal.STATUS
            and application["purpose"] == "cash_opening_only" and application["publishers"] is None,
            "CASH_APPROVAL_REQUIRES_CANONICAL_CASH_PROPOSAL")
    return application


def opening_application(output, ref):
    application = artifact(output, "application", ref)
    if application.get("purpose") == "cash_opening_only":
        return cash_application(output, ref)
    require(application["schema"] == proposal.APP_SCHEMA and application["scope"] == native.CURRENT
            and application["input_origin"] == "canonical_portal_state" and application["bundle"]["status"] == proposal.STATUS
            and application["purpose"] == "opening_execution" and isinstance(application["publishers"], dict)
            and isinstance(application["open_01_evidence"], dict), "OPEN_EXECUTION_CANONICAL_PROPOSAL_REQUIRED")
    return application


def recheck_materials(store, db, scope, at, output, app_ref, application):
    """Use the proposal's exact builder and replace the file emitter with pinned reads."""
    require(artifact(output, "application", app_ref) == application, "CASH_APPROVAL_PROPOSAL_READBACK_CHANGED")
    _, status, selection = proposal.selected_inputs_at(store, db, scope, at)
    require(status == "ready_for_proposal", "CASH_APPROVAL_PORTAL_INPUTS_UNAVAILABLE")
    plan_ref = application["bundle"]["plan"]
    source_ref = application["bundle"]["unapproved_registration_fields"]["opening_admission"]["settlement_source"]
    refs = {"application": app_ref, "plan": plan_ref, "settlement": source_ref}
    source = artifact(output, "settlement", source_ref)
    require(source["first_decision_schedule"] == selection["schedule"]
            and source["first_decision_at"] == selection["first_decision_at"]
            and source["portal_draft"] == selection["binding"]["portal_draft"]
            and source["effective_calendar_sha256"] == selection["binding"]["calendar_sha256"],
            "CASH_APPROVAL_SCHEDULE_OR_DRAFT_CHANGED")
    recorded_at = application["created_at"]
    recording = output / f"recording.{document(selection)[1]}.json"
    expected_recording = {"selection_sha256": document(selection)[1], "created_at": recorded_at}
    require(io["regular"](recording).read_bytes() == document(expected_recording)[0].encode(),
            "CASH_APPROVAL_ORIGINAL_RECORDING_CHANGED")
    require(instant(selection["binding"]["window"]["baseline_close_at"]) <= instant(recorded_at) <= instant(at)
            < instant(selection["first_decision_at"]), "CASH_APPROVAL_OUTSIDE_REVIEW_CLOCK")

    def readback(directory, name, expected):
        actual = {"settlement": source, "application": application}.get(name)
        if actual is None:
            actual = artifact(directory, name, refs[name])
        require(actual == expected, "CASH_APPROVAL_PROPOSAL_READBACK_CHANGED")
        return refs[name]

    proposal.materials(output, selection, recorded_at, application["input_origin"], emit=readback)
    return selection


def derived_execution(base, cash_ref, selection, origin, publishers_ref, evidence_ref, at):
    binding = selection["binding"]
    require(document(origin)[1] == binding["calendar_sha256"], "OPEN_EXECUTION_CALENDAR_CHANGED")
    window = {"session_date": base["first_session"], "decision_at": selection["first_decision_at"],
              "open_at": binding["window"]["first_open_at"], "close_at": binding["window"]["first_close_at"]}
    review = execution.bind(origin, base["bundle"]["unapproved_registration_fields"], base["run_id"],
                            window, publishers_ref, evidence_ref, at)
    return base | {"purpose": "opening_execution", "publishers": publishers_ref, "open_01_evidence": evidence_ref,
                   "opening_execution_window": window, "execution_review": review, "cash_application": cash_ref}


def checked_application(store, db, at, app_ref):
    application = opening_application(proposal.OUTPUT, app_ref)
    if application["purpose"] == "cash_opening_only":
        recheck_materials(store, db, application["policy_scope"], at, proposal.OUTPUT, app_ref, application)
        return application
    base_ref = application["cash_application"]
    base = cash_application(proposal.OUTPUT, base_ref)
    selection = recheck_materials(store, db, base["policy_scope"], at, proposal.OUTPUT, base_ref, base)
    expected = derived_execution(base, base_ref, selection, native.registry()["calendar"],
                                 application["publishers"], application["open_01_evidence"], at)
    require(application == expected, "OPEN_EXECUTION_APPLICATION_BINDING_CHANGED")
    return application


def prepare_execution(cash_ref, publishers_ref, evidence_ref):
    """Create only the extended unapproved application for the same frozen cash run."""
    require(publishers_ref is not None and evidence_ref is not None, "OPEN_EXECUTION_REAL_ROLE_INPUTS_REQUIRED")
    store = replay.shared_store(opening.LOCAL_STATE / "policies.sqlite3")
    with store.transaction() as db:
        _, versions = native.registry_versions(db)
        base = cash_application(proposal.OUTPUT, cash_ref)
        require(known_release(versions, base) is None, "OPEN_EXECUTION_EXISTING_CASH_APPROVAL_CANNOT_BE_EXTENDED")
        at = store.now()
        selection = recheck_materials(store, db, base["policy_scope"], at, proposal.OUTPUT, cash_ref, base)
        application = derived_execution(base, cash_ref, selection, native.registry()["calendar"], publishers_ref, evidence_ref, at)
    ref = proposal.artifact(proposal.OUTPUT, "application", application)
    return {"status": "awaiting_native_human_approval", "run_id": application["run_id"], "application": ref,
            "application_sha256": document(application)[1], "presentation": presentation(application, document(application)[1])}


def signed_row(application, proof):
    require(proof["kind"] == registry.NATIVE_PROOF, "CASH_APPROVAL_REAL_NATIVE_PROOF_REQUIRED")
    entry = application["bundle"]["unapproved_registration_fields"]
    require(instant(application["created_at"]) <= instant(proof["authorized_at"])
            < instant(application["first_decision_at"]), "CASH_APPROVAL_AUTHORIZATION_CLOCK_INVALID")
    row = entry | {"opening_admission": entry["opening_admission"] | {"authorized_at": proof["authorized_at"]},
        "approval_release": {"owner": application["owner"], "application_sha256": document(application)[1],
                             "purpose": application["purpose"], "source": proof}}
    if application["purpose"] == "opening_execution":
        row.update(open_input_publishers=application["publishers"], open_01_evidence=application["open_01_evidence"],
                   opening_execution_window=application["opening_execution_window"])
    registry.validate_new_approval(application["run_id"], row, native.CURRENT)
    return row


def review_at(store, db, at, app_ref, evidence, expected_session):
    """Recheck all live bindings in the sole controller's transaction at installation time."""
    application = checked_application(store, db, at, app_ref)
    proof = verify_native_read_only(evidence, application, document(application)[1],
                                    expected_session=expected_session, at=at)
    return application, signed_row(application, proof)


def present(app_ref):
    """Return the exact human review text for the still-current cash proposal."""
    store = replay.shared_store(opening.LOCAL_STATE / "policies.sqlite3")
    with store.transaction() as db:
        application = checked_application(store, db, store.now(), app_ref)
    digest = document(application)[1]
    return {"status": "awaiting_native_human_approval", "application_sha256": digest,
            "presentation": presentation(application, digest)}


def known_release(versions, application):
    run, owner = application["run_id"], application["owner"]
    for digest, (path, current) in versions.items():
        if run in current["runs"]:
            old = current["runs"][run]
            require(old.get("approval_release", {}).get("application_sha256") == document(application)[1]
                    and old["approval_release"]["owner"] == owner
                    and old["approval_release"]["purpose"] == application["purpose"],
                    "CASH_APPROVAL_EXISTING_RUN_CONFLICT")
            return {"status": "already_published_read_only", "registry": {
                    "path": path.relative_to(replay.PROJECT).as_posix(), "sha256": digest}}
        require(not any(row.get("approval_release", {}).get("owner") == owner for row in current["runs"].values()),
                "CASH_APPROVAL_OPENING_OWNER_ALREADY_USED")
    return None


def next_registry(previous, baseline_sha, previous_sha, run, row):
    require(run not in previous["runs"], "CASH_APPROVAL_EXISTING_RUN_CONFLICT")
    return {"schema": registry.SCHEMA, "scope": previous.get("scope", native.CURRENT),
        "calendar": previous["calendar"], "runs": previous["runs"] | {run: row},
        "release": {"baseline_sha256": baseline_sha, "prior_registry_sha256": previous_sha}}


def private_review_output(directory):
    require(directory == directory.resolve() and directory.is_relative_to(REVIEW.parent) and directory != REVIEW.parent
            and not directory.is_relative_to(opening.LOCAL_STATE)
            and not directory.is_relative_to(native.REGISTRY_RELEASES), "CASH_APPROVAL_STAGE_OUTPUT_NOT_PRIVATE")


@contextmanager
def review_writer(directory):
    private_review_output(directory)
    directory.mkdir(mode=0o700, exist_ok=True)
    with os.fdopen(os.open(directory / ".review-writer.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "r+b") as lock:
        value = os.fstat(lock.fileno())
        require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1, "CASH_APPROVAL_STAGE_LOCK_INVALID")
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def stage_version(directory, formal_catalog, project, value):
    private_review_output(directory)
    raw = document(value)[0].encode() + b"\n"
    digest = sha256(raw).hexdigest()
    name = f"registry.{digest}.json"
    staged = directory / name
    io["install_catalog"](staged, raw, 0o600)
    require(digest_file(staged) == digest, "CASH_APPROVAL_STAGE_READBACK_CHANGED")
    formal_ref = {"path": (formal_catalog / name).relative_to(project).as_posix(), "sha256": digest}
    return {"candidate": {"path": staged.relative_to(project).as_posix(), "sha256": digest},
            "proposed_current": {"schema": registry.POINTER, "registry": formal_ref}, "proposed_trusted_head": digest}


def stage(app_ref, evidence, expected_session, *, expected_head):
    """Read production, write only a review candidate, and never establish trusted authority."""
    head, versions = native.registry_versions()
    app = opening_application(proposal.OUTPUT, app_ref)
    prior = known_release(versions, app)
    if prior is not None:
        return prior
    require(expected_head == head, "CASH_APPROVAL_HEAD_CHANGED")
    require(hasattr(proposal, "selected_inputs_at"), "CASH_APPROVAL_PROPOSAL_REVIEW_INTERFACE_REQUIRED")
    store = replay.shared_store(opening.LOCAL_STATE / "policies.sqlite3")
    with store.transaction() as db:
        review_at(store, db, store.now(), app_ref, evidence, expected_session)
    with review_writer(REVIEW):
        with store.transaction() as db:
            current, now_versions = native.registry_versions(db)
            require(current == expected_head, "CASH_APPROVAL_HEAD_CHANGED")
            application, row = review_at(store, db, store.now(), app_ref, evidence, expected_session)
        value = next_registry(now_versions[current][1], native.REGISTRY_SHA, current, application["run_id"], row)
        staged = stage_version(REVIEW, native.REGISTRY_RELEASES, replay.PROJECT, value)
        with store.transaction() as db:
            require(native.registry_versions(db)[0] == current, "CASH_APPROVAL_HEAD_CHANGED")
            require(review_at(store, db, store.now(), app_ref, evidence, expected_session) == (application, row),
                    "CASH_APPROVAL_EVIDENCE_CHANGED_BEFORE_HANDOFF")
        return {"status": "STAGED_AWAITING_CONTROLLER_TRUSTED_INSTALL", "prior_registry_sha256": current,
                "run_id": application["run_id"], "application_sha256": document(application)[1],
                "current_trusted_head": current,
                "trusted_head_source": {"path": Path(native.__file__).relative_to(replay.PROJECT).as_posix(),
                                        "sha256": digest_file(Path(native.__file__))}, **staged}


def activate(app_ref, evidence, expected_session, *, expected_head):
    """Commit the reviewed registry digest alongside the exact live policy and proposal."""
    store = replay.shared_store(opening.LOCAL_STATE / "policies.sqlite3")
    with replay.transaction(store) as db:
        head, versions = native.registry_versions(db)
        application = opening_application(proposal.OUTPUT, app_ref)
        prior = known_release(versions, application)
        if prior is not None:
            return prior
        require(head == expected_head, "CASH_APPROVAL_HEAD_CHANGED")
        application, row = review_at(store, db, store.now(), app_ref, evidence, expected_session)
        run = application["run_id"]
        registry.validate_new_approval(run, row, native.CURRENT)
        value = next_registry(versions[head][1], native.REGISTRY_SHA, head, run, row)
        payload = document(value)[0].encode() + b"\n"
        digest = sha256(payload).hexdigest()
        catalog = native.REGISTRY_RELEASES
        require(catalog == catalog.resolve(), "CASH_APPROVAL_CATALOG_PATH_INVALID")
        catalog.mkdir(mode=0o700, exist_ok=True)
        path = catalog / f"registry.{digest}.json"
        io["install_catalog"](path, payload, 0o600)
        at = store.now()
        require(review_at(store, db, at, app_ref, evidence, expected_session) == (application, row),
                "CASH_APPROVAL_EVIDENCE_CHANGED_BEFORE_ACTIVATION")
        registry_ref = {"path": path.relative_to(replay.PROJECT).as_posix(), "sha256": digest}
        record = {"version": len(native.activation_records(store, db)) + 1, "registry": registry_ref,
                  "prior_registry_sha256": head, "run_id": run, "application_sha256": document(application)[1],
                  "activated_at": at}
        store.put(db, native.REGISTRY_ACTIVATION, digest, ACCOUNT, record)
        committed_head, committed_versions = native.registry_versions(db)
        require(committed_head == digest and committed_versions[digest][1]["runs"][run] == row,
                "CASH_APPROVAL_ACTIVATION_READBACK_CHANGED")
    _, visible = native.registry_versions()
    require(visible[digest][1]["runs"][run] == row, "CASH_APPROVAL_COMMITTED_READBACK_CHANGED")
    return {"status": "approved_registry_activated", "registry": registry_ref, "run_id": run,
            "application_sha256": record["application_sha256"], "activated_at": at}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--application", required=True, help="Project-relative application file from the native proposal")
    parser.add_argument("--application-file-sha256", required=True)
    parser.add_argument("--native-evidence", type=Path)
    parser.add_argument("--expected-native-session")
    parser.add_argument("--expected-registry-head")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--present", action="store_true", help="Read and render the exact cash proposal for the user's review")
    action.add_argument("--activate", action="store_true", help="Activate the approved registry through the native policy transaction")
    action.add_argument("--prepare-execution", action="store_true", help="Prepare an unapproved execution application from the cash proposal")
    parser.add_argument("--publishers", nargs=2, metavar=("PROJECT_PATH", "SHA256"))
    parser.add_argument("--evidence-01", nargs=2, metavar=("PROJECT_PATH", "SHA256"))
    args = parser.parse_args()
    try:
        app_ref = {"path": args.application, "sha256": args.application_file_sha256}
        if args.prepare_execution:
            require(args.publishers and args.evidence_01, "OPEN_EXECUTION_REAL_ROLE_INPUTS_REQUIRED")
            publisher_ref = dict(zip(("path", "sha256"), args.publishers))
            evidence_ref = dict(zip(("path", "sha256"), args.evidence_01))
            result = prepare_execution(app_ref, publisher_ref, evidence_ref)
        elif args.present:
            result = present(app_ref)
        else:
            require(args.native_evidence is not None and args.native_evidence.is_absolute()
                    and args.native_evidence.resolve() == args.native_evidence
                    and args.native_evidence.is_relative_to(REVIEW.parent), "CASH_APPROVAL_REVIEW_EVIDENCE_PATH_REQUIRED")
            require(args.expected_native_session and args.expected_registry_head, "CASH_APPROVAL_EXPECTED_SESSION_AND_HEAD_REQUIRED")
            evidence = json.loads(io["regular"](args.native_evidence).read_bytes())
            operation = activate if args.activate else stage
            result = operation(app_ref, evidence, args.expected_native_session, expected_head=args.expected_registry_head)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
