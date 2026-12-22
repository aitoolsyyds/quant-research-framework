"""Stage a native cash opening approval for the controller's canonical installation."""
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
    "provenance.py": "3cddd8af86e6a83fce4ff6a6386f12a8d34ce51dce11b599920bb51af887f190",
}
for filename, digest in DONOR_SHA256.items():
    source = DONOR / filename
    if source.resolve() != source or sha256(source.read_bytes()).hexdigest() != digest:
        raise ValueError("CASH_APPROVAL_REVIEWED_DEPENDENCY_CHANGED")
sys.path.insert(0, str(DONOR))
from issuer import io
from provenance import verify_native_read_only
from domains.user_config import managed_cash_proposal as proposal, managed_close as native
from domains.user_config import managed_opening as opening, managed_registry_release as registry, replay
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


def signed_row(application, proof):
    require(proof["kind"] == registry.NATIVE_PROOF, "CASH_APPROVAL_REAL_NATIVE_PROOF_REQUIRED")
    entry = application["bundle"]["unapproved_registration_fields"]
    require(instant(application["created_at"]) <= instant(proof["authorized_at"])
            < instant(application["first_decision_at"]), "CASH_APPROVAL_AUTHORIZATION_CLOCK_INVALID")
    row = entry | {"opening_admission": entry["opening_admission"] | {"authorized_at": proof["authorized_at"]},
        "approval_release": {"owner": application["owner"], "application_sha256": document(application)[1],
                             "purpose": "cash_opening_only", "source": proof}}
    registry._added_approval(application["run_id"], row, native.CURRENT)
    return row


def review_at(store, db, at, app_ref, evidence, expected_session):
    """Recheck all live bindings in the sole controller's transaction at installation time."""
    application = cash_application(proposal.OUTPUT, app_ref)
    recheck_materials(store, db, application["policy_scope"], at, proposal.OUTPUT, app_ref, application)
    proof = verify_native_read_only(evidence, application, document(application)[1],
                                    expected_session=expected_session, at=at)
    return application, signed_row(application, proof)


def current_registry():
    baseline = native.sealed(native.REGISTRY, native.REGISTRY_SHA)
    head, versions = registry.read(native.REGISTRY_RELEASES, replay.PROJECT, native.REGISTRY,
                                   native.REGISTRY_SHA, baseline, native.REGISTRY_TRUSTED_HEAD_SHA, native.CURRENT)
    return head, versions


def known_release(versions, application):
    run, owner = application["run_id"], application["owner"]
    for digest, (path, current) in versions.items():
        if run in current["runs"]:
            old = current["runs"][run]
            require(old.get("approval_release", {}).get("application_sha256") == document(application)[1]
                    and old["approval_release"]["owner"] == owner
                    and old["approval_release"]["purpose"] == "cash_opening_only",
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
    head, versions = current_registry()
    app = cash_application(proposal.OUTPUT, app_ref)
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
            current, now_versions = current_registry()
            require(current == expected_head, "CASH_APPROVAL_HEAD_CHANGED")
            application, row = review_at(store, db, store.now(), app_ref, evidence, expected_session)
        value = next_registry(now_versions[current][1], native.REGISTRY_SHA, current, application["run_id"], row)
        staged = stage_version(REVIEW, native.REGISTRY_RELEASES, replay.PROJECT, value)
        with store.transaction() as db:
            require(current_registry()[0] == current, "CASH_APPROVAL_HEAD_CHANGED")
            require(review_at(store, db, store.now(), app_ref, evidence, expected_session) == (application, row),
                    "CASH_APPROVAL_EVIDENCE_CHANGED_BEFORE_HANDOFF")
        return {"status": "STAGED_AWAITING_CONTROLLER_TRUSTED_INSTALL", "prior_registry_sha256": current,
                "run_id": application["run_id"], "application_sha256": document(application)[1],
                "current_trusted_head": native.REGISTRY_TRUSTED_HEAD_SHA,
                "trusted_head_source": {"path": Path(native.__file__).relative_to(replay.PROJECT).as_posix(),
                                        "sha256": digest_file(Path(native.__file__))}, **staged}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--application", required=True, help="Project-relative application file from the native proposal")
    parser.add_argument("--application-file-sha256", required=True)
    parser.add_argument("--native-evidence", required=True, type=Path)
    parser.add_argument("--expected-native-session", required=True)
    parser.add_argument("--expected-registry-head", required=True)
    args = parser.parse_args()
    try:
        require(args.native_evidence.is_absolute() and args.native_evidence.resolve() == args.native_evidence
                and args.native_evidence.is_relative_to(REVIEW.parent), "CASH_APPROVAL_REVIEW_EVIDENCE_PATH_REQUIRED")
        evidence = json.loads(io["regular"](args.native_evidence).read_bytes())
        result = stage({"path": args.application, "sha256": args.application_file_sha256}, evidence,
                       args.expected_native_session, expected_head=args.expected_registry_head)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": getattr(error, "code", str(error))}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
