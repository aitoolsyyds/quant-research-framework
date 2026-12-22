"""Exercise the actual release helpers without writing the canonical catalog or ledger."""

import argparse
from datetime import date
import json
from pathlib import Path
import re
import subprocess
import sys


sys.path.insert(0, str(Path(__file__).resolve().parent))
import publication as pub


HERE, native, intake = pub.HERE, pub.release, pub.intake
MARKET_DAY = date.fromisoformat("2026-12-08")
replay = pub.load("previous_intake_reproduction", intake.HERE / "verify.py")


def run(operation, args):
    completed = subprocess.run([sys.executable, "-I", "-B", str(HERE / "publication.py"), operation, *args],
                               check=False, capture_output=True, text=True, timeout=70)
    assert not completed.stderr, completed.stderr
    return completed.returncode, json.loads(completed.stdout)


def rejected(reason, action, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except ValueError as error:
        assert str(error) == reason, (reason, str(error))
        return str(error)
    raise AssertionError(f"EXPECTED_REJECTION_{reason}")


def identity(path):
    info = path.stat()
    return native.ref(path) | {"inode": info.st_ino, "mtime_ns": info.st_mtime_ns}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.label):
        parser.error("Use a new lowercase alphanumeric or hyphenated label")
    label = args.label
    out = HERE / f"verification-{label}"
    out.mkdir(mode=0o700)
    private = native.HERE / f"next-dated-close-{label}"
    private.mkdir(mode=0o700)
    target, audit = private / "target", private / "audit"
    target.mkdir(mode=0o700)
    active_module = target / native.MODULE.name
    canonical_catalog, catalog_bytes = pub.PREPARE.active_authority(native.MODULE, native.MODULE.read_bytes())
    active_module.write_bytes(native.MODULE.read_bytes())
    (target / canonical_catalog.name).write_bytes(catalog_bytes)
    canonical_db = native.OS / "local/data_support/quote_batches.sqlite3"
    untouched = [native.MODULE, canonical_catalog, canonical_db, Path(native.__file__),
                 native.HERE / "install.py", Path(pub.PREPARE.__file__)]
    before = [identity(path) for path in untouched]
    old = [identity(active_module), identity(target / canonical_catalog.name)]

    existing_scope = replay.RETRY / "controller-run-002/AUTHORIZED_SCOPE_READBACK.json"
    exact, actual_refs, _ = intake.validate(MARKET_DAY, replay.RETRY / "attempt-002", existing_scope,
                                            replay.REAL_SCOPE_SHA, replay.REAL_RECEIPT_SHA)
    assert exact == pub.CLOSE.authority()["batches"][replay.OLD_BATCH]
    denied = {"real_old_repeat": rejected("DATED_PUBLISH_OLD_OR_ALREADY_CATALOGED_SESSION", pub.new_session,
                                         MARKET_DAY.isoformat(), pub.CLOSE.authority(), control=False)}
    denied["original_formal_without_authorization"] = rejected("PUBLISH_CANONICAL_REQUIRES_RECHECKED_CONTROLLER_AUTHORIZATION",
                                                               native.switch_pair, native.SOURCE, {},
                                                               private / "no-canonical-audit", native.now())
    assert not (private / "no-canonical-audit").exists()

    incoming = intake.HERE / "run-dispatch-final-control-20261208/RESULT.json"
    first, input_ref = pub.read_ref(incoming)
    old_intake_prepared = Path(first["original_05_proposal_result"]["path"])
    denied["original_scope_unchanged"] = rejected("INSTALL_PROPOSAL_OUTSIDE_REVIEW_SCOPE",
                                                 native.proposal, old_intake_prepared)
    second = native.read(intake.HERE / "run-dispatch-final-control-20261207/RESULT.json")
    mixed = first | {"inputs": first["inputs"] | {"payload": second["inputs"]["payload"]}}
    denied["mixed_payload"] = rejected("DATED_PUBLISH_ORIGINAL_SOURCE_MIXED_OR_CHANGED", pub.verified_source,
                                      MARKET_DAY, mixed, control=True)
    denied["mixed_session"] = rejected("DATED_PUBLISH_INTAKE_SCOPE_OR_SESSION_MISMATCH", pub.verified_source,
                                       date.fromisoformat("2026-12-07"), first, control=True)
    late_args = replay.fixture(out / "late-control", MARKET_DAY, "late")
    late_fields = dict(zip(late_args[::2], late_args[1::2]))
    late_attempt = Path(late_fields["--attempt"])
    late_input = first["inputs"] | {
        "controller_scope": native.ref(Path(late_fields["--scope"])), "receipt": native.ref(late_attempt / "RECEIPT.json"),
    }
    denied["late_receipt"] = rejected("INTAKE_ORIGINAL_RECEIPT_OUTSIDE_WINDOW", pub.verified_source,
                                     MARKET_DAY, first | {"inputs": late_input}, control=True)

    main_args = ["--session", str(MARKET_DAY), "--control"]
    code, staged = run("preview", [*main_args, "--intake", str(incoming), "--intake-sha256", input_ref["sha256"],
                                   "--label", f"preview-{label}", "--target", str(target), "--audit", str(audit)])
    assert code == 0 and staged["status"] == "ISOLATED_CONTROL_CONFIRMATION_REQUIRED", staged
    assert not audit.exists() and [identity(active_module), identity(target / canonical_catalog.name)] == old
    prepared_ref = staged["original_proposal_result"]
    assert Path(prepared_ref["path"]).parent.parent == native.PREPARER
    prepared = native.proposal(Path(prepared_ref["path"]))

    stale = private / "old-target"
    stale.mkdir(mode=0o700)
    older_code = replay.RETRY / "publish-audit-002/PREVIOUS_MODULE.py"
    (stale / native.MODULE.name).write_bytes(older_code.read_bytes())
    denied["real_previous_code_baseline"] = rejected("INSTALL_BASE_CODE_NOT_PREPARED", native.validated,
                                                    stale, prepared, True)
    old_catalog_name, = pub.PREPARE.AUTHORITY_PATH_LITERAL.findall(older_code.read_text())
    (stale / native.MODULE.name).write_bytes(native.MODULE.read_bytes())
    (stale / canonical_catalog.name).write_bytes((native.SOURCE / old_catalog_name).read_bytes())
    denied["real_previous_catalog_baseline"] = rejected("INSTALL_BASE_CATALOG_NOT_PREPARED", native.validated,
                                                       stale, prepared, True)
    denied["control_at_formal_target"] = rejected("DATED_PUBLISH_PRIVATE_TARGET_REQUIRED", pub.target_scope,
                                                 native.SOURCE, audit, control=True)

    preview_ref = staged["preview"]
    approval = out / "CONTROL_APPROVAL.json"
    action = [*main_args, "--preview", preview_ref["path"], "--preview-sha256", preview_ref["sha256"],
              "--approval", str(approval), "--controller", pub.PRIVATE_CONTROLLER, "--approval-sha256"]
    code, refused = run("publish", [*action, "0" * 64])
    assert code == 2 and refused["reason"] == "PUBLISH_CONTROLLER_APPROVAL_FILE_REQUIRED"
    denied["missing_approval"] = refused["reason"]

    accepted = {"schema": "05.current_close.catalog_publish_authorization.v1", "decision": "APPROVE_05_CATALOG_ONLY",
                "publish_bindings": staged["publish_bindings"], "controller_chat_id": pub.PRIVATE_CONTROLLER,
                "controller_native_evidence_ref": "isolated control fixture, no actual authorization",
                "approved_at": native.now(), "registration_authorized_by_this_record": False,
                "service_restart_authorized_by_this_record": False}
    assert not audit.exists()
    native.put(approval, accepted)
    code, refused = run("publish", [*action, "0" * 64])
    assert code == 2 and refused["reason"] == "PUBLISH_CONTROLLER_APPROVAL_SHA_MISMATCH"
    denied["wrong_approval_hash"] = refused["reason"]
    mixed_approval = out / "CONTROL_APPROVAL_WRONG_SESSION.json"
    native.put(mixed_approval, accepted | {"publish_bindings": staged["publish_bindings"] | {"session": "2026-12-07"}})
    wrong_action = [str(mixed_approval) if item == str(approval) else item for item in action]
    code, refused = run("publish", [*wrong_action, native.ref(mixed_approval)["sha256"]])
    assert code == 2 and refused["reason"] == "PUBLISH_WRONG_CONTROLLER_OR_APPROVAL_SCOPE"
    denied["mixed_approval_day"] = refused["reason"]
    assert not audit.exists()

    sealed = [*action, native.ref(approval)["sha256"]]
    code, applied = run("publish", sealed)
    assert code == 0 and applied["canonical"] is False and not applied["registered"] and not applied["restarted"], applied
    switched = identity(active_module)
    assert switched["inode"] != old[0]["inode"] and switched["sha256"] == staged["publish_bindings"]["candidate_code_sha256"]
    assert identity(target / canonical_catalog.name) == old[1]
    denied_native = native.cli(active_module, "inspect", staged["publish_bindings"]["batch_id"], native.now())
    assert denied_native["exit"] == 2 and denied_native["body"]["reason"] == "CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED"
    denied["private_control_ordinary_05"] = denied_native["body"]["reason"]

    original_result = audit / "RESULT.json"
    original_result.rename(audit / "RESULT_BEFORE_CONTROL_RECONSTRUCTION.json")
    code, recovered = run("publish", sealed)
    assert code == 0 and recovered["post_switch_recovered"] is True and recovered["module_switch_repeated"] is False
    assert identity(active_module) == switched and recovered["actual_new_source_proof"] == applied["actual_new_source_proof"]
    assert run("publish", sealed) == (0, recovered)
    assert [identity(path) for path in untouched] == before
    assert [path for path in private.rglob("*.sqlite*")] == []
    evidence = {"status": "DATED_PREVIEW_AND_ORIGINAL_PRIVATE_PUBLICATION_VERIFIED", "rejections": denied,
                "original_real_day_verified_but_not_republished": {"day": str(MARKET_DAY), "inputs": actual_refs},
                "accepted_preview": preview_ref, "native_preparation": prepared_ref,
                "private_original_pre_switch": native.ref(audit / "PRE_SWITCH.json"),
                "private_original_publish": native.ref(audit / "RESULT_BEFORE_CONTROL_RECONSTRUCTION.json"),
                "private_original_recovery": native.ref(original_result), "module_unchanged_across_recovery": switched,
                "unchanged_formal_and_original_sources": before,
                "candidate_sources": [native.ref(Path(pub.__file__)), native.ref(Path(__file__).resolve())],
                "formal_write": False, "registration_attempted": False,
                "restart_attempted": False, "network_requests": 0}
    native.put(out / "RESULT.json", evidence)
    print(json.dumps(native.ref(out / "RESULT.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()
