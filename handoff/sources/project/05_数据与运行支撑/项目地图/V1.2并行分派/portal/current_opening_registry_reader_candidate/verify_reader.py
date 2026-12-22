"""Verify the proposed read path using the real individual consumers and a private mock head."""
from copy import deepcopy
from hashlib import sha256
import importlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import ModuleType
from unittest.mock import patch

from build_patch import CLOSE, ENGINE, HERE, OBSERVATION, OPENING, PROJECT, candidate
import managed_registry_release as implementation


ISSUER = HERE.parent / "current_opening_authority_review_candidate/approval_release_candidate"


def digest(value):
    return sha256(value.encode()).hexdigest()


def write(path, value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    path.write_bytes(raw)
    return {"path": path.relative_to(PROJECT).as_posix(), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def install_private_code():
    sys.path[:0] = [str(ENGINE), str(HERE.parent)]
    original = importlib.import_module("domains.user_config.managed_close")
    names = {CLOSE: "domains.user_config.managed_close", OPENING: "domains.user_config.managed_opening",
             OBSERVATION: "domains.historical_performance.close_observation"}
    modules = {}
    sys.modules["domains.user_config"].managed_registry_release = implementation
    for path, _, text in candidate():
        name = names[path]
        owner, attribute = name.rsplit(".", 1)
        package = importlib.import_module(owner)
        mod = ModuleType(name)
        mod.__package__ = owner
        mod.__file__ = str(ENGINE / path)
        sys.modules[name] = mod
        setattr(package, attribute, mod)
        exec(compile(text, mod.__file__, "exec"), mod.__dict__)
        modules[path] = mod
    return original, modules[CLOSE], modules[OPENING], modules[OBSERVATION]


def rejection(action, marker):
    try:
        action()
    except (OSError, ValueError, KeyError, TypeError) as error:
        reason = getattr(error, "code", str(error))
        assert marker in reason, (marker, reason)
        return reason
    raise AssertionError("expected rejection: " + marker)


def proof(label, authorized_at):
    # Synthetic capabilities only. The test locally overrides the trust anchor;
    # neither the candidate default nor any installed reader admits this release.
    session = "00000000-0000-0000-0000-000000000000"
    token = {"path": f"/__reader_control_only__/test-{session}.jsonl", "length": 12, "sha256": digest("synthetic")}
    return {"owner": digest(f"test-only-owner:{label}"), "application_sha256": digest(f"test-only-application:{label}"),
            "purpose": "cash_opening_only", "source": {"kind": implementation.NATIVE_PROOF, "authorized_at": authorized_at,
            "session_id": session, "assistant": token | {"offset": 12}, "user": token | {"offset": 24}}}


def published(catalog, baseline, prior, runs, *, scope="managed_current_close"):
    body = {"schema": implementation.SCHEMA, "scope": scope, "calendar": baseline["calendar"], "runs": runs,
            "release": {"baseline_sha256": baseline["sha256"], "prior_registry_sha256": prior}}
    sha = sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    file = catalog / f"registry.{sha}.json"
    ref = write(file, body)
    return file, ref, body


def switch(catalog, ref, *, pointer_schema=implementation.POINTER):
    temp = catalog / "CURRENT.tmp"
    write(temp, {"schema": pointer_schema, "registry": ref})
    os.replace(temp, catalog / "CURRENT.json")


def actual_issuer():
    summary_path = ISSUER / "ACTUAL_PRIVATE_ISSUANCE_V2.json"
    summary = read(summary_path)
    ref = summary["issued_version"]
    source = PROJECT / ref["path"]
    assert sha256(source.read_bytes()).hexdigest() == ref["sha256"]
    fixture = Path(summary["fixture"])
    assert fixture == source.parent.parent and fixture.is_relative_to(ISSUER)
    row, = read(source)["runs"].values()
    return summary_path, summary, fixture, row


def opening_fixture(tmp, native, opening):
    summary_path, summary, fixture, private_row = actual_issuer()
    opening_receipt = summary["native_opening_receipt"]
    private_plan = fixture / f"plan-{opening_receipt['plan_sha256']}.json"
    assert sha256(private_plan.read_bytes()).hexdigest() == opening_receipt["plan_sha256"]
    plan = read(private_plan)
    config = plan["candidate"]["config"]
    config["scope"] = native.CURRENT
    run = native.engine.hash_body(plan["candidate"])
    plan["run_id"] = run
    source_ref = plan["settlement_source"]
    original_source = PROJECT / source_ref["path"]
    assert sha256(original_source.read_bytes()).hexdigest() == source_ref["sha256"]
    source = read(original_source) | {"run_id": run, "scope": opening.REAL_SOURCE}
    source_path = tmp / "settlement-test-only.json"
    plan["settlement_source"] = write(source_path, source)
    plan_path = tmp / "opening-test-only.json"
    plan_ref = write(plan_path, plan)
    row = private_row | {"source_scope": native.CURRENT, "config_sha256": native.document(config)[1],
                         "opening_admission": private_row["opening_admission"] |
                         {"plan_sha256": plan_ref["sha256"], "settlement_source": plan["settlement_source"]}}
    row["approval_release"] = proof("run-first", row["opening_admission"]["authorized_at"])
    state = tmp / "local"
    state.mkdir()
    store = native.replay.SimulationPolicies(state / "policies.sqlite3")
    store.initialize()
    policy = config["portal_policy"]["configuration"]
    with store.transaction(write=True) as db:
        store.put(db, "config", policy["config_id"], native.ACCOUNT, policy)
    return summary_path, run, row, plan_path, plan_ref, state


def main():
    original, native, opening, observation = install_private_code()
    baseline = original.sealed(original.REGISTRY, original.REGISTRY_SHA) | {"sha256": original.REGISTRY_SHA}
    before = {str(path): sha256(path.read_bytes()).hexdigest() for path in (
        original.REGISTRY, ENGINE / CLOSE, ENGINE / OPENING, ENGINE / OBSERVATION)}
    expected, calendar = original.registry(), original.registry()["calendar"]
    with TemporaryDirectory(prefix="isolated-reader-", dir=HERE) as fresh:
        tmp = Path(fresh)
        catalog = tmp / "managed_close_registry_releases"
        catalog.mkdir()
        native.REGISTRY_RELEASES = catalog
        base_ref, base_value = native.registry_binding()
        assert base_ref == {"path": original.REGISTRY, "sha256": original.REGISTRY_SHA}
        assert base_value == expected
        assert opening.selected_authority(original.REGISTRY, original.REGISTRY_SHA, native.CURRENT) == (expected, opening.REAL_SOURCE)

        issuer_summary, run, row, plan_path, plan_ref, state = opening_fixture(tmp, native, opening)
        control_ref = read(issuer_summary)["issued_version"]
        actual_control = PROJECT / control_ref["path"]
        control_pointer = read(actual_control.parent / "CURRENT.json")
        assert control_pointer["schema"] == "03.private_managed_close_registry_pointer.v1"
        assert control_pointer["registry"] == control_ref
        with patch.object(opening, "CONTROL_DIR", ISSUER):
            control, source = opening.selected_authority(actual_control, control_ref["sha256"], native.CONTROL)
        assert source == opening.CONTROL_SOURCE and control == read(actual_control)
        root_file, ref1, body1 = published(catalog, baseline, baseline["sha256"], {run: row})
        switch(catalog, ref1)
        refusals = {"no_independent_head_binding": rejection(native.registry, "MANAGED_REGISTRY_UNTRUSTED_HEAD")}
        native.REGISTRY_TRUSTED_HEAD_SHA = ref1["sha256"]
        selected, current = native.registry_binding()
        assert selected == {"path": root_file, "sha256": ref1["sha256"]}
        assert current["runs"] == {run: row} and current["calendar"] == calendar

        opening.LOCAL_STATE = state
        target = importlib.import_module("domains.user_config.managed_increment")
        sources = importlib.import_module("domains.user_config.managed_open_sources")
        clock = [native.instant("2026-12-09T21:00:08Z")]
        with patch.object(native.replay, "now", lambda: clock[0]), patch.object(
                native.replay.SimulationPolicies, "now", lambda _: clock[0].isoformat()):
            keys = {"plan_sha256": plan_ref["sha256"], "approved_registry_path": root_file, "registry_sha256": ref1["sha256"]}
            _, _, _, receipt = opening.prepare(state, plan_path, **keys)
            assert receipt["registry_sha256"] == selected["sha256"] and receipt["run_id"] == run
            admitted = opening.admit(state, plan_path, **keys)
            assert admitted["status"] == "admitted"
            market_calendar, downstream = target.run_authority(state, run, None, None)
            assert downstream == row and market_calendar == calendar
            refusals["cash_only_does_not_admit_open_input_publisher"] = rejection(
                lambda: sources.run_approval(state, run), "OPEN_INPUT_NO_APPROVED_PUBLISHERS")

            next_run = digest("test-second-run")
            next_row = row | {"approval_release": proof("run-next", row["opening_admission"]["authorized_at"])}
            next_file, ref2, body2 = published(catalog, baseline, ref1["sha256"], {run: row, next_run: next_row})
            switch(catalog, ref2)
            native.REGISTRY_TRUSTED_HEAD_SHA = ref2["sha256"]
            assert native.registry_binding()[0] == {"path": next_file, "sha256": ref2["sha256"]}
            assert native.registry_binding(root_file, ref1["sha256"])[1]["runs"] == {run: row}
            assert opening.admit(state, plan_path, **keys) == {"status": "replayed", "receipt": admitted["receipt"]}
            clock[0] = native.instant("2026-12-10T21:00:10Z")
            store = native.replay.shared_store(state / "policies.sqlite3")
            close_args = (store, run, receipt["first_session"], "2026-12-10T21:00:00Z",
                          receipt["policy_id"], receipt["opening_baseline"]["ledger_snapshot_id"])
            closed = native.finish(*close_args, read_only=False)
            assert closed["status"] == "closed"
            assert native.finish(*close_args, read_only=True) == {"status": "replayed", "receipt": closed["receipt"]}

        archive_baseline = observation.view(observation.SESSION_DATE, "2026-12-08T20:00:00Z")
        assert archive_baseline["verification_changed"] and archive_baseline["verified_close"] is None
        refusals["version_file_sha_pair_must_match"] = rejection(
            lambda: opening.selected_authority(root_file, ref2["sha256"], native.CURRENT),
            "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
        refusals["opening_requires_explicit_path_and_sha"] = rejection(
            lambda: opening.selected_authority(None, None, native.CURRENT),
            "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
        refusals["private_registry_cannot_be_current"] = rejection(
            lambda: opening.selected_authority(PROJECT / read(issuer_summary)["issued_version"]["path"],
                                               read(issuer_summary)["issued_version"]["sha256"], native.CURRENT),
            "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")
        switch(catalog, ref1)
        refusals["rollback_pointer_rejected_under_pinned_head"] = rejection(native.registry, "MANAGED_REGISTRY_UNTRUSTED_HEAD")
        (catalog / "CURRENT.json").unlink()
        refusals["cannot_drop_approved_head_to_static_baseline"] = rejection(native.registry, "MANAGED_REGISTRY_TRUSTED_HEAD_MISSING")
        (catalog / "CURRENT.json").symlink_to("missing.json")
        refusals["dangling_pointer_symlink_no_fallback"] = rejection(native.registry, "Too many levels")
        (catalog / "CURRENT.json").unlink()
        (catalog / "CURRENT.json").write_text("{")
        refusals["malformed_pointer_no_fallback"] = rejection(native.registry, "Expecting")
        refusals["existing_approval_cannot_mask_corrupt_head"] = rejection(
            lambda: opening.selected_authority(root_file, ref1["sha256"], native.CURRENT), "Expecting")
        try:
            observation.view(observation.SESSION_DATE, "2026-12-08T20:00:00Z")
        except observation.ObservationError as error:
            assert error.status == 409
            refusals["historical_observation_fails_closed_on_invalid_head"] = str(error)
        else:
            raise AssertionError("corrupt pointer reached archival observation")
        (catalog / "CURRENT.json").write_text('{"schema":"first","schema":"second"}')
        refusals["duplicate_pointer_fields"] = rejection(native.registry, "MANAGED_REGISTRY_DUPLICATE_FIELD")
        switch(catalog, ref2 | {"path": "elsewhere.json"})
        refusals["escape_the_registry_catalog"] = rejection(native.registry, "MANAGED_REGISTRY_POINTER_PATH_INVALID")
        switch(catalog, ref2, pointer_schema="03.private_managed_close_registry_pointer.v1")
        refusals["private_pointer_schema"] = rejection(native.registry, "MANAGED_REGISTRY_POINTER_SCHEMA_INVALID")
        switch(catalog, ref2)
        root_bytes = root_file.read_bytes()
        root_file.write_bytes(root_bytes + b" ")
        refusals["immutable_ancestor_hash_changed"] = rejection(native.registry, "MANAGED_REGISTRY_RELEASE_HASH_MISMATCH")
        root_file.write_bytes(root_bytes)
        root_file.unlink()
        root_file.symlink_to(next_file)
        refusals["immutable_ancestor_symlink"] = rejection(native.registry, "Too many levels")
        root_file.unlink()
        root_file.write_bytes(root_bytes)

        def tampered_release(body):
            payload = json.dumps(body, sort_keys=True, ensure_ascii=False).encode()
            name = catalog / f"registry.{sha256(payload).hexdigest()}.json"
            pointer = write(name, body)
            native.REGISTRY_TRUSTED_HEAD_SHA = pointer["sha256"]
            switch(catalog, pointer)

        variants = [
            ("changes_raw_calendar", body2 | {"calendar": calendar}, "RELEASE_SCHEMA_SCOPE_OR_CALENDAR"),
            ("replaces_prior_row", body2 | {"runs": {run: row | {"policy_id": "forged"}, next_run: next_row}}, "MUST_APPEND"),
            ("drops_prior_row", body2 | {"runs": {next_run: next_row}}, "MUST_APPEND"),
            ("adds_duplicate_owner", body2 | {"runs": {run: row, next_run: row}}, "DUPLICATE_APPROVED_OPENING_OWNER"),
        ]
        control_row = read(PROJECT / read(issuer_summary)["issued_version"]["path"])["runs"]
        private_approval, = control_row.values()
        suppressed = row | {"approval_release": private_approval["approval_release"]}
        variants.append(("private_proof_relabelled_current",
                         body1 | {"runs": {run: suppressed}}, "NATIVE_APPROVAL_REQUIRED"))
        broken = deepcopy(row)
        broken["approval_release"]["source"]["user"]["offset"] = 12
        variants.append(("overlapping_native_proof_references",
                         body1 | {"runs": {run: broken}}, "NATIVE_APPROVAL_REFERENCE_INVALID"))
        for label, value, marker in variants:
            tampered_release(value)
            refusals[label] = rejection(native.registry, marker)

        native.REGISTRY_TRUSTED_HEAD_SHA = ref2["sha256"]
        switch(catalog, ref2)
        original_file = implementation._file
        count = []

        def concurrent_pointer_change(directory, name):
            body = original_file(directory, name)
            if name == "CURRENT.json":
                count.append(name)
                switch(catalog, ref1)
            return body

        with patch.object(implementation, "_file", concurrent_pointer_change):
            captured, patched = native.registry_binding()
        assert count == ["CURRENT.json"] and captured["sha256"] == ref2["sha256"] and patched["runs"] == {run: row, next_run: next_row}
        refusals["new_read_after_concurrent_pointer_rollback"] = rejection(native.registry, "MANAGED_REGISTRY_UNTRUSTED_HEAD")

    after = {path: sha256(Path(path).read_bytes()).hexdigest() for path in before}
    assert before == after
    return {"status": "ISOLATED_READ_ONLY_REGISTRY_CANDIDATE_VERIFIED",
            "production_sources_unchanged": before, "public_current_release_published": False,
            "private_source_fixture": str(issuer_summary), "native_opening_positive": admitted["status"],
            "actual_issuer_control_pointer_authority_read_through_original_opening": True,
            "native_opening_replayed_on_retained_immutable_version": True, "native_close_positive": closed["status"],
            "read_pointer_count_under_concurrent_replace": len(count), "observed_new_head_sha": captured["sha256"],
            "refused": refusals, "private_db_only": True, "authored_real_user_evidence": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
