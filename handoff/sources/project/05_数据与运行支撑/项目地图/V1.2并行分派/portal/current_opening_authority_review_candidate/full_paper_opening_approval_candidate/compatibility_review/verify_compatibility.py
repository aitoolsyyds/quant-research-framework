"""Reproduce startup and exercise historical reads and new writes in private state."""
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
DATA = next(path for path in HERE.parents if path.name == "05_数据与运行支撑")
PROJECT = DATA.parent
ENGINE = DATA / "Investment_OS_2.0"
sys.path[:0] = [str(ENGINE), str(HERE.parent)]
import managed_open_approval_scope as execution
from domains.user_config import managed_cash_approval as producer
from domains.user_config import managed_close as close, managed_registry_release as registry, replay
from performance import document


def hash_file(path):
    return sha256(path.read_bytes()).hexdigest()


def child(cwd, *arguments):
    clean = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    return subprocess.run([sys.executable, "-B", *arguments], cwd=cwd, env=clean,
        capture_output=True, encoding="utf-8", timeout=20)


def deny(function, reason):
    try:
        function()
    except ValueError as error:
        assert getattr(error, "code", str(error)) == reason, repr(error)
        return reason
    raise AssertionError("ISOLATED_UNEXPECTED_ACCEPTANCE:" + reason)


def cli_smoke(root):
    command = ("-m", "domains.user_config.managed_close")
    before = child(ENGINE, *command, "--help")
    assert before.returncode == 0 and "{close,read}" in before.stdout
    mirror = root / "mirror" / "Investment_OS_2.0"
    user = mirror / "domains/user_config"
    support = mirror / "domains/data_support"
    user.mkdir(parents=True)
    support.mkdir(parents=True)
    for name in ("replay.py", "store.py"):
        (user / name).symlink_to(ENGINE / "domains/user_config" / name)
    for name in ("calendar_release.py", "cash_core_calendar_release.json"):
        (support / name).symlink_to(ENGINE / "domains/data_support" / name)
    for name in ("managed_close.py", "managed_close_registry.json"):
        shutil.copyfile(ENGINE / "domains/user_config" / name, user / name)
    destination = user / "managed_registry_release.py"
    shutil.copyfile(HERE.parent / "registry_overlay.py", destination)
    broken = child(mirror, *command, "--help")
    assert broken.returncode != 0 and "No module named 'performance'" in broken.stderr
    shutil.copyfile(HERE / "registry_overlay.py", destination)
    fixed = child(mirror, *command, "--help")
    assert fixed.returncode == 0 and "{close,read}" in fixed.stdout
    state = mirror / "local"
    state.mkdir()
    initialized = child(mirror, "-c", "from pathlib import Path; from domains.user_config.store import SimulationPolicies; "
                                     "SimulationPolicies(Path('local/policies.sqlite3')).initialize()")
    assert initialized.returncode == 0, initialized.stderr
    queried = child(mirror, *command, "--policy-db", str(state / "policies.sqlite3"), "read", "--run-id", "f" * 64,
                    "--session", "2026-12-10", "--closed-at", "2026-12-10T21:00:00Z",
                    "--expected-policy-id", "ISOLATED_NONE", "--expected-ledger-id", "e" * 64)
    assert queried.returncode == 2 and json.loads(queried.stdout)["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
    return {"clean_environment_has_no_PYTHON_variables": True, "installed_original_help_exit": before.returncode,
            "previous_candidate_exit": broken.returncode, "previous_error": broken.stderr.splitlines()[-1],
            "fixed_original_module_help_exit": fixed.returncode, "fixed_read_exit": queried.returncode,
            "fixed_read_reached_expected_business_guard": json.loads(queried.stdout)["reason"]}


def overlay():
    revised = HERE / "registry_overlay.py"
    exec(compile(revised.read_bytes(), str(revised), "exec"), registry.__dict__)
    sys.modules["domains.user_config.managed_open_approval_scope"] = execution
    donor = producer.DONOR / "provenance.py"
    staged_donor = HERE.parent / "provenance_overlay.py"
    raw = staged_donor.read_bytes()
    exec(compile(raw, str(staged_donor), "exec"), sys.modules["provenance"].__dict__)
    original = Path.read_bytes
    with patch.object(Path, "read_bytes", lambda path: raw if path == donor else original(path)):
        revised = HERE / "approval_overlay.py"
        exec(compile(revised.read_bytes(), str(revised), "exec"), producer.__dict__)


def write(path, value):
    path.write_text(document(value)[0], encoding="utf-8")
    return hash_file(path)


def legacy_and_activation(root):
    state, catalog = root / "registry-state", root / "registry-artifacts"
    state.mkdir()
    catalog.mkdir()
    database = state / "policies.sqlite3"
    store = replay.SimulationPolicies(database)
    store.initialize()
    static_file = root / "isolated-static.json"
    baseline_run, legacy_run, new_run, blocked_run = ("a" * 64, "b" * 64, "c" * 64, "d" * 64)
    scope = close.CURRENT
    session_id = "99999999-e777-4666-8ffe-444444444444"
    # Structure-only metadata. No transcript exists and no real verifier would accept it.
    shape_ref = {"path": str(root / f"shape-only-{session_id}.jsonl"), "offset": 0, "length": 2, "sha256": "e" * 64}
    auth_at = "2026-12-10T12:00:00Z"
    shape = {"kind": registry.NATIVE_PROOF, "authorized_at": auth_at, "session_id": session_id,
             "assistant": shape_ref, "user": shape_ref | {"offset": 2}}
    ref = {"path": "isolation-shape-only.json", "sha256": "2" * 64}

    def row(owner, app):
        return {"source_scope": scope, "open_input_publishers": ref,
                "opening_admission": {"plan_sha256": "3" * 64, "authorized_at": auth_at},
                "approval_release": {"owner": owner, "application_sha256": app,
                                     "purpose": "opening_execution", "source": shape}}

    older = row("4" * 64, "5" * 64)
    recent = row("6" * 64, "7" * 64) | {"open_01_evidence": ref, "opening_execution_window": {
        "session_date": "2026-12-10", "decision_at": "2026-12-10T14:00:00Z", "open_at": "2026-12-10T14:30:00Z",
        "close_at": "2026-12-10T21:00:00Z"}}
    candidate_to_reject = row("8" * 64, "9" * 64)
    baseline = {"schema": registry.SCHEMA, "calendar": close.sealed(close.REGISTRY, close.REGISTRY_SHA)["calendar"],
                "runs": {baseline_run: older}}
    baseline_sha = write(static_file, baseline)
    actual_runs = baseline["runs"] | {legacy_run: row("a" * 64, "b" * 64)}

    def version(runs, prior):
        value = {"schema": registry.SCHEMA, "scope": scope, "calendar": baseline["calendar"], "runs": runs,
                 "release": {"baseline_sha256": baseline_sha, "prior_registry_sha256": prior}}
        digest = sha256(document(value)[0].encode()).hexdigest()
        filename = catalog / f"registry.{digest}.json"
        assert write(filename, value) == digest
        return {"path": filename.relative_to(PROJECT).as_posix(), "sha256": digest}, filename

    legacy, legacy_file = version(actual_runs, baseline_sha)
    active, active_file = version(actual_runs | {new_run: recent}, legacy["sha256"])
    legacy_retrieved = registry.read(catalog, PROJECT, static_file, baseline_sha, baseline, legacy["sha256"], scope, activated=legacy)
    assert legacy_retrieved[1][legacy["sha256"]][1]["runs"][legacy_run] == actual_runs[legacy_run]

    record = {"version": 1, "registry": active, "prior_registry_sha256": legacy["sha256"], "run_id": new_run,
              "application_sha256": recent["approval_release"]["application_sha256"], "activated_at": "2026-12-10T12:10:00Z"}
    with replay.transaction(store) as db:
        store.put(db, close.REGISTRY_ACTIVATION, active["sha256"], replay.ACCOUNT, record)
    stable = {path: hash_file(path) for path in (database, static_file, legacy_file, active_file)}

    with (
        patch.multiple(close, REGISTRY=static_file, REGISTRY_SHA=baseline_sha, REGISTRY_RELEASES=catalog,
                       REGISTRY_TRUSTED_HEAD_SHA=legacy["sha256"], REGISTRY_STATE=database),
        patch.object(producer.opening, "LOCAL_STATE", state),
    ):
        current, loaded = close.registry_binding()
        assert current["sha256"] == active["sha256"] and loaded["runs"][new_run] == recent
        base_identity, base_result = close.registry_binding(static_file, baseline_sha)
        older_identity, older_result = close.registry_binding(legacy_file, legacy["sha256"])
        assert base_identity["sha256"] == baseline_sha and base_result["runs"][baseline_run] == older
        assert older_identity["sha256"] == legacy["sha256"] and older_result["runs"] == actual_runs
        candidate = {"run_id": blocked_run, "owner": candidate_to_reject["approval_release"]["owner"], "purpose": "opening_execution"}
        with (
            patch.object(producer, "opening_application", return_value=candidate),
            patch.object(producer, "review_at", return_value=(candidate, candidate_to_reject)),
        ):
            blocked = deny(lambda: producer.activate({}, {}, session_id, expected_head=active["sha256"]),
                           "MANAGED_REGISTRY_OPEN_EXECUTION_AUTHORITY_REQUIRED")
        assert close.registry_binding()[0]["sha256"] == active["sha256"]
        window = recent["opening_execution_window"]
        no_zone = recent | {"opening_execution_window": window | {"decision_at": "2026-12-10T14:00:00"}}
        clock_rejected = deny(lambda: registry.validate_new_approval(new_run, no_zone, scope),
                              "MANAGED_REGISTRY_OPEN_EXECUTION_WINDOW_INVALID")
        for field in ("open_01_evidence", "open_input_publishers", "opening_execution_window"):
            missing = {key: value for key, value in recent.items() if key != field}
            deny(lambda: registry.validate_new_approval(new_run, missing, scope), "MANAGED_REGISTRY_OPEN_EXECUTION_AUTHORITY_REQUIRED")
        registry.validate_new_approval(new_run, recent, scope)
    assert stable == {path: hash_file(path) for path in stable} and len(list(catalog.iterdir())) == 2
    assert not Path(shape_ref["path"]).exists()
    return {"static_legacy_read": baseline_sha, "retained_legacy_read": legacy["sha256"],
            "new_full_window_read": active["sha256"], "old_row_rejected_by_new_activate": blocked,
            "strict_three_required_fields": True, "clock_without_zone_rejected": clock_rejected,
            "rejected_activation_left_file_and_db_bytes_unchanged": True}


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    actual = [close.REGISTRY, close.REGISTRY_STATE, Path(close.__file__), Path(registry.__file__), Path(producer.__file__)]
    before = {str(path): hash_file(path) for path in actual}
    root = Path(mkdtemp(prefix="isolated-compatibility-", dir=HERE))
    cli = cli_smoke(root)
    overlay()
    history = legacy_and_activation(root)
    assert before == {str(path): hash_file(path) for path in actual}
    return {"status": "PASS_ORIGINAL_CLI_AND_LEGACY_EXECUTION_READ_COMPATIBILITY",
            "fixture": str(root), "cli": cli, "history_and_activation": history,
            "production_files_unchanged": before, "real_approval_or_activation_created": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
