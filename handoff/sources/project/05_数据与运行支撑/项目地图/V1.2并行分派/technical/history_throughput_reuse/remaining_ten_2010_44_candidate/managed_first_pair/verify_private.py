"""Exercise process waits and scope guards with private files and no financial inputs."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import controller as ctrl
import native

TEST = HERE / "private_verification_001"


def fixture_child(directory, fd, native_id, name, fail):
    identity = ctrl.inode((directory / "private.lock").stat())
    ctrl.verify_descriptor(fd, identity)
    probe = os.open(directory / "private.lock", os.O_RDWR | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("independent descriptor unexpectedly grabbed parent's lock")
    finally:
        os.close(probe)
    time.sleep(.035)
    if fail and native_id == 198188 and name == "A3":
        return 39
    if name == "B":
        for ordinal in range(1, 7):
            result = ctrl.phase_result(ctrl.frozen.pin(directory / str(native_id) / f"A{ordinal}" / "WAIT.json"))["result"]
            assert result["native"] == native_id
    print(ctrl.MARKER + json.dumps({"pid": os.getpid(), "ppid": os.getppid(), "native": native_id,
                                  "name": name, "private_lock_contended": True, "inode": identity}))
    return 0


def fixture_parent(directory, fd, fail):
    args = lambda native_id, name: list(map(str, (sys.executable, "-I", "-B", HERE / "verify_private.py",
                                                 "_child", directory, fd, native_id, name, fail)))
    results = ctrl.pair(directory, args, fd, time.time() + 15)
    ctrl.emit(directory / "PAIR_RESULT.json", {"rows": results, "pid": os.getpid(), "private": True})
    return 2 if fail else 0


def verify_fixture(label, fail):
    directory = TEST / label
    directory.mkdir()
    lock = directory / "private.lock"
    lock.touch()
    fd = os.open(lock, os.O_RDWR | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        identity = ctrl.inode(os.fstat(fd))
        args = list(map(str, (sys.executable, "-I", "-B", HERE / "verify_private.py", "_parent", directory, fd, fail)))
        child = subprocess.Popen(args, pass_fds=(fd,))
        launch = ctrl.emit(directory / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid, "at": ctrl.now()})
        exit_code = child.wait(timeout=25)
        wait = ctrl.emit(directory / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": exit_code,
                         "launch": launch, "pid": child.pid, "at": ctrl.now()})
    finally:
        os.close(fd)
    reopened = os.open(lock, os.O_RDWR | os.O_NOFOLLOW)
    try:
        ctrl.verify_descriptor(reopened, identity)
        fcntl.flock(reopened, fcntl.LOCK_EX | fcntl.LOCK_NB)
        acquired_at = ctrl.now()
    finally:
        os.close(reopened)
    assert exit_code == (2 if fail else 0)
    result_ref, result = ctrl.frozen.load(directory / "PAIR_RESULT.json")
    assert result["pid"] == child.pid
    for row, expected in zip(result["rows"], (3 if fail else 7, 7), strict=True):
        assert len(row["waits"]) == expected
        if expected == 3:
            assert row["failed_phase"] == "A3"
            assert ctrl.frozen.exact(row["waits"][-1])["native_exit"] == 39
            assert not (directory / str(row["native"]) / "B").exists()
        else:
            assert row["B"]["private_lock_contended"] and row["B"]["inode"] == identity
            assert row["status"] == "NATIVE_A_AND_B_PASS"
    release_ref = ctrl.emit(directory / "SAME_INODE_RELEASE.json", {"path": str(lock), **identity,
                            "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                            "native_parent_wait": wait, "acquired_at": acquired_at, "closed_at": ctrl.now()})
    if fail:
        expect_error(lambda: ctrl.release_document(Path(release_ref["path"]), lock),
                     "PREDECESSOR_GENUINE_WAIT_NOT_BEFORE_RELEASE")
    else:
        assert ctrl.release_document(Path(release_ref["path"]), lock)[0] == release_ref
        expect_error(lambda: ctrl.release_document(Path(release_ref["path"]), TEST / "other.lock"),
                     "PREDECESSOR_NOT_SAME_ORIGINAL_INODE")
    return {"parent_wait": wait, "exit": exit_code, "result": result_ref, "release_private": release_ref,
            "actual_native_wait_counts": [len(row["waits"]) for row in result["rows"]]}


def expect_error(func, expected):
    try:
        func()
    except ValueError as error:
        assert str(error) == expected, str(error)
        return str(error)
    raise AssertionError("expected refusal " + expected)


def verify_timing_projection():
    _, _, _, sources = native.plan()
    source = sources[198188] | {"output_root": str(TEST / "metadata_projection_fixture")}
    root = Path(source["output_root"])
    folder = root / "198188"
    frame = folder / "source_frame"
    frame.mkdir(parents=True)
    binding = source["expected_binding"]
    ctrl.emit(root / "SCOPE.json", binding)
    (frame / "window.parquet").touch()
    ctrl.emit(frame / "window_manifest.json", {"binding": binding | {"native": 198188, "end": "2010-12-31"},
              "parquet": {"bytes": 0}})
    ctrl.emit(frame / "BOUNDARY.json", {"boundary": {"native_id": 198188,
              "qualification_target_sha256": binding["schedule"]}})
    def write(offset, wrong_year=False):
        commit = folder / f"block_{offset:03}" / "COMMIT.json"
        commit.parent.mkdir(exist_ok=True)
        dates = source["dates"][offset:offset+4]
        if wrong_year:
            dates = [date.replace("2010-", "2011-") for date in dates]
        return ctrl.emit(commit, {"binding": binding, "native": 198188, "dates": dates, "keys": 1264,
                                  "states": {"UNSAMPLED_FIXTURE": 1264}})
    offsets = list(reversed(range(0, 252, 4)))[:12]
    for offset in offsets:
        ref = write(offset, wrong_year=offset == offsets[0])
    cross_year = expect_error(lambda: native.prefix(source, 12), "WRONG_2010_COMMIT_PROJECTION")
    first = folder / f"block_{offsets[0]:03}" / "COMMIT.json"
    first.unlink()
    write(offsets[0])
    assert len(native.prefix(source, 12)) == 12
    newest = Path(ref["path"])
    newest.unlink()
    gap = expect_error(lambda: native.prefix(source, 12), "NATIVE_PREFIX_INCOMPLETE_GAPPED_OR_DUPLICATE")
    return {"2011_wrong_date": cross_year, "correct_2010_prefix_block_count": 12, "gap": gap}


def main():
    TEST.mkdir()
    (TEST / "other.lock").touch()
    real_preflight = subprocess.run(ctrl.native_command("preflight"), text=True, capture_output=True, check=False)
    assert real_preflight.returncode == 75, real_preflight.stderr
    report = json.loads(real_preflight.stdout)
    assert report["prerequisite"]["status"] == "WAIT_REAL_WAVE25_NATIVE_AND_OFFICIAL_126_MONTHS"
    basis = subprocess.run([str(ctrl.PY), "-I", "-B", str(HERE.parent / "preflight.py"), "basis-read-only"],
                           text=True, capture_output=True, check=False)
    assert basis.returncode == 0, basis.stderr
    basis_data = json.loads(basis.stdout)
    assert basis_data["formula_calls"] == basis_data["prepared_price_opens"] == 0
    assert basis_data["operator_probe"]["same_real_module"] and basis_data["operator_probe"]["runtime_allowlist_rejects_unknown"]
    old = ctrl.LANES / "fiscal/wave24_readonly_candidate/attempt-001/controller_launch/SAME_INODE_RELEASE.json"
    old_ref, _, _ = ctrl.release_document(old, ctrl.LOCK)  # Production lock lstat only.
    refused = subprocess.run(ctrl.native_command("slot-template", old), text=True, capture_output=True, check=False)
    assert refused.returncode == 75 and refused.stdout.strip() == report["prerequisite"]["status"]
    empty_readback = subprocess.run(ctrl.native_command("readback"), text=True, capture_output=True, check=False)
    assert empty_readback.returncode == 75 and "WAIT_ACTUAL_PAIR_ORIGINAL" in empty_readback.stdout
    env = {key: value for key, value in os.environ.items() if key != "CODEX_THREAD_ID"}
    no_authority = subprocess.run(ctrl.native_command("dispatch", "0"*64), env=env, text=True, capture_output=True, check=False)
    assert no_authority.returncode != 0 and "ORIGINAL_COORDINATOR_CHAT_REQUIRED" in no_authority.stderr
    assert not ctrl.ATTEMPT.exists() and not ctrl.SLOT.exists()
    health = {"status": "PRIVATE_PROCESS_AND_SCOPE_BEHAVIOR_PASS", "at": ctrl.now(),
              "actual_pending_preflight": report | {"exit": real_preflight.returncode},
              "actual_original_code_only_basis": basis_data,
              "actual_native_readback_without_run": {"exit": 75, "reason": empty_readback.stdout.strip()},
              "actual_real_dispatch_without_root_thread": {"exit": no_authority.returncode,
                    "reason": "ORIGINAL_COORDINATOR_CHAT_REQUIRED"},
              "source_pins": [ctrl.frozen.pin(HERE / name) for name in
                              ("controller.py", "native.py", "verify_private.py")],
              "authentic_wave24_release": old_ref, "wave24_does_not_substitute_for_wave25": {"exit": 75},
              "private_true_processes": verify_fixture("success", False),
              "private_failure_preserves_other_lane": verify_fixture("one_failure", True),
              "private_wrong_year_or_gapped_owner": verify_timing_projection(), "actual_formal_credit": 0,
              "actual_computation_started": False, "actual_prepared_parts_opened": 0, "production_lock_opened": False}
    print(json.dumps(ctrl.emit(TEST / "RESULT.json", health), ensure_ascii=False))


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and args[0] == "_parent":
        sys.exit(fixture_parent(Path(args[1]), int(args[2]), args[3] == "True"))
    if args and args[0] == "_child":
        sys.exit(fixture_child(Path(args[1]), int(args[2]), int(args[3]), args[4], args[5] == "True"))
    if args:
        assert len(args) == 1 and args[0].isdigit() and 1 <= int(args[0]) <= 999
        TEST = HERE / f"private_verification_{int(args[0]):03}"
    main()
