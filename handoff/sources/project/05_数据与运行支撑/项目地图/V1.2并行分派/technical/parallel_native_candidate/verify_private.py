"""Exercise real adapter wiring and public rejection paths without native compute."""

import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import run


P, WORK = run.P, run.WORK
ENTRY = Path(__file__).resolve()
PYTHON = sys.executable


def enforce_test_scope(root):
    enabled = True
    production_lock = P.LOCK
    def audit(event, args):
        if not enabled:
            return
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != production_lock, "PRIVATE_TEST_OPENED_PRODUCTION_LOCK"
            if args[2] is not None and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), ("PRIVATE_TEST_WROTE_OUTSIDE", path)
        elif event in ("os.mkdir", "os.remove", "os.rmdir", "os.link", "os.rename", "os.symlink"):
            count = 2 if event in ("os.link", "os.rename", "os.symlink") else 1
            assert all(Path(p).resolve().is_relative_to(root) for p in args[:count]), args
    sys.addaudithook(audit)
    def allow_cleanup():
        nonlocal enabled
        enabled = False
    return allow_cleanup


def stub(home, fd, code):
    root = home.parent.parent
    assert root.parent == WORK and root.name.startswith("private_probe_")
    enforce_test_scope(root)
    lock = root / "test.lock"
    slot = root / "private_slot.json"
    document = P.read(slot)

    def synthetic_leaf(protocol, lease, native, attempt):
        assert Path(protocol.__file__).resolve() == run.PROTOCOL and lease.fileno() == fd
        assert native == int(home.name) and attempt == home
        identity = run.descriptor(fd, lock, document["predecessor"]["same_inode"])
        run.publish(home / "READY.json", dict(pid=os.getpid(), ppid=os.getppid(), lease=identity))
        flag = home.parent / ("both_ready" if code else "196163/WAIT.json")
        deadline = time.monotonic() + 8
        while not flag.is_file() and time.monotonic() < deadline:
            time.sleep(0.025)
        assert flag.is_file()
        if code:
            raise SystemExit(code)
        assert P.read(flag)["native_exit"] == 17
        run.publish(home / "PRIVATE_COMPLETED.json", dict(private=True, data=[1, 2, 3]))
        return dict(native=native, simulated=True)

    with (patch.object(run, "read_slot", return_value=document),
          patch.object(run, "collect_lane", side_effect=synthetic_leaf),
          patch.object(run, "ATTEMPTS", root), patch.object(P, "LOCK", lock)):
        try:
            run.lane(slot, P.pin(slot)["sha256"], home, int(home.name), fd + 1)
        except ValueError as error:
            assert str(error) == "EXACT_PARENT_AND_SLOT_REQUIRED"
        else:
            raise AssertionError("WRONG_INHERITED_DESCRIPTOR_ACCEPTED")
        end = run.lane(slot, P.pin(slot)["sha256"], home, int(home.name), fd)
    run.publish(home / "PRIVATE_LANE_RESULT.json", end)
    return 0


def cli_rejections(root):
    environment = {key: val for key, val in os.environ.items() if key != "CODEX_THREAD_ID"}
    actual = []
    for args in (["run"], ["lane", "--native", "196163"], ["stage"]):
        process = subprocess.run([PYTHON, "-B", str(run.ENTRY), *args], env=environment,
                                 capture_output=True, text=True, timeout=20)
        reply = json.loads(process.stdout)
        assert process.returncode == 2 and reply["reason"] in {
            "EXACT_COORDINATOR_CHAT_REQUIRED", "EXACT_STAGE_PAIR_AND_COORDINATOR_REQUIRED"}
        actual.append(dict(action=args[0], exit=process.returncode, reply=reply))
    with patch.dict(os.environ, {"CODEX_THREAD_ID": run.COORDINATOR}):
        try:
            run.authorize(root / "fake_slot.json", "0" * 64)
        except ValueError as error:
            assert str(error) == "EXACT_PARALLEL_COORDINATOR_SLOT_REQUIRED"
        else:
            raise AssertionError("PRIVATE_PATH_ACCEPTED")
    pair = root / "pair.json"
    for values in ([196163, 196163], [196163, 196164], [196419, 196163], [True, 196419]):
        pair.write_text(json.dumps(dict(natives=values)))
        with patch.object(run.launch, "PAIR", pair):
            try:
                run.launch.read_pair()
            except ValueError:
                pass
            else:
                raise AssertionError("BAD_PAIR_ACCEPTED")
    b_entry = subprocess.run([PYTHON, "-B", str(WORK / "check_wave3.py"), "0"], env=environment,
                             capture_output=True, text=True, timeout=20)
    assert b_entry.returncode == 1 and str(run.launch.WAVE7 / "check_wave3.py") in b_entry.stderr
    return dict(cli=actual, wrong_slot_rejected_before_predecessor=True, invalid_pair_cases=4,
                original_b_shim_reached=True, original_b_rejected_unknown_native=b_entry.returncode)


def prior_reuse(protocol, root):
    result = []
    for native in (195267, 195523):
        owner = WORK.with_name("wave18_next_coverage") / f"2010_03_{native}"
        manifest = P.read(owner / "PREFLIGHT.json")
        actual_exits = []
        with patch.object(P, "RUN", owner), patch.object(P, "phase", side_effect=AssertionError("COMPUTE_FORBIDDEN")):
            for i in range(1, 7):
                task = f"{native}_segment{i:03d}"
                run.launch.phase_or_reuse(None, "compute", task)
                phase = run.launch.E.original.phase(owner, task, "compute")
                segment = P.read(owner / "segments" / (task + ".json"))
                assert phase["pid"] == segment["pid"]
                assert segment["result"]["opens"] == (manifest["price_parts"] if i == 1 else [])
                actual_exits.append(phase["exit"])
        attempt = root / f"reuse_{native}"
        attempt.mkdir()
        with (patch.object(run.launch, "configure", return_value=owner),
              patch.object(run.launch, "check_manifest", return_value=manifest),
              patch.object(P, "phase", side_effect=AssertionError("COMPUTE_FORBIDDEN"))):
            row = run.collect_lane(protocol, None, native, attempt)
        log = (attempt / "events.jsonl").read_text().splitlines()
        assert len(log) == 1 and json.loads(log[0])["event"] == "COMPLETED_NATIVE_REUSED"
        assert row["readback"] == P.pin(owner / "READBACK.json")
        result.append(dict(**row, reused_actual_segments=actual_exits))
    return result


def private_stage_basis(root, item, context):
    staged = []
    shadow = root / "stage"
    shadow.mkdir()
    with patch.object(run.launch.upstream, "WORK", shadow):
        for native in run.launch.CANDIDATES:
            run.launch.stage(native, item, context)
            manifest = run.launch.check_manifest(native)
            assert (manifest["native"], manifest["component_keys"], manifest["blocks"],
                    manifest["max_new_blocks_per_phase"], manifest["phase_rss_cap_bytes"],
                    manifest["threads"], manifest["prespecified_keys"]) == (
                       native, 79632, 63, 12, 1 << 30, 2, [])
            assert Path(manifest["recover_entry"]["path"]).is_relative_to(shadow)
            staged.append(dict(native=native, staged_under_private_path=True, target_days=len(manifest["target_days"]),
                               binding=manifest["production_binding"], blocks=manifest["blocks"],
                               cap_bytes=manifest["phase_rss_cap_bytes"], threads=manifest["threads"],
                               original_numeric_samples=0))
    return staged


def isolated_supervisors(root):
    attempt = root / "attempt"
    attempt.mkdir()
    lock_path = root / "test.lock"
    with lock_path.open("a") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = lock_path.stat()
        held = dict(path=str(lock_path), device=stat.st_dev, inode=stat.st_ino)
        slot = run.publish(root / "private_slot.json", dict(
            order=list(run.launch.CANDIDATES), pair=P.pin(run.launch.PAIR), release=P.pin(run.RELEASE),
            predecessor=dict(same_inode=held)))
        run.publish(attempt / "STARTED.json", dict(pid=os.getpid(), identity=P.process_identity(os.getpid()),
                                                  slot=slot, order=list(run.launch.CANDIDATES),
                                                  lease=dict(**held, descriptor=lease.fileno())))
        commands = {native: [PYTHON, "-B", str(ENTRY), "stub", str(attempt / str(native)),
                            str(lease.fileno()), str(code)]
                    for native, code in ((196163, 17), (196419, 0))}

        def monitor(started):
            flag = attempt / "both_ready"
            if not flag.is_file() and all((attempt / str(n) / "READY.json").is_file() for n in commands):
                assert all(child.poll() is None for child in started.values())
                with lock_path.open("a") as other:
                    try:
                        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        pass
                    else:
                        raise AssertionError("SECOND_DESCRIPTOR_ACQUIRED")
                flag.touch()

        outcomes = run.supervise(lease, attempt, commands, monitor)
        assert [row["native_exit"] for row in outcomes] == [17, 0]
        assert [P.read(attempt / str(row["native"]) / "WAIT.json") for row in outcomes] == outcomes
        ready = [P.read(attempt / str(native) / "READY.json") for native in commands]
        assert [row["pid"] for row in ready] == [row["pid"] for row in outcomes]
        assert ready[0]["lease"] == ready[1]["lease"]
        assert ready[0]["ppid"] == ready[1]["ppid"] == os.getpid()
        assert not (attempt / "196163/PRIVATE_COMPLETED.json").exists()
        assert P.read(attempt / "196419/PRIVATE_COMPLETED.json")["data"] == [1, 2, 3]
        observed = P.read(attempt / "196419/PRIVATE_LANE_RESULT.json")
        assert observed["pid"] == outcomes[-1]["pid"] and observed["lease"] == ready[-1]["lease"]
    with lock_path.open("a") as reacquired:
        fcntl.flock(reacquired, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return dict(outcomes=outcomes, same_inherited_descriptor=ready[0]["lease"],
                both_active_same_time=True, fresh_descriptor_denied_while_live=True,
                parent_pid_identity_and_slot_binding_checked=True, wrong_descriptor_rejected=True,
                sibling_result_survived=True,
                independent_reacquire_after_close=True)


def verify():
    with tempfile.TemporaryDirectory(prefix="private_probe_", dir=WORK) as temp:
        root = Path(temp)
        allow_cleanup = enforce_test_scope(root)
        try:
            protocol = run.runtime()
            item, context, metadata = run.prepare.frozen_metadata()
            plan = dict(natives=metadata["natives"], targets=metadata["targets"],
                        runtime_refs=P.pin(run.RELEASE), frozen_days={
                            str(n): len(context[2]["targets"][str(n)]) for n in metadata["natives"]},
                        keys_per_candidate=79632, full_scope_keys=item["keys"],
                        parts=len(metadata["price_parts"]), price_bytes=metadata["price_bytes"])
            return dict(status="PASS_PRIVATE_TWO_ORIGINAL_NATIVE_LANE_WIRING",
                        at=run.now().isoformat(), bound_original_plan=plan, rejections=cli_rejections(root),
                        actual_private_staging=private_stage_basis(root, item, context),
                        actual_prior_reuse=prior_reuse(protocol, root), stub_execution=isolated_supervisors(root),
                        production_lock_opened=False, coordinator_slot_written=False, factor_started=False,
                        official_writes=False, formal_credit=0)
        finally:
            allow_cleanup()


if __name__ == "__main__":
    assert __debug__
    if sys.argv[1:2] == ["stub"]:
        _, _, home, fd, code = sys.argv
        raise SystemExit(stub(Path(home), int(fd), int(code)))
    assert not sys.argv[1:]
    print(json.dumps(verify(), ensure_ascii=False, indent=2))
