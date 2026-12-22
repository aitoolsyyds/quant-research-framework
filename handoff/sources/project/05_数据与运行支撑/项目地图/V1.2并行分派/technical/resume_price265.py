"""Isolate one missing native-year while retaining the frozen producer and verifier."""
from collections import Counter
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

WORK = Path(__file__).resolve().parent
ROOT = WORK.parents[3]
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
YEAR, BUCKET, NATIVE = "2010", 3, 176451
SCOPE_ID = f"tech265.{BUCKET:02}.{YEAR}"
ORIGINAL = GENERIC / f"scopes/bucket_{BUCKET:02}/{YEAR}"
RUN = WORK / f"{YEAR}_{BUCKET:02}_{NATIVE}"
LOCK = WORK.parent / "v12-heavy.lock"
CONTROLS = (
    "TARGETS.json", "PRESPECIFIED_READY.json", "SCOPE_READY.json",
    "EXPECTED_READY.json", "PRODUCTION_RELEASE.json",
)
CAP = 1 << 30

sys.path.insert(0, str(GOAL / "technical_generic_execution_queue_v1"))
import evidence as evidence
sys.path.insert(0, str(PIPE / "scheduler_v2"))
from processes import group_rss, process_identity

pin = evidence.pin


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2, ensure_ascii=False, allow_nan=False)
        stream.write("\n")


def old_candidate_is_absent():
    require = evidence.need
    require(not (ORIGINAL / f"CHECK_{NATIVE}.json").exists(), "OLD_CHECK_NOW_EXISTS")
    require(not (ORIGINAL / "runs" / str(NATIVE)).exists(), "OLD_COMPUTE_NOW_EXISTS")
    for directory in ("native", "segments"):
        require(not list((ORIGINAL / directory).glob(f"{NATIVE}*")), "OLD_ATTEMPT_NOW_EXISTS")
    paused = GOAL / "USER_PAUSE_20261204T125807Z.json"
    require(str(NATIVE) not in paused.read_text(), "TARGET_MENTIONED_IN_PAUSE_RECEIPT")
    historical = subprocess.check_output(
        ["ps", "-axww", "-o", "pid=,ppid=,stat=,command="], text=True,
    )
    matching = [line.strip() for line in historical.splitlines()
                if str(ORIGINAL) in line or "technical_bucket03_2010_production_v1/handoff.py" in line]
    require(not matching, "HISTORICAL_SCOPE_PROCESS_NOW_PRESENT")
    return paused


def preflight():
    paused = old_candidate_is_absent()
    generic_release = evidence.g.release()
    item, = (entry for entry in read(GENERIC / "PLAN.json")["scopes"]
             if entry["bucket"] == BUCKET and entry["year"] == YEAR)
    old, scope, target, prespecified, expected, wanted, input_sha, proof = evidence.verify_expected(item)
    assert old == ORIGINAL
    days = target["targets"][str(NATIVE)]
    samples = [row for row in wanted if row["key"][1] == f"SHARADAR:{NATIVE}"]
    assert len(days) == 16 and all(row["key"][0] in days for row in samples)
    assert len(samples) == 8 and all(row["state"] == "FINITE" for row in samples)
    full_scope = GOAL / "technical_full_history_scope_v1" / "BUCKET_YEAR_SCOPE.json"
    full = read(full_scope)
    bucket_year, = (row for row in full["rows"] if row["scope_id"] == SCOPE_ID)
    job, = (row for row in evidence.original.doc(bucket_year["year_scope"])["jobs"]
            if row["native"] == NATIVE)
    assert full["keys"] == 3_243_359_220 and len(full["rows"]) == 1024
    assert job["observations"] == len(days) and job["component_keys"] == 316 * len(days)
    assert job["observation_dates_sha256"] == evidence.digest(days)
    assert len({tuple(pair) for pair in prespecified["catalog_components"]}) == 316
    assert len({pair[0] for pair in prespecified["catalog_components"]}) == 265
    assert bucket_year["keys"] == target["component_keys"] == scope["component_keys"]
    assert len(scope["parts"]) == len({r["path"] for r in scope["parts"]})
    assert scope["prepared_bytes"] == sum(r["bytes"] for r in scope["parts"])
    history = FACTOR / "技术265进度统计" / "技术265进度_当前.json"
    status = read(history)
    return dict(
        scope=SCOPE_ID, native=NATIVE, observation_dates=days,
        target_component_keys=job["component_keys"], qualification_scope_keys=bucket_year["keys"],
        history_qualification_keys=full["keys"], definitions=265, components=316,
        original_dir=str(ORIGINAL), original_controls=[pin(ORIGINAL / name) for name in CONTROLS],
        original_expected_phase=proof, original_expectation=pin(ORIGINAL / "EXPECTED_READY.json"),
        original_ordered_dependencies=expected["ordered_dependencies"],
        prespecified_sample_count=len(samples), prespecified_sample_keys=[row["key"] for row in samples],
        original_input_binding=input_sha, price_part_pins=scope["parts"],
        input_controls=scope["input_controls"], qualification_index=scope["qual_index"],
        qualification_array=scope["qual_npz"], calendar=scope["calendar"],
        source_scope=pin(full_scope), inventory_scope=item["inventory_scope"],
        old_pause_receipt=pin(paused), generic_release=pin(GENERIC / "RELEASE.json"),
        generic_release_pin_count=len(generic_release["pins"]),
        latest_historical_technical_report=dict(
            proof=pin(history), as_of=status["at"], calculation_complete=status["calculation_complete"],
            acceptance=status.get("acceptance_passed", status.get("acceptance")),
            formal_credit=status["formal_credit"],
        ),
    )


def stage():
    data = preflight()
    RUN.mkdir()
    for source in data["original_controls"]:
        path = Path(source["path"])
        body = evidence.checked(source).read_bytes()
        dest = RUN / path.name
        with dest.open("xb") as stream:
            stream.write(body)
        assert pin(dest) == source | {"path": str(dest)}
    with (RUN / "recover.py").open("x", encoding="utf-8") as stream:
        stream.write("from pathlib import Path\nimport sys\n"
                     "sys.path.insert(0, str(Path(__file__).resolve().parents[1]))\n"
                     "from resume_price265 import worker\nworker()\n")
    write(RUN / "PREFLIGHT.json", data)


def verify_staged():
    data = read(RUN / "PREFLIGHT.json")
    assert data["native"] == NATIVE and data["scope"] == SCOPE_ID
    assert pin(GENERIC / "RELEASE.json") == data["generic_release"]
    for source in data["original_controls"]:
        assert pin(Path(source["path"])) == source
        assert pin(RUN / Path(source["path"]).name) == source | {
            "path": str(RUN / Path(source["path"]).name),
        }
    return data


def only_owned_writes(event, arguments):
    if event == "open":
        path, _, flags = arguments
        paths = (path,) if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC) else ()
    elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.chmod"):
        paths = arguments[:1]
    elif event in ("os.rename", "os.symlink", "os.link"):
        paths = arguments[:2]
    else:
        return
    for path in paths:
        if isinstance(path, (str, bytes, os.PathLike)):
            if not Path(os.fsdecode(path)).resolve().is_relative_to(RUN):
                raise PermissionError(f"OUTSIDE_ISOLATED_PRICE265_WORKSPACE: {path}")


def worker():
    mode, task = sys.argv[1:]
    assert (mode == "compute" and task.startswith(f"{NATIVE}_segment")) or (mode, task) == ("check", str(NATIVE))
    lock_fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    held = os.fstat(lock_fd)
    actual = LOCK.stat()
    assert (held.st_dev, held.st_ino) == (actual.st_dev, actual.st_ino)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    sys.addaudithook(only_owned_writes)
    verify_staged()
    adapter = evidence.g.bound("adapter", RUN)
    if mode == "compute":
        result = adapter.compute(NATIVE)
        segments = RUN / "segments"
        segments.mkdir(exist_ok=True)
        evidence.g.save(segments / (task + ".json"),
                        dict(pid=os.getpid(), native=NATIVE, result=result, effects=False))
    else:
        print(json.dumps(adapter.check(NATIVE), ensure_ascii=False))


def phase(lease, mode, task):
    directory = RUN / "native" / task
    directory.mkdir(parents=True)
    argv = [sys.executable, "-B", "-u", str(RUN / "recover.py"), mode, task]
    environment = os.environ | {
        "V12_PRICE265_SHARED_LOCK_FD": str(lease.fileno()),
        "TMPDIR": str(RUN / "tmp"),
    }
    for prefix in ("OMP", "OPENBLAS", "MKL", "ARROW"):
        environment[prefix + "_NUM_THREADS"] = "2"
    environment["VECLIB_MAXIMUM_THREADS"] = "2"
    log_path = directory / f"{mode}.log"
    with log_path.open("xb") as log:
        start = time.monotonic()
        child = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, cwd=RUN,
                                 env=environment, pass_fds=(lease.fileno(),), start_new_session=True)
        identity = process_identity(child.pid)
        reason = None
        peak = 0
        try:
            write(directory / f"{mode}.launch.json",
                  dict(pid=child.pid, identity=identity, argv=argv, rss_cap=CAP,
                       shared_lock=str(LOCK), lock_fd_inherited=True))
            while child.poll() is None:
                peak = max(peak, group_rss().get(child.pid, 0))
                if peak > CAP or time.monotonic() - start > 7200 or log_path.stat().st_size > 16 << 20:
                    reason = "RESOURCE_OR_TIME_LIMIT"
                    os.killpg(child.pid, signal.SIGTERM)
                    break
                time.sleep(.5)
        except BaseException:
            reason = "SUPERVISOR_INTERRUPTED"
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
            raise
        finally:
            try:
                code = child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                code = child.wait()
            write(directory / f"{mode}.exit.json",
                  dict(pid=child.pid, identity=identity, native_exit=code, reason=reason,
                       source="OWN_SUBPROCESS_WAIT", peak_sampled_rss=peak,
                       seconds=time.monotonic() - start, effects=False))
    evidence.need(identity is not None and code == 0 and reason is None,
                  f"NATIVE_PHASE_FAILED: {mode} {task} exit={code} log={log_path}")


def compute():
    verify_staged()
    old_candidate_is_absent()
    with LOCK.open("a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("SHARED_V12_HEAVY_LOCK_BUSY", file=sys.stderr)
            return 75
        (RUN / "tmp").mkdir(exist_ok=True)
        # Sixteen dates take four blocks, within the original 12-block phase.
        task = f"{NATIVE}_segment001"
        for mode, key in (("compute", task), ("check", str(NATIVE))):
            directory = RUN / "native" / key
            if directory.exists():
                # Do not overwrite a stopped or failed native phase.
                evidence.original.phase(RUN, key, mode)
            else:
                phase(lease, mode, key)
            if mode == "compute":
                assert read(RUN / "segments" / (task + ".json"))["result"]["complete"] is True
    return 0


def readback():
    data = verify_staged()
    old_candidate_is_absent()
    original = evidence.original
    original_checked = original.checked

    def checked(ref):
        path = Path(ref["path"])
        if path.is_relative_to(RUN):
            assert path.resolve(strict=True) == path and pin(path) == ref
            return path
        return original_checked(ref)

    original.checked = checked
    target = read(RUN / "TARGETS.json")
    scope = read(RUN / "SCOPE_READY.json")
    expectation = read(RUN / "EXPECTED_READY.json")
    complete, = (r for r in scope["input_controls"] if Path(r["path"]).name == "INPUT_COMPLETE.json")
    binding = evidence.digest([*(pin(RUN / name) for name in CONTROLS[:4]), complete, *scope["parts"]])
    wanted = expectation["expected_rows"] + expectation["stc_expected_rows"]
    verify = evidence.native_reader(BUCKET)
    record, states = verify(RUN, target, scope, expectation, wanted, binding, NATIVE, RUN)
    assert record["keys"] == data["target_component_keys"] and record["samples"] == data["prespecified_sample_count"]
    artifact_pins = [pin(path) for path in sorted(RUN.rglob("*"))
                     if path.is_file() and path.name != "READBACK.json"]
    write(RUN / "READBACK.json", dict(
        run_status="ISOLATED_NATIVE_YEAR_CHECKED", record=record, observed_states=dict(states),
        full_structure_differences=0, finite_sample_comparisons=record["samples"],
        finite_sample_differences=0, controls_byte_identical_to_original=True,
        shared_ledger_credit=0, artefacts=artifact_pins,
    ))
    print(json.dumps({"keys": record["keys"], "samples": record["samples"], "states": states}))


if __name__ == "__main__":
    command, = sys.argv[1:]
    sys.exit({"stage": stage, "compute": compute, "readback": readback}[command]())
