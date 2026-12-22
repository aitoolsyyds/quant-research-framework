"""Optional earlier first-month comparison with fail-closed native final reuse."""
from dataclasses import dataclass
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import os
import resource
import subprocess
import sys

CODE = Path(__file__).resolve()
PAUSE = 4
MAX_FINISH_AFTER_PRODUCTION = 30
CAP = 2 * 2**30
MODE = "EARLY_B_MONTH_READONLY"
REJECT = (AssertionError, OSError, ValueError, KeyError, TypeError, AttributeError)


def acquire_route(r):
    a = r.A
    ref = a.pin(r.STAGING)
    stage = a.read(r.STAGING)
    assert Path(stage["early_b_code"]["path"]) == CODE and stage["periods"] == r.PERIODS
    a.checked(stage["early_b_code"])
    assert stage["scope"] == r.SCOPE and stage["implementation"] == a.pin(r.CODE)
    return ref, stage


def producer(r, stage_ref):
    a = r.A
    admission = a.read(r.RUN / "admission.json")
    launch_path = r.RUN / "compute.launch.json"
    identity_path = r.RUN / "compute.identity.json"
    launch, identity = map(a.read, (launch_path, identity_path))
    assert admission["staged"] == stage_ref and admission["code"] == a.pin(r.CODE)
    argv = launch["argv"]
    assert argv == [str(a.PYTHON), "-B", "-u", str(r.CODE), "child", "compute", argv[6], stage_ref["sha256"]]
    assert argv[6].isdigit() and a.digest(argv) == launch["argv_sha256"]
    assert launch["pid"] == identity["pid"] == identity["pgid"]
    assert launch["observed_process_identity"] == [identity["pgid"], identity["start_identity"]]
    assert stage_ref["sha256"] == identity["staged_sha256"]
    for coordinate in ("device", "inode"):
        assert (admission[f"lock_{coordinate}"] == launch[f"heavy_lock_{coordinate}"]
                == identity[f"inherited_lock_{coordinate}"])
    assert datetime.fromisoformat(launch["at"]) <= datetime.fromisoformat(identity["at"])
    return launch, identity, a.pin(launch_path), a.pin(identity_path)


def month_snapshot(r, period, stage_ref, stage):
    """Pin the current attempt, exact controls, and every atomically published bucket member."""
    a = r.A
    assert period == r.PERIODS[0]
    _, identity, launch_ref, id_ref = producer(r, stage_ref)
    handle = r.OUT / "attempt.json"
    attempt = a.read(handle)
    assert attempt["origin"] == "REAL" and attempt["pid"] == identity["pid"]
    assert attempt["plan"] == attempt["release"] == stage["policy"]
    for pin in (stage["policy"], stage["wrapper"], stage["producer"], stage["independent_adapter"],
                stage["comparator"], stage["expected"][period]["ready"],
                stage["expected"][period]["expected_rows"], stage["early_b_code"], stage["readback_module"]):
        a.checked(pin)
    policy = a.read(a.checked(stage["policy"]))
    controls = policy["adapter_controls"]
    assert controls["fiscal_comparator"] == stage["comparator"]
    kernel_pins = {k: controls[k] for k in ("fiscal_reader_manifest", "fiscal_codec", "fiscal_wire")}
    for pin in kernel_pins.values():
        a.checked(pin)
    reader = a.read(a.checked(kernel_pins["fiscal_reader_manifest"]))["members"]["adapter.py"]
    a.checked(reader)

    marker = r.OUT / f"commit_{period}.json"
    month = a.read(marker)
    want = stage["calendar"][period]
    assert month["retained_buckets"] == 0 and month["new_buckets"] == 64
    assert len(month["buckets"]) == 64 and month["keys"] == want["keys"]
    folder = r.OUT / f"period={period}"
    buckets = []
    payloads = []
    for bucket, entry in enumerate(month["buckets"]):
        directory = folder / f"bucket={bucket:02d}"
        path = directory / "commit.json"
        pin = entry["commit"]
        assert path == Path(pin["path"])
        item = a.read(a.checked(pin))
        assert entry["bucket"] == item["bucket"] == bucket
        assert item["period"] == period and item["decision_at"] == want["decision_at"]
        assert item["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and item["origin"] == "REAL"
        assert entry["keys"] == item["keys"] and entry["sample_keys"] == item["samples"]
        assert entry["typed_rows_sha256"] == item["typed_rows_sha256"]
        assert set(item["files"]) == r.A.E.FILES
        for label, member in sorted(item["files"].items()):
            assert Path(member["path"]) == directory / f"{label}.parquet"
            a.checked(member)
            payloads.append(member)
        buckets.append(pin)
    assert {p.name for p in folder.glob("bucket=*")} == {f"bucket={n:02d}" for n in range(64)}
    assert {str(p) for p in folder.rglob("*.parquet")} == {p["path"] for p in payloads}
    assert sum(item["keys"] for item in month["buckets"]) == want["keys"]
    assert sum(item["sample_keys"] for item in month["buckets"]) == 2916
    return {"scope": r.SCOPE, "period": period, "staging": stage_ref,
            "attempt": a.pin(handle), "producer_launch": launch_ref, "producer_identity": id_ref,
            "interpreter": a.pin(Path(a.PYTHON).resolve()), "policy": stage["policy"],
            "producer_code": stage["producer"], "wrapper_code": stage["wrapper"],
            "check_adapter": stage["independent_adapter"], "comparator": stage["comparator"],
            "observer_code": stage["early_b_code"], "readback_code": stage["readback_module"],
            "kernel_controls": kernel_pins | {"reader_code": reader},
            "expected": stage["expected"][period], "month_commit": a.pin(marker),
            "bucket_commits": buckets, "payloads": payloads}


def approved_result(r, period, snapshot, result):
    month = r.A.read(r.A.checked(snapshot["month_commit"]))
    assert result["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES"
    assert result["period"] == period and result["keys"] == month["keys"] and result["states"] == month["states"]
    assert result["sources"] == 162 and result["independent_cases"] == 2916
    assert result["difference_count"] == 0 and not result["difference_fields"] and not result["examples"]
    assert result["strictPIT"] is result["all_keys_independent_arithmetic"] is result["effects"] is False


def argv_for(r, sha, period, fd):
    return [str(r.A.PYTHON), "-B", "-u", str(CODE), "compare", str(r.CODE), sha, period, str(fd)]


def directory(r, period):
    return r.RUN / f"early-B-{period}"


def compare_child(r, sha, period, fd):
    """Run the existing B section in its own native process; publish private evidence."""
    a = r.A
    stage_ref, stage = acquire_route(r)
    assert stage_ref["sha256"] == sha and period == r.PERIODS[0]
    holder = os.fstat(fd)
    lock = a.HEAVY.stat()
    assert (holder.st_dev, holder.st_ino) == (lock.st_dev, lock.st_ino)
    _, compute, _, _ = producer(r, stage_ref)
    assert os.getppid() == compute["ppid"]
    assert a.process_identity(compute["pid"]) == (compute["pgid"], compute["start_identity"])
    start = a.now()
    ident = a.process_identity(os.getpid())
    assert ident and ident[0] == os.getpgrp()
    before = month_snapshot(r, period, stage_ref, stage)
    compared = r.compare_frozen_month(period, stage, dict(enumerate(before["bucket_commits"])))
    approved_result(r, period, before, compared)
    assert month_snapshot(r, period, stage_ref, stage) == before
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform != "darwin":
        rss *= 1024
    assert rss <= CAP
    a.save(directory(r, period) / "report.json",
           {"status": "COMPLETE_PRIVATE_EARLY_B", "at_start": start, "at_finish": a.now(),
            "pid": os.getpid(), "ppid": os.getppid(), "identity": list(ident), "scope": r.SCOPE,
            "lock_inode": holder.st_ino, "lock_device": holder.st_dev, "snapshot": before,
            "result": compared, "rss": rss})


@dataclass
class Probe:
    worker: subprocess.Popen
    launch_path: Path

    def finish(self, r):
        """Wait for the owned child and preserve the actual return code, including failure."""
        code = self.worker.poll()
        if code is None:
            try:
                code = self.worker.wait(timeout=MAX_FINISH_AFTER_PRODUCTION)
            except subprocess.TimeoutExpired:
                self.worker.terminate()
                try:
                    code = self.worker.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.worker.kill()
                    code = self.worker.wait()
        a = r.A
        launch = a.read(self.launch_path)
        path = self.launch_path.with_name("report.json")
        a.save(self.launch_path.with_name("wait.json"),
               {"at": a.now(), "pid": self.worker.pid, "exit_code": code, "argv": launch["argv"],
                "argv_sha256": launch["argv_sha256"], "source": "OWN_SUBPROCESS_WAIT",
                "launch": a.pin(self.launch_path), "report": a.pin(path) if path.is_file() else None})


def start_probe(r, sha, period, fd, env):
    """Called only by the exact compute parent on its original inherited lease."""
    a = r.A
    assert acquire_route(r)[0]["sha256"] == sha
    folder = directory(r, period)
    folder.mkdir()
    argv = argv_for(r, sha, period, fd)
    start = a.now()
    with (folder / "probe.log").open("xb") as log:
        worker = subprocess.Popen(argv, env=env, pass_fds=(fd,), stdin=subprocess.DEVNULL, stdout=log,
                                  stderr=subprocess.STDOUT, start_new_session=True)
    path = folder / "launch.json"
    try:
        ident = a.process_identity(worker.pid)
        assert ident and ident[0] == worker.pid
        a.save(path, {"at": start, "scope": r.SCOPE, "period": period, "pid": worker.pid, "ppid": os.getpid(),
                      "identity": list(ident), "argv": argv, "argv_sha256": a.digest(argv), "mode": MODE})
    except BaseException:
        if worker.poll() is None:
            worker.terminate()
        try:
            worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()
        raise
    return Probe(worker, path)


def wait_with_first_month(r, worker, sha, fd, env):
    """Use from the producer's existing own-wait loop after its launch receipt is durable."""
    period = r.PERIODS[0]
    marker = r.OUT / f"commit_{period}.json"
    probe = None
    while True:
        try:
            status = worker.wait(timeout=PAUSE)
        except subprocess.TimeoutExpired:
            if probe is None and marker.is_file() and not directory(r, period).exists():
                try:
                    # Two worker caps plus a GiB for wrapper/Arrow/transient allocation.
                    stage = acquire_route(r)[1]
                    if r.memory_available() >= stage["caps"]["rss_bytes"] + CAP + 2**30:
                        probe = start_probe(r, sha, period, fd, env)
                except REJECT as exc:
                    print(f"EARLY_B_FALLBACK {type(exc).__name__}: {exc}", flush=True)
            continue
        return status, probe


def validate(r, period, ready):
    """Require two real native waits and an unchanged complete attempt before accepting early B."""
    a = r.A
    stage_ref, stage = acquire_route(r)
    snapshot = month_snapshot(r, period, stage_ref, stage)
    launch_native, ident, launch_ref, _ = producer(r, stage_ref)
    term_native = a.read(r.RUN / "compute.exit.json")
    assert type(term_native["exit_code"]) is int and term_native["exit_code"] == 0
    assert term_native["source"] == "OWN_SUBPROCESS_WAIT" and term_native["sqlite_written"] is False
    assert term_native["launched"] == launch_ref and term_native["pid"] == ident["pid"]
    assert term_native["argv"] == launch_native["argv"] and term_native["argv_sha256"] == launch_native["argv_sha256"]

    ready_path = r.OUT / "RESULT_READY.json"
    assert term_native["result_ready"] == a.pin(ready_path)
    supplied_ready = a.read(ready_path)
    assert supplied_ready == ready and ready["native_scope"] == r.SCOPE and ready["policy"] == stage["policy"]
    assert ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and ready["effects"] is False
    assert Path(ready["result"]["path"]) == r.OUT / "result.json"
    body = a.read(a.checked(ready["result"]))
    assert body["months"][period] == a.read(a.checked(snapshot["month_commit"]))
    assert body["prepared_objects"] == 709 and body["prepared_bytes"] == 350760923
    assert body["original_inputs"] == body["independent_answer_reads"] == 0
    month = ready["commits"][period]
    assert not month["pending"] and not month["uncommitted"]
    assert month["commits"] == {str(i): pin for i, pin in enumerate(snapshot["bucket_commits"])}

    place = directory(r, period)
    paths = {name: place / f"{name}.json" for name in ("launch", "wait", "report")}
    launch, waited, report = (a.read(paths[k]) for k in ("launch", "wait", "report"))
    assert waited["source"] == "OWN_SUBPROCESS_WAIT" and type(waited["exit_code"]) is int and waited["exit_code"] == 0
    assert launch["mode"] == MODE and launch["scope"] == report["scope"] == r.SCOPE and launch["period"] == period
    assert launch["pid"] == waited["pid"] == report["pid"] and launch["pid"] != ident["pid"]
    assert launch["ppid"] == report["ppid"] == ident["ppid"]
    assert launch["identity"] == report["identity"] and launch["identity"][0] == launch["pid"]
    assert launch["argv"] == waited["argv"] == argv_for(r, stage_ref["sha256"], period, int(launch["argv"][-1]))
    assert a.digest(launch["argv"]) == launch["argv_sha256"] == waited["argv_sha256"]
    assert waited["launch"] == a.pin(paths["launch"]) and waited["report"] == a.pin(paths["report"])
    assert report["lock_inode"] == ident["inherited_lock_inode"] and report["lock_device"] == ident["inherited_lock_device"]
    parsed = {k: datetime.fromisoformat(s) for k, s in {
        "producer_start": ident["at"], "probe_launch": launch["at"], "probe_start": report["at_start"],
        "probe_finish": report["at_finish"], "probe_wait": waited["at"], "producer_wait": term_native["at"]}.items()}
    assert parsed["producer_start"] <= parsed["probe_launch"] <= parsed["probe_start"] < parsed["producer_wait"]
    assert parsed["probe_start"] <= parsed["probe_finish"] <= parsed["probe_wait"]
    assert report["status"] == "COMPLETE_PRIVATE_EARLY_B" and report["rss"] <= CAP
    assert report["snapshot"] == snapshot
    approved_result(r, period, snapshot, report["result"])
    return report["result"], {"status": "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT", "period": period,
                              **{name: a.pin(path) for name, path in paths.items()},
                              "compute_wait": a.pin(r.RUN / "compute.exit.json"),
                              "final_ready": a.pin(ready_path), "snapshot_sha256": a.digest(snapshot)}


def select(r, period, ready, compare):
    if period == r.PERIODS[0] and directory(r, period).is_dir():
        try:
            return validate(r, period, ready)
        except REJECT as exc:
            provenance = {"status": "ORIGINAL_B_AFTER_EARLY_REJECTION", "period": period,
                          "reason": f"{type(exc).__name__}: {exc}"}
            return compare(), provenance
    return compare(), {"status": "ORIGINAL_B", "period": period}


def readback(r, independent_report):
    """Called by the final verifier, while the original two-branch transaction remains the same."""
    ready = r.A.read(r.OUT / "RESULT_READY.json")
    selection = independent_report["early_b_selection"]
    assert set(selection) == set(r.PERIODS)
    for period, record in selection.items():
        assert period == record["period"]
        assert record["status"] in {"ORIGINAL_B", "ORIGINAL_B_AFTER_EARLY_REJECTION",
                                    "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT"}
        if record["status"] == "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT":
            result, proof = validate(r, period, ready)
            assert proof == record and result == independent_report["results"][period]


def load_runner(path):
    spec = spec_from_file_location("_fiscal_early_b_runner", path)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    assert module.CODE == path
    return module


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 6 and sys.argv[1] == "compare"
    compare_child(load_runner(Path(sys.argv[2])), sys.argv[3], sys.argv[4], int(sys.argv[5]))
