"""Exercise live, failed and corrupted evidence using real subprocess exits and tiny private data."""
from contextlib import contextmanager
from fractions import Fraction
import fcntl
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
import time

import early_b

HERE = Path(__file__).resolve().parent
RUNNER = HERE / "fixture_runner.py"
FIXTURES = HERE / "fixtures"


@contextmanager
def displaced(path, content=None):
    old = path.with_name(path.name + ".test-retained")
    path.rename(old)
    if content is not None:
        path.write_bytes(content)
    try:
        yield
    finally:
        if path.exists():
            path.unlink()
        old.rename(path)


def bootstrap(name):
    root = Path(tempfile.mkdtemp(prefix=f"{name}-", dir=FIXTURES))
    os.environ["EARLY_B_FIXTURE_ROOT"] = str(root)
    r = early_b.load_runner(RUNNER)
    a = r.A
    r.OUT.mkdir(parents=True)
    a.HEAVY.touch(exist_ok=False)
    comparator = a.pin(RUNNER)
    reader = r.HOME/"reader.json"
    a.save(reader, {"members": {"adapter.py": comparator}})
    expected = r.HOME/"expected.json"
    values = [[i, str(Fraction(i, n+1))] for i in range(64) for n in range(46 if i < 36 else 45)]
    a.save(expected, {"expected": values})
    frozen = r.HOME/"frozen.json"
    a.save(frozen, {"fixture": True})
    policy = r.HOME/"policy.json"
    a.save(policy, {"adapter_controls": {"fiscal_comparator": comparator, "fiscal_reader_manifest": a.pin(reader),
           "fiscal_codec": comparator, "fiscal_wire": comparator}})
    a.save(r.STAGING, {"scope": r.SCOPE, "periods": r.PERIODS, "implementation": a.pin(r.CODE),
           "early_b_code": a.pin(early_b.CODE), "policy": a.pin(policy), "producer": comparator,
           "wrapper": comparator, "comparator": comparator, "independent_adapter": comparator,
           "readback_module": comparator, "expected": {r.PERIODS[0]: {"ready": a.pin(frozen),
                  "expected_rows": a.pin(expected), "frozen_sample_count": 2916}},
           "caps": {"rss_bytes": 4 * 2**30},
           "calendar": {r.PERIODS[0]: {"keys": 2916, "decision_at": "2018-05-01T20:00:01+00:00"}}})
    return r


def own_launch(r, fd, env):
    a = r.A
    lock = os.fstat(fd)
    sha = a.pin(r.STAGING)["sha256"]
    a.save(r.RUN/"admission.json", {"staged": a.pin(r.STAGING), "code": a.pin(r.CODE),
                                   "lock_inode": lock.st_ino, "lock_device": lock.st_dev})
    args = [str(a.PYTHON), "-B", "-u", str(r.CODE), "child", "compute", str(fd), sha]
    started = a.now()
    with (r.RUN/"producer.log").open("xb") as log:
        proc = subprocess.Popen(args, env=env, stdout=log, stderr=subprocess.STDOUT,
                                pass_fds=(fd,), start_new_session=True)
    ident = a.process_identity(proc.pid)
    assert ident and ident[0] == proc.pid
    record = {"pid": proc.pid, "at": started, "argv": args, "argv_sha256": a.digest(args),
              "observed_process_identity": list(ident), "heavy_lock_inode": lock.st_ino,
              "heavy_lock_device": lock.st_dev}
    a.save(r.RUN/"compute.launch.json", record)
    return proc, record


def await_file(path, child):
    end = time.monotonic()+10
    while not path.is_file():
        assert child.poll() is None and time.monotonic() < end
        time.sleep(.03)


def tested(name, early_mode=None, native_exit=0):
    r = bootstrap(name)
    a = r.A
    early_env = os.environ.copy()
    if early_mode:
        early_env["EARLY_B_FIXTURE_MODE"] = early_mode
    producer_env = os.environ.copy()
    producer_env["EARLY_B_FIXTURE_PRODUCER_EXIT"] = str(native_exit)
    with a.HEAVY.open("rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        producer, launch = own_launch(r, lock.fileno(), producer_env)
        probe = None
        try:
            report_path = early_b.directory(r, r.PERIODS[0])/"report.json"
            sentinel = r.HOME/"fixture-interruption" if early_mode else report_path
            def let_producer_finish():
                await_file(sentinel, producer)
                (r.HOME/"finish_producer").touch(exist_ok=False)
            controller = Thread(target=let_producer_finish)
            controller.start()
            early_b.PAUSE = 0.05
            native, probe = early_b.wait_with_first_month(r, producer, a.pin(r.STAGING)["sha256"],
                                                          lock.fileno(), early_env)
            controller.join(timeout=2)
            assert probe is not None and not controller.is_alive()
            early_exit = probe.worker.wait(timeout=5)
            a.save(r.RUN/"compute.exit.json", {"at": a.now(), "pid": producer.pid, "exit_code": native,
                   "argv": launch["argv"], "argv_sha256": launch["argv_sha256"], "source": "OWN_SUBPROCESS_WAIT",
                   "launched": a.pin(r.RUN/"compute.launch.json"), "sqlite_written": False,
                   "result_ready": a.pin(r.OUT/"RESULT_READY.json") if native == 0 else None})
            probe.finish(r)
        finally:
            if producer.poll() is None:
                producer.terminate()
                producer.wait(timeout=5)
            if probe and probe.worker.poll() is None:
                probe.worker.terminate()
                probe.worker.wait(timeout=5)
    assert native == native_exit and early_exit == (13 if early_mode else 0)
    return r, native, early_exit


def actual_case(r, expected_status, period=None):
    a = r.A
    selected = period or r.PERIODS[0]
    ready = a.read(r.OUT/"RESULT_READY.json")
    calls = []
    def original():
        calls.append(selected)
        # The fallback hook is isolated from altered fixture assets and returns a distinct marker.
        return {"independent_original_path_called": selected}
    result, proof = early_b.select(r, selected, ready, original)
    assert proof["status"] == expected_status
    if expected_status == "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT":
        assert not calls and result["independent_cases"] == 2916 and result["difference_count"] == 0
        second = r.PERIODS[1]
        early_b.readback(r, {"early_b_selection": {selected: proof, second: {"status": "ORIGINAL_B", "period": second}},
                             "results": {selected: result}})
    else:
        assert calls == [selected] and result == {"independent_original_path_called": selected}
    return proof


def main():
    FIXTURES.mkdir(exist_ok=True)
    ok, code, early_code = tested("success")
    valid = actual_case(ok, "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT")
    report = {"valid_posthoc_native_reuse": valid, "success_producer": code, "success_early_b": early_code}
    report["later_month_uses_original"] = actual_case(ok, "ORIGINAL_B", ok.PERIODS[1])
    folder = early_b.directory(ok, ok.PERIODS[0])
    expect_reject = "ORIGINAL_B_AFTER_EARLY_REJECTION"
    # The launch alone and the report alone cannot qualify.
    for name, path in (("missing_native_producer_wait", ok.RUN/"compute.exit.json"),
                       ("early_report_without_own_wait", folder/"wait.json"),
                       ("early_wait_without_report", folder/"report.json"),
                       ("missing_bucket", ok.OUT/"period=201804/bucket=17/commit.json"),
                       ("missing_payload", ok.OUT/"period=201804/bucket=17/facts.parquet")):
        with displaced(path):
            report[name] = actual_case(ok, expect_reject)
    for name, path in (("changed_payload", ok.OUT/"period=201804/bucket=18/facts.parquet"),
                       ("changed_bucket_commit", ok.OUT/"period=201804/bucket=18/commit.json"),
                       ("changed_expected_oracle", ok.HOME/"expected.json"),
                       ("changed_policy", ok.HOME/"policy.json"),
                       ("changed_readiness", ok.HOME/"frozen.json"),
                       ("changed_staging", ok.STAGING),
                       ("changed_attempt", ok.OUT/"attempt.json"),
                       ("changed_ready", ok.OUT/"RESULT_READY.json")):
        with displaced(path, path.read_bytes()+b" "):
            report[name] = actual_case(ok, expect_reject)
    # A changed final manifest is rejected even when parsed as JSON.
    ready_path = ok.OUT/"RESULT_READY.json"
    changed = ok.A.read(ready_path)
    changed["commits"][ok.PERIODS[0]]["commits"]["63"] = changed["commits"][ok.PERIODS[0]]["commits"]["62"]
    with displaced(ready_path, json.dumps(changed).encode()):
        report["changed_final_month_binding"] = actual_case(ok, expect_reject)
    assert actual_case(ok, "REUSED_EARLY_B_AFTER_REAL_NATIVE_EXIT") == valid

    failed, native, probe = tested("producer-nonzero", native_exit=31)
    report["failed_producer"] = {"producer_exit": native, "probe_exit": probe,
                                 "selection": actual_case(failed, expect_reject)}
    failed, native, probe = tested("checker-interrupted", early_mode="interrupted")
    report["checker_interrupted"] = {"producer_exit": native, "probe_exit": probe,
                                     "selection": actual_case(failed, expect_reject)}
    output = HERE/"ISOLATED_TESTS.json"
    ok.A.save(output, {"status": "PASS_ONLY_PRIVATE_SYNTHETIC_OUTPUT_AND_NATIVE_EXIT_REHEARSAL",
                       "real_production_launched": False, "actual_shared_lock_acquired": False,
                       "outcomes": report})
    print(json.dumps(ok.A.pin(output), ensure_ascii=False))


if __name__ == "__main__":
    main()
