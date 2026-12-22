"""Retain the failed check; run a fresh, scoped readback and resume remaining production."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import traceback

import launch
from run_wave3 import append, stamp

prior = launch.prior
WORK = launch.WORK


def isolated_check(lease, native, run):
    task = run / "native" / f"{native}_isolated_check"
    task.mkdir(parents=True)
    argv = [sys.executable, "-B", "-u", str(WORK / "check_wave3.py"), str(native)]
    env = os.environ | {"V12_PRICE265_SHARED_LOCK_FD": str(lease.fileno()), "TMPDIR": str(run / "tmp")}
    for key in ("OMP", "OPENBLAS", "MKL", "ARROW"):
        env[key + "_NUM_THREADS"] = "2"
    env["VECLIB_MAXIMUM_THREADS"] = "2"
    log = task / "check.log"
    with log.open("xb") as stream:
        start = time.monotonic()
        child = subprocess.Popen(argv, stdout=stream, stderr=subprocess.STDOUT, cwd=run,
                                 env=env, pass_fds=(lease.fileno(),), start_new_session=True)
        identity = prior.process_identity(child.pid)
        peak, reason = 0, None
        try:
            prior.write(task / "check.launch.json", dict(pid=child.pid, identity=identity,
                       argv=argv, rss_cap=prior.CAP, shared_lock=str(prior.LOCK), lock_fd_inherited=True))
            while child.poll() is None:
                peak = max(peak, prior.group_rss().get(child.pid, 0))
                if peak > prior.CAP or time.monotonic() - start > 7200 or log.stat().st_size > 16 << 20:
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
            prior.write(task / "check.exit.json", dict(pid=child.pid, identity=identity,
                native_exit=code, reason=reason, source="OWN_SUBPROCESS_WAIT",
                peak_sampled_rss=peak, seconds=time.monotonic() - start, effects=False))
    assert identity is not None and code == 0 and reason is None, f"ISOLATED_CHECK_FAILED: {log}"
    append("ISOLATED_CHECK_EXIT", native=native, exit=prior.pin(task / "check.exit.json"))


def one(lease, native):
    launch.duplicate_gate(native)
    manifest = launch.check_manifest(native)
    run = prior.RUN
    assert not any((WORK.parent / "wave2" / run.name / name).exists()
                   for name in ("native", "runs", "READBACK.json"))
    (run / "tmp").mkdir(exist_ok=True)
    for i in range(1, manifest["compute_phases_at_most"] + 1):
        name = f"{native}_segment{i:03d}"
        used_prior = (run / "native" / name).exists()
        launch.phase_or_reuse(lease, "compute", name)
        row = prior.read(run / "segments" / (name + ".json"))
        phase = launch.E.original.phase(run, name, "compute")
        assert phase["pid"] == row["pid"] and row["native"] == native
        result = row["result"]
        append("COMPUTE_PHASE_REUSED" if used_prior else "COMPUTE_PHASE_EXIT",
               native=native, task=name, exit=phase["exit"], complete=result["complete"],
               published_blocks=result["published"])
        print(f"{stamp()} {name}: {result['published']} blocks, exit 0, reused={used_prior}", flush=True)
        if result["complete"]:
            break
    assert result["complete"]
    assert result["ready"] == prior.pin(run / "runs" / str(native) / "READY.json")
    isolated_check(lease, native, run)
    checked = prior.read(run / "READBACK.json")["record"]
    assert checked["ready"] == result["ready"]
    append("READBACK_COMPLETE", native=native, evidence=prior.pin(run / "READBACK.json"),
           keys=checked["keys"], samples=checked["samples"])
    print(f"{stamp()} {native}: {checked['keys']} keys, {checked['samples']} samples verified", flush=True)


def main():
    failed = WORK / "2010_03_176451/native/176451/check.exit.json"
    assert prior.read(failed)["native_exit"] == 1
    assert "PIN_PATH_SIZE_OR_SCOPE" in failed.with_name("check.log").read_text()
    with launch.compute_lease() as lease:
        stat = os.fstat(lease.fileno())
        seen = prior.LOCK.stat()
        assert (stat.st_dev, stat.st_ino) == (seen.st_dev, seen.st_ino)
        append("LOCK_ACQUIRED_FOR_RECOVERY", path=str(prior.LOCK), device=stat.st_dev,
               inode=stat.st_ino, pid=os.getpid(), identity=prior.process_identity(os.getpid()),
               command=list(sys.orig_argv), preserved_original_failure=prior.pin(failed))
        try:
            for native in launch.CANDIDATES:
                append("CANDIDATE_START", native=native)
                one(lease, native)
            append("ALL_CANDIDATES_READ_BACK")
        except BaseException as error:
            append("TERMINAL_ERROR", error=repr(error), trace=traceback.format_exc(), native=native)
            raise
        finally:
            append("LEAVING_LOCK_CONTEXT")


if __name__ == "__main__":
    main()
