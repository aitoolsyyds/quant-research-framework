"""Own the exact read-only witness child and seal its real wait and custody."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import sidecar as S

PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
PY = PROJECT / ".venv-qlib/bin/python"
THREADS = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS",
           "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS", "BLIS_NUM_THREADS")
CAP = 1 << 30
LIMIT = 600


def now():
    return datetime.now(timezone.utc).isoformat()


def write(path, row):
    with path.open("x", encoding="utf-8") as out:
        json.dump(row, out, indent=2, ensure_ascii=False)
        out.flush()
        os.fsync(out.fileno())
    return S.pin(path)


def observe_host():
    pressure = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True))
    cpus = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.logicalcpu"], text=True))
    return {"pressure": pressure, "logical_cpus": cpus, "load_averages": os.getloadavg()}


def main():
    S.need(len(sys.argv) == 2 and sys.argv[1].startswith("run-")
           and sys.argv[1].removeprefix("run-").isdigit(), "UNIQUE_WITNESS_RUN_NAME_REQUIRED")
    start = observe_host()
    S.need(start["pressure"] == 1 and start["load_averages"][0] < start["logical_cpus"] / 2, "WITNESS_WAIT_HOST_CAPACITY")
    run = HERE / sys.argv[1]
    run.mkdir()
    command = ["/usr/bin/nice", "-n", "19", str(PY), "-I", "-B", str(HERE / "witness.py"), str(run)]
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "TMPDIR", "LANG", "LC_ALL", "TZ", "SYSTEM_VERSION_COMPAT")}
    env.update({t: "1" for t in THREADS})
    stdout, stderr = run / "witness.stdout.json", run / "witness.stderr.log"
    launched_at = monotonic()
    sampled = 0
    over_pressure = 0
    reason = None
    with stdout.open("x") as out, stderr.open("x") as err:
        with subprocess.Popen(command, cwd=PROJECT, env=env, stdout=out, stderr=err) as child:
            launch = write(run / "WITNESS_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid,
                           "argv": command, "at": now(), "host_at_start": start, "rss_cap_bytes": CAP,
                           "wall_cap_s": LIMIT, "internal_threads": 1, "nice": 19, "production_lock_opened": False})
            print(f"{child.pid} {launch['path']}", flush=True)
            lap = 0
            while child.poll() is None:
                rss = subprocess.run(["/bin/ps", "-p", str(child.pid), "-o", "rss="], text=True, capture_output=True, timeout=2)
                if rss.stdout.strip().isdigit():
                    sampled = max(sampled, int(rss.stdout.strip()) * 1024)
                if lap % 5 == 0:
                    host = observe_host()
                    over_pressure = over_pressure + 1 if host["pressure"] != 1 else 0
                if sampled > CAP or monotonic() - launched_at > LIMIT or over_pressure >= 2:
                    reason = "RSS_CAP" if sampled > CAP else "WALL_CAP" if monotonic() - launched_at > LIMIT else "HOST_PRESSURE"
                    child.terminate()
                    try:
                        child.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        child.kill()
                    break
                lap += 1
                sleep(1)
            code = child.wait()
    wait = write(run / "WITNESS_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "launch": launch,
                 "native_exit": code, "stdout": S.pin(stdout), "stderr": S.pin(stderr), "at": now(), "reason": reason,
                 "sampled_peak_rss_bytes": sampled, "wall_s": monotonic() - launched_at})
    print(wait["path"], flush=True)
    if code == 0:
        report = S.load(waited_header := S.pin(stdout))
        S.need(not stderr.read_bytes() and report["status"] == "PASS_ORIGINAL_C140_PREFIX_FULL_READBACK"
               and report["pid"] == child.pid and report["old_commit_count"] == 61 and report["old_keys"] == 76472
               and report["factor_calls"] == report["formal_credit"] == 0 and report["production_lock_opened"] is False,
               "ACTUAL_CHILD_RESULT_FAILED_FULL_WITNESS_CONTRACT")
        check = S.load(report["attestation"])
        S.need(len(check["ordered_commits"]) == 61 and sum(check["original_prefix_states"].values()) == 76472,
               "ALL_61_COMMITTED_BLOCKS_ARE_REQUIRED")
        custody = write(run / "WITNESS_CUSTODY.json", {"status": "ORIGINAL_C140_PREFIX_READBACK_CUSTODY_V1",
                       "attestation": report["attestation"], "wait": wait, "formal_credit": 0})
        S.check_custody(report["attestation"], wait, custody)
        print(custody["path"], flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
