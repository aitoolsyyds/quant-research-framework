"""Serial two-thread native trials with per-child resource and actual exit receipts."""
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import sys
from time import monotonic, sleep

from shared import DISK_RESERVE, MEMORY_CAP, PYTHON, PROJECT, THREAD_ENV, WAVE, need, pin, read, write, wire


def now():
    return datetime.now(timezone.utc).isoformat()


def pressure():
    sample = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                            capture_output=True, text=True, check=False)
    value = sample.stdout.strip()
    return int(value) if sample.returncode == 0 and value.isdecimal() else None


def resources(pid):
    lines = subprocess.check_output(["ps", "-axo", "pid=,ppid=,%cpu=,rss=,comm="], text=True).splitlines()
    own, peers = [], []
    for line in lines:
        process, parent, cpu, rss, command = line.split(maxsplit=4)
        item = dict(pid=int(process), ppid=int(parent), cpu_percent=float(cpu),
                    rss_bytes=int(rss)*1024, executable=Path(command).name)
        if item["pid"] == pid or item["ppid"] == pid:
            own.append(item)
        elif item["cpu_percent"] >= 5:
            peers.append(item)
    return dict(at=now(), private_processes=own, load_average=os.getloadavg(),
                busy_peers=sorted(peers, key=lambda item: -item["cpu_percent"])[:12])


def run_worker(run, label, native, side, done=0, count=0):
    folder = run / "processes"
    evidence = run / "receipts" / (label + ".json")
    wait_path = folder / (label + ".json")
    std_out = folder / (label + ".stdout")
    std_err = folder / (label + ".stderr")
    samples_path = folder / (label + ".resources.jsonl")
    executable = WAVE / "candidate/worker.py"
    argv = [str(PYTHON), "-B", "-u", str(executable), str(run), str(native), side, str(done), str(count), evidence.name]
    timing = monotonic()
    started = now()
    host = pressure()
    space = shutil.disk_usage(run).free
    if host != 1 or space < DISK_RESERVE:
        write(wait_path, dict(label=label, argv=argv, pid=None, exit=None, resource_stop="HOST_PRESTART_GATE",
                              vm_pressure=host, free_bytes=space, started_at=started))
        return 75
    limits = {key: "2" for key in THREAD_ENV}
    halted = None
    max_rss = 0
    with std_out.open("xb") as out, std_err.open("xb") as err, samples_path.open("xb") as log:
        worker = subprocess.Popen(argv, cwd=PROJECT, env=os.environ | limits | {"PYTHONDONTWRITEBYTECODE": "1"},
                                  stdout=out, stderr=err, start_new_session=True)
        write(folder / (label + ".launch.json"), dict(pid=worker.pid, parent_pid=os.getpid(), argv=argv,
              side=side, start_block=done, max_new_blocks=count, started_at=started, code=pin(executable),
              thread_environment=limits, memory_cap_bytes=MEMORY_CAP, disk_reserve_bytes=DISK_RESERVE))
        last_log = 0
        while worker.poll() is None:
            rss = subprocess.run(["ps", "-o", "rss=", "-p", str(worker.pid)], capture_output=True, text=True)
            rss_value = rss.stdout.strip()
            if rss_value.isdecimal():
                max_rss = max(max_rss, int(rss_value)*1024)
            t = monotonic()
            if t - last_log >= 5:
                sample = resources(worker.pid)
                host = pressure()
                space = shutil.disk_usage(run).free
                sample.update(vm_pressure=host, free_bytes=space)
                log.write(wire(sample) + b"\n")
                log.flush()
                max_rss = max(max_rss, sum(p["rss_bytes"] for p in sample["private_processes"]))
                last_log = t
            if max_rss >= MEMORY_CAP or host is None or host >= 4 or space < DISK_RESERVE or t - timing >= 1200:
                halted = "PRIVATE_HOST_OR_WORKER_RESOURCE_LIMIT"
                os.killpg(worker.pid, 9)
                break
            sleep(0.4)
        exit_code = worker.wait()
    write(wait_path, dict(label=label, argv=argv, pid=worker.pid, exit=exit_code,
                          parent_pid=os.getpid(), elapsed_s=monotonic()-timing, started_at=started, ended_at=now(),
                          host_vm_pressure=host, free_bytes=space, thread_environment=limits, peak_sampled_rss=max_rss,
                          resource_stop=halted, resource_samples=pin(samples_path),
                          stdout=pin(std_out), stderr=pin(std_err), receipt=pin(evidence) if evidence.exists() else None))
    print(f"{label} pid={worker.pid} exit={exit_code}", flush=True)
    return exit_code


def main():
    mode, name = sys.argv[1:3]
    need(mode in {"preflight", "complete"} and Path(name).name == name and name.startswith("run_"),
         "Exact Wave17 run name")
    run = WAVE / name
    if mode == "preflight":
        run.mkdir()
        for path in ("processes", "receipts"):
            (run / path).mkdir()
    with (run / "driver.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if mode == "preflight":
            steps = [("122988_cold_00", 122988, "cold", 0, 1), ("641950_cold_00", 641950, "cold", 0, 1)]
        else:
            from schedule import complete_steps
            steps = complete_steps(run)
        write(run / (mode + "_PLAN.json"), dict(at=now(), parent_pid=os.getpid(), steps=steps))
        statuses = {}
        stopped_natives = set()
        for label, *args in steps:
            if args[0] in stopped_natives:
                continue
            exit_code = run_worker(run, label, *args)
            statuses[label] = exit_code
            if mode == "complete" and exit_code:
                stopped_natives.add(args[0])
        write(run / (mode + "_WAIT.json"), dict(at=now(), parent_pid=os.getpid(), stages=statuses,
              status="PASS" if len(statuses) == len(steps) and all(rc == 0 for rc in statuses.values()) else "ISSUES"))
        return 0 if all(rc == 0 for rc in statuses.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
