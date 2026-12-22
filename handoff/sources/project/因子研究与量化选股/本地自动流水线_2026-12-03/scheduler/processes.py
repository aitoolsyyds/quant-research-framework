"""Registered worker subprocesses, bounded logs and local resource readings."""

from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

from contracts import ContractError, require


def ps(*args):
    return subprocess.check_output(["/bin/ps", *args], text=True, timeout=5)


def process_identity(pid):
    try:
        row = ps("-ww", "-p", str(pid), "-o", "pgid=,lstart=,command=").strip().split(maxsplit=6)
    except subprocess.CalledProcessError:
        return None
    if len(row) != 7:
        return None
    group, *parts, command = row
    start = " ".join(parts)
    if sys.platform.startswith("linux"):
        try:
            tail = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
            start = tail[19]
        except (FileNotFoundError, ProcessLookupError):
            return None
    return int(group), sha256(f"{pid}|{group}|{start}|{command}".encode()).hexdigest()


def group_rss():
    groups = {}
    for line in ps("-axo", "pgid=,rss=,state=").splitlines():
        row = line.split()
        if len(row) != 3 or row[2].startswith("Z"):
            continue
        pgid, kib = map(int, row[:2])
        groups[pgid] = groups.get(pgid, 0) + kib*1024
    return groups


def memory_available():
    if sys.platform.startswith("linux"):
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1])*1024
    elif sys.platform == "darwin":
        total = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.memsize"], text=True, timeout=5))
        detail = subprocess.check_output(["/usr/bin/memory_pressure", "-Q"], text=True, timeout=5)
        match = re.search(r"System-wide memory free percentage:\s*(\d+)%", detail)
        if match:
            return total*int(match.group(1))//100
    raise ContractError("HOST_MEMORY_UNAVAILABLE")


def target_disk(path):
    while not path.exists():
        path = path.parent
    return shutil.disk_usage(path).free


def output_size(paths, cap):
    total = 0
    for path in paths:
        if path.is_symlink():
            raise ContractError(f"OUTPUT_SYMLINK {path}")
        if path.is_file():
            total += path.stat().st_size
        elif path.is_dir():
            for directory, dirs, names in os.walk(path, followlinks=False):
                for item in [*dirs, *names]:
                    p = Path(directory) / item
                    try:
                        if p.is_symlink():
                            raise ContractError(f"OUTPUT_SYMLINK {p}")
                        if p.is_file():
                            total += p.stat().st_size
                    except FileNotFoundError:
                        continue  # A running worker may have atomically renamed a staging file.
                    if total > cap:
                        return total
    return total


def child_env(task_id, identity, mode, attempt, receipt, threads):
    env = {k: os.environ[k] for k in ("HOME", "USER", "TMPDIR", "LANG", "LC_ALL", "TZ") if k in os.environ}
    env.update(PATH="/usr/bin:/bin:/usr/sbin:/sbin",
               PIPELINE_TASK_ID=task_id, PIPELINE_TASK_IDENTITY=identity,
               PIPELINE_ATTEMPT=str(attempt), PIPELINE_RUN_MODE=mode, PIPELINE_RECEIPT=str(receipt))
    for key in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "POLARS_MAX_THREADS", "MKL_NUM_THREADS",
                "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS"):
        env[key] = str(threads)
    return env


@dataclass
class Worker:
    pid: int
    process: subprocess.Popen
    task_id: str
    phase: str
    mode: str
    directory: Path
    resource: dict
    deadline: float
    log_limit: int
    log_written: int = 0
    log_dropped: int = 0
    peak_rss: int = 0
    last_rss: int = 0

    @property
    def receipt(self):
        return self.directory / "receipt.json"

    def drain(self, *, final=False):
        pipe = self.process.stdout
        with (self.directory / "worker.log").open("ab") as log:
            loops = 256 if final else 16
            for _ in range(loops):
                try:
                    chunk = os.read(pipe.fileno(), 65536)
                except BlockingIOError:
                    return
                if not chunk:
                    return
                available = self.log_limit - self.log_written
                payload = chunk[:available]
                log.write(payload)
                self.log_written += len(payload)
                self.log_dropped += len(chunk) - len(payload)

    def signal_group(self, sig):
        try:
            os.killpg(self.pid, sig)
        except ProcessLookupError:
            pass

    def stop(self):
        self.signal_group(signal.SIGTERM)
        try:
            self.process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            self.signal_group(signal.SIGKILL)
            self.process.wait(timeout=5)
        if self.pid in group_rss():
            self.signal_group(signal.SIGKILL)
            until = time.monotonic() + 3
            while self.pid in group_rss() and time.monotonic() < until:
                time.sleep(0.03)
        require(self.pid not in group_rss(), "OWNED_PROCESS_GROUP_STILL_LIVE")
        self.drain(final=True)


def spawn(task, identity, phase, mode, attempt, resource, state, lock_fd, log_limit):
    directory = state / "attempts" / task["id"] / f"{phase}-{attempt:03d}"
    directory.mkdir(parents=True)
    command = task["command"] if phase == "compute" else task["check_command"]
    env = child_env(task["id"], identity, mode, attempt, directory / "receipt.json", resource["threads"])
    process = subprocess.Popen(command, cwd=task["cwd"], env=env, shell=False, start_new_session=True,
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               pass_fds=(lock_fd,))
    require(process.stdout is not None, "WORKER_STDOUT_UNAVAILABLE")
    os.set_blocking(process.stdout.fileno(), False)
    return Worker(process.pid, process, task["id"], phase, mode, directory, resource,
                  time.monotonic()+task["timeout_seconds"], log_limit)
