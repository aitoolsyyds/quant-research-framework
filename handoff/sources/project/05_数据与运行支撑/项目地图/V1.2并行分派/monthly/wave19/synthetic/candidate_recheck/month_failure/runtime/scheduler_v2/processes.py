"""Registered worker subprocesses, bounded logs and local resource readings."""

from dataclasses import dataclass
from hashlib import sha256
import ctypes
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

from contracts import ContractError, control, digest, encoded, require


def ps(*args):
    return subprocess.check_output(["/bin/ps", *args], text=True, timeout=5)


def process_identity(pid):
    if pid is None:
        return None
    if sys.platform == "darwin":
        return darwin_identity(pid)
    if sys.platform.startswith("linux"):
        try:
            tail = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
            group, start = int(tail[2]), tail[19]
            if tail[0] == "Z":
                return None
            boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        except (FileNotFoundError, ProcessLookupError):
            return None
        return group, sha256(f"{boot}|{pid}|{group}|{start}".encode()).hexdigest()
    raise ContractError("HOST_PROCESS_IDENTITY_UNAVAILABLE")


class ProcBSDInfo(ctypes.Structure):
    # Darwin sys/proc_info.h: proc_bsdinfo, PROC_PIDTBSDINFO=3, MAXCOMLEN=16.
    _fields_ = [("leading", ctypes.c_uint32*12), ("comm", ctypes.c_char*16), ("name", ctypes.c_char*32),
                ("nfiles", ctypes.c_uint32), ("pgid", ctypes.c_uint32), ("trailing", ctypes.c_uint32*4),
                ("start_sec", ctypes.c_uint64), ("start_usec", ctypes.c_uint64)]


def darwin_identity(pid):
    if not hasattr(darwin_identity, "proc"):
        lib = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        darwin_identity.proc = lib.proc_pidinfo
        darwin_identity.proc.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int)
        darwin_identity.proc.restype = ctypes.c_int
    row = ProcBSDInfo()
    n = darwin_identity.proc(pid, 3, 0, ctypes.byref(row), ctypes.sizeof(row))
    if n == 0:
        return None
    require(n == ctypes.sizeof(row) and row.leading[3] == pid, "DARWIN_PROCESS_IDENTITY_UNAVAILABLE")
    if row.leading[1] == 5:  # SZOMB
        return None
    require(row.start_sec > 0 and row.start_usec < 1_000_000, "DARWIN_PROCESS_START_INVALID")
    key = f"{pid}|{row.pgid}|{row.start_sec}|{row.start_usec}"
    return row.pgid, sha256(key.encode()).hexdigest()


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
    claim_token: str = ""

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


def spawn(task, identity, phase, mode, attempt, resource, state, lock_fd, log_limit, claim_token,
          production_lease_fd=None):
    directory = state / "attempts" / task["id"] / f"{phase}-{attempt:03d}"
    directory.mkdir(parents=True)
    command = task["command"] if phase == "compute" else task["check_command"]
    env = child_env(task["id"], identity, mode, attempt, directory / "receipt.json", resource["threads"])
    guarded = [sys.executable, "-B", str(Path(__file__).resolve()), "worker", str(directory),
               claim_token, str(lock_fd)]
    descriptors = (lock_fd,)
    if production_lease_fd is not None:
        guarded.extend(("--production-lease-fd", str(production_lease_fd)))
        descriptors += (production_lease_fd,)
    guarded.extend(command)
    process = subprocess.Popen(guarded, cwd=task["cwd"], env=env, shell=False, start_new_session=True,
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               pass_fds=descriptors)
    require(process.stdout is not None, "WORKER_STDOUT_UNAVAILABLE")
    os.set_blocking(process.stdout.fileno(), False)
    return Worker(process.pid, process, task["id"], phase, mode, directory, resource,
                  time.monotonic()+task["timeout_seconds"], log_limit, claim_token=claim_token)


def write_marker(path, value):
    temporary = path.with_name("." + path.name)
    with temporary.open("xb") as stream:
        stream.write(encoded(value))
        stream.flush()
        os.fsync(stream.fileno())
    os.link(temporary, path)
    temporary.unlink()


def supervise(directory, token, lease_fd, command, production_lease_fd=None):
    # Record a stable identity before launching any adapter. The adapter stays in this process
    # group and inherits the scheduler lease if the two supervisors are interrupted.
    pid = os.getpid()
    group, identity = process_identity(pid)
    require(group == pid and os.fstat(lease_fd), "UNOWNED_WORKER_GROUP")
    cancel = False

    def stopping(_sig, _frame):
        nonlocal cancel
        cancel = True

    for signum in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(signum, stopping)
    launch = {"claim_token": token, "pid": pid, "pgid": group, "start_identity": identity,
              "argv_sha256": digest(command)}
    descriptors = (lease_fd,)
    if production_lease_fd is not None:
        private = os.fstat(lease_fd)
        production = os.fstat(production_lease_fd)
        require((private.st_dev, private.st_ino) != (production.st_dev, production.st_ino),
                "PRODUCTION_AND_PRIVATE_LEASE_MUST_DIFFER")
        descriptors += (production_lease_fd,)
        launch["production_lease"] = {"fd": production_lease_fd, "device": production.st_dev,
                                      "inode": production.st_ino}
    write_marker(directory/"worker_launched.json", launch)
    if cancel:
        return 143
    try:
        child = subprocess.Popen(command, shell=False, pass_fds=descriptors)
    except OSError as exc:
        print(f"ADAPTER_SPAWN_ERROR {exc}", file=sys.stderr, flush=True)
        return 126
    member = process_identity(child.pid)
    if member is not None:
        require(member[0] == group, "ADAPTER_ESCAPED_WORKER_GROUP")
        write_marker(directory/"adapter_launched.json",
                     launch | {"adapter_pid": child.pid, "adapter_start_identity": member[1]})
    if cancel and child.poll() is None:
        child.terminate()
    code = child.wait()
    write_marker(directory/"worker_completed.json", launch | {"native_exit": code, "adapter_pid": child.pid})
    return code if code >= 0 else 128-code


def launch_proof(directory, token):
    path = directory/"worker_launched.json"
    if not path.is_file():
        return None
    launch = control(path, 4096)
    require(launch["claim_token"] == token and launch["pid"] == launch["pgid"]
            and isinstance(launch["start_identity"], str), "WORKER_LAUNCH_IDENTITY_DRIFT")
    return launch


def completion_proof(directory, launch):
    path = directory/"worker_completed.json"
    if not path.is_file():
        return None
    result = control(path, 4096)
    require(launch is not None and all(result[k] == v for k,v in launch.items())
            and type(result["native_exit"]) is int and type(result["adapter_pid"]) is int,
            "WORKER_COMPLETION_IDENTITY_DRIFT")
    return result


def adapter_proof(directory, launch):
    path = directory/"adapter_launched.json"
    if not path.is_file():
        return None
    document = control(path, 4096)
    require(launch is not None and all(document[k] == v for k,v in launch.items())
            and type(document["adapter_pid"]) is int and isinstance(document["adapter_start_identity"], str),
            "ADAPTER_LAUNCH_IDENTITY_DRIFT")
    return document


if __name__ == "__main__":
    require(len(sys.argv) >= 6 and sys.argv[1] == "worker", "INTERNAL_WORKER_ENTRY")
    command = sys.argv[5:]
    production_lease_fd = None
    if command[0] == "--production-lease-fd":
        require(len(command) >= 3, "INTERNAL_PRODUCTION_LEASE_ARGUMENTS")
        production_lease_fd = int(command[1])
        command = command[2:]
    raise SystemExit(supervise(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]), command,
                               production_lease_fd=production_lease_fd))
