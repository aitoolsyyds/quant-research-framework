"""Supervise the loopback Portal and reload Python changes between research jobs."""
import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True

from hashlib import sha256
from domains.control.storage import STATE as PORTAL_STATE, guard, verify_storage
from pathlib import Path
import os
import signal
import sqlite3
import subprocess
import time

ROOT = Path(__file__).resolve().parent
ADAPTERS = ROOT.parents[1] / "tools/v12_research_integrations"


def revision(frontend=True):
    files = [ROOT / "serve.py", *ROOT.glob("domains/**/*.py"), *ROOT.glob("domains/**/*.json"),
             *ADAPTERS.glob("*.py")]
    if frontend:
        files.extend((ROOT / "apps/web").glob("*"))
    body = [(str(path), path.stat().st_mtime_ns, path.stat().st_size)
            for path in sorted(files) if path.is_file()]
    return sha256(repr(body).encode()).hexdigest()


def busy():
    path = PORTAL_STATE / "research-integrations/jobs.sqlite3"
    if not path.exists():
        return False
    try:
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
            return bool(db.execute("SELECT 1 FROM jobs WHERE status IN ('queued','running') LIMIT 1").fetchone())
    except sqlite3.Error:
        return True


def main():
    # Unmodified legacy launch entries must never opt into the development supervisor.
    if "--reload" not in sys.argv:
        if len(sys.argv) != 1:
            raise SystemExit("Use serve.py for normal operation or dev_server.py --reload")
        from serve import main as preview
        return preview([])
    if sys.argv[1:] != ["--reload"]:
        raise SystemExit("Expected --reload only")
    verify_storage()
    for descriptor, name in ((1, "stdout.log"), (2, "stderr.log")):
        path = PORTAL_STATE / "background" / name
        if path.resolve(strict=True) != path or path.stat().st_dev != PORTAL_STATE.stat().st_dev:
            raise RuntimeError("Invalid T7 log path")
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
        try:
            os.dup2(fd, descriptor)
        finally:
            os.close(fd)
    stopping = False
    child = None

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while not stopping:
            current = revision(False)
            verify_storage()
            environment = guard.calculation_environment(PORTAL_STATE)
            environment["PORTAL_DEV_RELOAD"] = "1"
            device = PORTAL_STATE.stat().st_dev
            child = subprocess.Popen([sys.executable, "-B", str(ROOT / "serve.py")],
                                     cwd=ROOT, env=environment)
            while not stopping and child.poll() is None:
                time.sleep(1)
                if PORTAL_STATE.stat().st_dev != device or (ROOT / "local").resolve(strict=True) != PORTAL_STATE:
                    raise RuntimeError("T7 Portal state disconnected")
                if revision(False) != current and not busy():
                    break
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                child.wait()
            if not stopping:
                time.sleep(1)
    finally:
        if child is not None and child.poll() is None:
            child.send_signal(signal.SIGINT)
            child.wait()


if __name__ == "__main__":
    main()
