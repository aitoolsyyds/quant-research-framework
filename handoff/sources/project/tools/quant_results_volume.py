"""Validate and launch quant calculations against the dedicated T7 volume."""

import argparse
from contextlib import contextmanager
import errno
import fcntl
import os
from pathlib import Path
import plistlib
import shutil
import stat
import subprocess

MOUNT = Path("/Volumes/量化研究数据")
ROOT = MOUNT / "计算结果"
UUID = "DD765DD9-0278-4964-A440-70D8D9DE2CBF"


def require_external_output(*paths):
    try:
        observed = subprocess.run(["/usr/sbin/diskutil", "info", "-plist", str(MOUNT)],
                                  capture_output=True, check=True, timeout=10)
        info = plistlib.loads(observed.stdout)
    except (OSError, subprocess.SubprocessError, plistlib.InvalidFileException) as exc:
        raise RuntimeError(f"Required external volume is not available at {MOUNT}") from exc
    if info.get("VolumeUUID") != UUID or info.get("MountPoint") != str(MOUNT) or info.get("Writable") is False:
        raise RuntimeError(f"Expected writable APFS volume {UUID} at {MOUNT}")
    device = MOUNT.stat().st_dev
    if not ROOT.is_dir() or ROOT.resolve() != ROOT or ROOT.stat().st_dev != device or not os.access(ROOT, os.W_OK):
        raise RuntimeError(f"External results directory is not writable: {ROOT}")
    if shutil.disk_usage(ROOT).free == 0:
        raise OSError(errno.ENOSPC, "No free space on the external results volume", str(MOUNT))
    for requested in paths:
        path = Path(requested).resolve()
        if not path.is_relative_to(ROOT):
            raise RuntimeError(f"Calculation output must be on the external volume: {requested}")
        existing = next(p for p in (path, *path.parents) if p.exists())
        if existing.stat().st_dev != device or not os.access(existing, os.W_OK):
            raise RuntimeError(f"Calculation output is not on the expected writable device: {requested}")
    return ROOT


@contextmanager
def external_output_lock(path):
    """Hold a regular lock file on the verified device without following a link."""
    path = Path(path)
    root = require_external_output(path)
    device = root.stat().st_dev
    parent = os.open(path.parent.resolve(), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if os.fstat(parent).st_dev != device:
            raise RuntimeError(f"Lock directory is not on the expected external device: {path.parent}")
        descriptor = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                             0o666, dir_fd=parent)
        try:
            opened = os.fstat(descriptor)
            if not stat.S_ISREG(opened.st_mode) or opened.st_dev != device:
                raise RuntimeError(f"Expected a regular lock file on the external results volume: {path}")
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            require_external_output(path)
            yield
        finally:
            os.close(descriptor)
    finally:
        os.close(parent)


def calculation_environment(*paths):
    root = require_external_output(*paths)
    temp = root / ".临时计算"
    require_external_output(temp)
    temp.mkdir(exist_ok=True)
    require_external_output(temp, *paths)
    return {**os.environ, "TMPDIR": str(temp), "TMP": str(temp), "TEMP": str(temp),
            "PYTHONDONTWRITEBYTECODE": "1"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", action="append", required=True, type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("specify a calculation command after --")
    try:
        environment = calculation_environment(*args.output)
    except (RuntimeError, OSError) as exc:
        parser.exit(2, f"{exc}\n")
    os.execvpe(command[0], command, environment)


if __name__ == "__main__":
    main()
