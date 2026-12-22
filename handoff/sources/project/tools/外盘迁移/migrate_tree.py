"""Move one user-authorized result tree, with a verified external copy before local removal."""

import argparse
import fcntl
from hashlib import file_digest
import json
import os
from pathlib import Path
import plistlib
import shutil
import stat
import subprocess
import sys

SOURCE = Path("/Users/LOCAL_USER/Documents/项目/量化研究")
VOL = Path("/Volumes/量化研究数据")
ROOT = VOL / "计算结果"
UUID = "DD765DD9-0278-4964-A440-70D8D9DE2CBF"
MIGRATION = ROOT / ".迁移"


def volume_guard():
    info = plistlib.loads(subprocess.check_output(["diskutil", "info", "-plist", str(VOL)]))
    if info.get("VolumeUUID") != UUID or info.get("MountPoint") != str(VOL) or not info.get("Writable", True):
        raise RuntimeError("Expected external results volume is unavailable")
    if ROOT.stat().st_dev != VOL.stat().st_dev or ROOT.stat().st_dev == SOURCE.stat().st_dev:
        raise RuntimeError("Results are not on the expected external device")


def open_writers(source):
    data = subprocess.run(["lsof", "-nP", "-Fpcfan"], text=True, capture_output=True, check=True).stdout
    pid = fd = access = ""
    found = set()
    for line in data.splitlines():
        k, v = line[:1], line[1:]
        if k == "p":
            pid = v
        elif k == "f":
            fd, access = v, ""
        elif k == "a":
            access = v
        elif k == "n" and (v == str(source) or v.startswith(str(source) + "/")):
            if fd == "cwd" or access in {"w", "u"}:
                found.add((pid, fd, access, v))
    return sorted(found)


def rsync(source, dest, *flags):
    return subprocess.check_output(["/usr/bin/rsync", "-aH" if "--dry-run" in flags else "-aHE",
                                    *flags, "--", str(source) + "/", str(dest) + "/"],
                                   text=True, errors="backslashreplace")


def preserve_tree_mtime(source, dest):
    # macOS rsync truncates mtime to seconds. Frozen source manifests can pin nanoseconds.
    for folder, directories, files in os.walk(source, topdown=False, followlinks=False):
        original = Path(folder)
        for entry in [original, *(original / name for name in directories + files)]:
            target = dest / entry.relative_to(source)
            old = entry.lstat()
            new = target.lstat()
            if stat.S_IFMT(old.st_mode) != stat.S_IFMT(new.st_mode):
                raise RuntimeError(f"Cannot preserve timestamps for different file types: {entry}")
            if old.st_mtime_ns != new.st_mtime_ns:
                os.utime(target, ns=(new.st_atime_ns, old.st_mtime_ns), follow_symlinks=False)
                if target.lstat().st_mtime_ns != old.st_mtime_ns:
                    raise RuntimeError(f"Destination lost the source timestamp: {target}")


def verify_entry(script, source, destination):
    subprocess.run([sys.executable, "-B", str(script), str(source), str(destination)], check=True)


def compare(source, destination, is_tree, *, allow_missing_backup_files=False):
    if is_tree:
        flags = ("-O",) if allow_missing_backup_files else ("--delete",)
        return rsync(source, destination, "--checksum", "--dry-run", "--itemize-changes", *flags)
    with source.open("rb") as old, destination.open("rb") as new:
        if file_digest(old, "sha256").digest() != file_digest(new, "sha256").digest():
            return "File content differs"
    return ""


def recorded_migration(relative, destination, backup):
    ledger = MIGRATION / "已迁移.jsonl"
    if not ledger.exists():
        return None
    with ledger.open(encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_SH)
        records = (json.loads(line) for line in stream)
        matches = [record for record in records if record["path"] == str(relative)]
    if not matches:
        return None
    record = matches[-1]
    if (record["destination"] != str(destination) or record["source_backup"] != str(backup)
            or record["volume_uuid"] != UUID or record["original_path_verified"] is not True):
        raise RuntimeError(f"Existing migration receipt differs for {relative}")
    return record


def finish_migration(relative, source, dest, backup, verifier, *, previous=None):
    volume_guard()
    if backup.is_symlink() or (not backup.is_file() and not backup.is_dir()):
        raise RuntimeError(f"Unexpected local migration copy: {backup}")
    if source.resolve(strict=True) != dest or source.stat().st_dev != VOL.stat().st_dev:
        raise RuntimeError("Original entry does not resolve to external results")
    if held := open_writers(backup):
        raise RuntimeError(f"A process still references the previously local copy: {held}")
    is_tree = backup.is_dir()
    if difference := compare(backup, dest, is_tree,
                             allow_missing_backup_files=previous is not None and verifier is not None):
        raise RuntimeError(f"Local migration copy differs from external results: {difference[:1200]}")
    if previous is None:
        receipt = {"path": str(relative), "destination": str(dest), "volume_uuid": UUID,
                   "checksum_comparison": "no differences", "original_path_verified": True,
                   "source_backup": str(backup)}
        if verifier is not None:
            receipt["consumer_verifier"] = str(verifier)
        with (MIGRATION / "已迁移.jsonl").open("a", encoding="utf-8") as log:
            fcntl.flock(log, fcntl.LOCK_EX)
            log.write(json.dumps(receipt, ensure_ascii=False) + "\n")
            log.flush()
            os.fsync(log.fileno())
    volume_guard()
    if open_writers(backup):
        raise RuntimeError("A process still references the previously local copy")
    if is_tree:
        shutil.rmtree(backup)
    else:
        backup.unlink()
    print(f"MIGRATED {relative}", flush=True)


def move(relative, *, verifier=None):
    volume_guard()
    lock = MIGRATION / ".move.lock"
    if MIGRATION.resolve(strict=True) != MIGRATION:
        raise RuntimeError("Migration state must be stored directly on the results volume")
    descriptor = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o666)
    with os.fdopen(descriptor, "wb") as stream:
        opened = os.fstat(stream.fileno())
        if not stat.S_ISREG(opened.st_mode) or opened.st_dev != VOL.stat().st_dev:
            raise RuntimeError("Migration lock is not a regular file on the results volume")
        fcntl.flock(stream, fcntl.LOCK_EX)
        _move(relative, verifier=verifier)


def _move(relative, *, verifier):
    volume_guard()
    source, dest = SOURCE / relative, ROOT / relative
    if relative.is_absolute() or ".." in relative.parts or source == SOURCE:
        raise ValueError("Expected a relative approved output path")
    backup = source.with_name(f".{source.name}.迁移校验.本机")
    if backup.is_symlink():
        raise RuntimeError(f"Unexpected local migration copy: {backup}")
    if source.is_symlink():
        if source.resolve() != dest:
            raise ValueError("Path already points somewhere else")
        if backup.exists():
            previous = recorded_migration(relative, dest, backup)
            if previous is not None and previous.get("consumer_verifier"):
                original_verifier = Path(previous["consumer_verifier"])
                if verifier is not None and verifier != original_verifier:
                    raise ValueError("Recovery uses the original migration verifier")
                verifier = original_verifier
            if previous is None and verifier is None:
                raise ValueError("Supply the original verifier to finish an unrecorded migration")
            if verifier is not None:
                verify_entry(verifier, source, dest)
            finish_migration(relative, source, dest, backup, verifier, previous=previous)
            return
        if verifier is not None:
            verify_entry(verifier, source, dest)
        print(f"ALREADY_MIGRATED {relative}", flush=True)
        return
    if not source.exists() and backup.exists():
        if backup.resolve(strict=True) != backup or open_writers(backup):
            raise RuntimeError(f"Local migration copy cannot be restored safely: {backup}")
        backup.rename(source)
    is_tree = source.is_dir()
    if (not is_tree and not source.is_file()) or source.resolve() != source:
        raise FileNotFoundError(source)
    before = source.stat()
    if held := open_writers(source):
        raise RuntimeError(f"Open handles in {relative}: {held}")
    if dest.resolve() != dest:
        raise ValueError("Destination must be a direct path on the results volume")
    if is_tree:
        dest.mkdir(parents=True, exist_ok=True)
    else:
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists() and not dest.is_file():
            raise ValueError("Destination for a file must be a regular file")
    volume_guard()
    print(f"COPYING {relative}", flush=True)
    if is_tree:
        rsync(source, dest, "--partial")
        preserve_tree_mtime(source, dest)
    else:
        shutil.copy2(source, dest)
    print(f"VERIFYING {relative}", flush=True)
    if diff := compare(source, dest, is_tree):
        raise RuntimeError(f"Verified copy differs {relative}: {diff[:1200]}")
    volume_guard()
    if open_writers(source) or source.stat().st_ino != before.st_ino:
        raise RuntimeError("A source writer appeared during copying")
    if backup.exists() or backup.is_symlink():
        raise FileExistsError(backup)
    source.rename(backup)
    try:
        source.symlink_to(dest, target_is_directory=is_tree)
        if source.resolve() != dest or source.stat().st_dev != VOL.stat().st_dev:
            raise RuntimeError("Original entry does not resolve to external results")
        if verifier is not None:
            verify_entry(verifier, source, dest)
            if diff := compare(backup, dest, is_tree):
                raise RuntimeError(f"Entry verification changed the migrated files: {diff[:1200]}")
            if source.resolve(strict=True) != dest:
                raise RuntimeError("Original entry changed during verification")
        volume_guard()
    except BaseException:
        if source.is_symlink() and source.readlink() == dest:
            source.unlink()
        if not source.exists():
            backup.rename(source)
        raise
    finish_migration(relative, source, dest, backup, verifier)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-with", type=Path, help="Read-only Python verifier taking the original and external paths")
    parser.add_argument("paths", type=Path, nargs="+")
    args = parser.parse_args()
    verifier = args.verify_with.resolve(strict=True) if args.verify_with is not None else None
    for relative in args.paths:
        move(relative, verifier=verifier)
