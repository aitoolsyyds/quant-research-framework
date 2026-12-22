"""Read-only source/restore inventory. Run on Mac or Linux/WSL, never follow links."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import unicodedata


def canonical(value):
    return unicodedata.normalize("NFC", str(value))


def state(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, info.st_mode, info.st_nlink)


def digest(path, before):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
        if state(os.fstat(stream.fileno())) != state(before):
            raise RuntimeError(f"Replaced before reading: {path}")
        result = hashlib.file_digest(stream, "sha256").hexdigest()
        if state(os.fstat(stream.fileno())) != state(before):
            raise RuntimeError(f"Changed while reading: {path}")
    return result


def records(root, exclude=()):
    if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir():
        raise ValueError("Use a physical, absolute directory")
    device = root.stat().st_dev
    groups = {}

    def walk(path):
        info = path.lstat()
        if info.st_dev != device:
            raise ValueError(f"Unexpected mount: {path}")
        key = canonical(path.relative_to(root))
        mode = info.st_mode
        if stat.S_ISDIR(mode):
            yield [key, "dir"]
            names = {}
            for child in path.iterdir():
                if child in exclude:
                    continue
                name = canonical(child.name)
                if name in names:
                    raise ValueError(f"Unicode collision: {child}")
                names[name] = child
            for name in sorted(names):
                yield from walk(names[name])
        elif stat.S_ISLNK(mode):
            yield [key, "symlink", canonical(os.readlink(path))]
        elif stat.S_ISREG(mode):
            group = (info.st_dev, info.st_ino)
            if group in groups:
                anchor, initial = groups[group]
                if initial != state(info):
                    raise RuntimeError(f"Changed hard link: {key}")
                yield [key, "hardlink", anchor]
            else:
                if info.st_nlink > 1:
                    groups[group] = (key, state(info))
                yield [key, "file", info.st_size, digest(path, info), mode & 0o111, info.st_mtime_ns]
        else:
            raise ValueError(f"Special file requires separate review: {key}")
        if state(path.lstat()) != state(info):
            raise RuntimeError(f"Changed during scan: {key}")

    yield from walk(root)


def compare(expected, actual):
    def unique(rows):
        by_path = {}
        for row in rows:
            if row[0] in by_path:
                raise ValueError(f"Duplicate: {row[0]}")
            by_path[row[0]] = row[1:]
        if by_path.get(".") != ["dir"]:
            raise ValueError("Missing root")
        return by_path

    left, right = unique(expected), unique(actual)
    for name in sorted(left.keys() | right.keys()):
        if name not in left:
            yield name, "extra"
        elif name not in right:
            yield name, "missing"
        elif left[name] != right[name]:
            yield name, "changed", left[name][0], right[name][0]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--against", type=Path)
    args = parser.parse_args()
    actual = records(args.root)
    if args.against:
        with args.against.open(encoding="utf-8") as source:
            failures = 0
            for diff in compare(map(json.loads, source), actual):
                print(json.dumps(diff))
                failures += 1
            print(f"differences={failures}")
            raise SystemExit(int(failures != 0))
    for row in actual:
        print(json.dumps(row, separators=(",", ":")))
