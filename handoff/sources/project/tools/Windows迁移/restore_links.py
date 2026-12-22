"""Apply a pinned link map to an offline, single-writer POSIX staging tree."""
import argparse
from collections import Counter
import gzip
import hashlib
import json
import os
from pathlib import Path
import posixpath

PIN = '8a76570b8a5df058d81b4e0c91f607b49500e93a0e0bc6d74ae68d6915aa1c8f'


def load(path):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != PIN:
        raise ValueError("Unexpected map")
    return [json.loads(line) for line in gzip.decompress(data).splitlines()]


def prepare(root, rows):
    if os.name != 'posix' or root.resolve(strict=True) != root or root == Path('/'):
        raise ValueError("Physical POSIX staging root required")
    for name in ('project', 't7'):
        folder = root / name
        if folder.is_symlink() or not folder.is_dir() or folder.stat().st_dev != root.stat().st_dev:
            raise ValueError(folder)
    seen = set()
    tasks = []
    counts = Counter()
    for name, kind, target in rows:
        parts = name.split('/')
        if (len(parts) < 2 or parts[0] not in ('project', 't7')
                or any(p in ('', '.', '..') for p in parts) or name in seen):
            raise ValueError(name)
        seen.add(name)
        if kind == 'external':
            counts['rebuild_environment'] += 1
            continue
        if kind not in ('indexed','review') or not target or target.startswith('/'):
            raise ValueError(name)
        rel = posixpath.normpath(posixpath.join(posixpath.dirname(name), target))
        if rel.split('/')[0] not in ('project', 't7'):
            raise ValueError(name)
        dest = root / name
        if dest.parent.resolve(strict=True) != dest.parent or dest.parent.stat().st_dev != root.stat().st_dev:
            raise ValueError(dest.parent)
        if dest.is_symlink():
            if os.readlink(dest) != target:
                raise FileExistsError(dest)
            counts['existing'] += 1
        elif dest.exists():
            raise FileExistsError(dest)
        else:
            counts['pending'] += 1
        expected_missing = (kind == 'review' and target == 'ABSENT' and
            name.endswith(('/behavior_dryrun/share/target/clock.parquet',
                           '/behavior_native/share/target/clock.parquet')))
        tasks.append((dest, target, expected_missing))
    return tasks, counts


def restore(root, rows, apply=False):
    tasks, counts = prepare(root, rows)
    if not apply:
        return counts
    for dest, target, _ in tasks:
        if not dest.is_symlink():
            dest.symlink_to(target)
            counts['created'] += 1
    counts['pending'] = 0
    for dest, target, expected_missing in tasks:
        if os.readlink(dest) != target or not dest.resolve().is_relative_to(root):
            raise ValueError(dest)
        if expected_missing:
            if os.path.lexists(dest.parent / target):
                raise ValueError(dest)
            counts['expected_dangling'] += 1
        else:
            resolved = dest.resolve(strict=True)
            if resolved.stat().st_dev != root.stat().st_dev:
                raise ValueError(dest)
            counts['resolved'] += 1
    return counts


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('mapping', type=Path)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    print(json.dumps(restore(args.root, load(args.mapping), args.apply)))
