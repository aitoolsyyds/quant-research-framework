"""Read-only portability survey. Never follow or copy symlinks."""
import json
import os
import re
import stat
import unicodedata
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VOLUME = Path("/Volumes/量化研究数据")
RESERVED = re.compile(r"^(?:con|prn|aux|nul|com[1-9¹²³]|lpt[1-9¹²³])(?:\.|$)", re.I)


def windows_name(name):
    return not (name.endswith((" ", ".")) or RESERVED.match(name)
                or any(ord(c) < 32 or c in '<>:"/\\|?*' for c in name))


def survey(root):
    counts = Counter()
    pending = [root]
    while pending:
        parent = pending.pop()
        names = set()
        with os.scandir(parent) as entries:
            for entry in entries:
                path = Path(entry.path)
                name = unicodedata.normalize("NFC", entry.name)
                if name.casefold() in names:
                    counts["case_or_normalization_risk"] += 1
                names.add(name.casefold())
                if not windows_name(name):
                    counts["windows_name_risk"] += 1
                if len(str(path.relative_to(root)).encode("utf-16-le")) // 2 >= 240:
                    counts["relative_path_240_plus"] += 1
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISLNK(info.st_mode):
                    dest = Path(os.path.abspath(parent / os.readlink(path)))
                    kind = "volume" if dest.is_relative_to(VOLUME) else (
                        "project" if dest.is_relative_to(root) else "external")
                    counts["link_" + kind] += 1
                elif stat.S_ISDIR(info.st_mode):
                    pending.append(path)
                elif stat.S_ISREG(info.st_mode):
                    counts["files"] += 1
                    counts["logical_bytes"] += info.st_size
                    if info.st_nlink > 1:
                        counts["hardlinked_paths"] += 1
                else:
                    counts["special"] += 1
    return counts


if __name__ == "__main__":
    print(json.dumps(survey(ROOT), sort_keys=True))
