"""Translate source-only absolute links to a portable two-root layout. Print only."""
import json
import os
from pathlib import Path
import sys

def plan(stage, project, volume):
    roots = {str(project): "project", str(volume): "t7"}
    links = []
    entries = set()
    for root, label in roots.items():
        with (stage / (label + ".jsonl")).open(encoding="utf-8") as stream:
            for row in map(json.loads, stream):
                name, kind = row[:2]
                if os.path.isabs(name) or ".." in name.split("/"):
                    raise ValueError(name)
                dest = os.path.normpath(os.path.join(label, name))
                if dest in entries:
                    raise ValueError(dest)
                entries.add(dest)
                if kind == "symlink":
                    target = os.path.normpath(os.path.join(root, os.path.dirname(name), row[2]))
                    links.append((dest, target))
    for dest, target in links:
        for root, label in roots.items():
            if target == root or target.startswith(root + "/"):
                mapped = os.path.normpath(os.path.join(label, os.path.relpath(target, root)))
                status = "indexed" if mapped in entries else "review"
                yield [dest, status, os.path.relpath(mapped, os.path.dirname(dest))]
                break
        else:
            yield [dest, "external", os.path.basename(target)]

if __name__ == "__main__":
    stage = Path(sys.argv[1]).resolve(strict=True)
    for row in plan(stage, Path(__file__).resolve().parents[2], Path("/Volumes/量化研究数据")):
        print(json.dumps(row, ensure_ascii=False, separators=(",", ":")))
