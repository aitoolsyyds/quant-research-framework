"""Show how same-volume byte identity and write geometry affect closed archive allocation."""
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp

from freeze import HERE, need, pin


def stat(path):
    info = path.stat()
    return {"logical_bytes": info.st_size, "allocated_bytes": info.st_blocks * 512,
            "device": info.st_dev, "inode": info.st_ino}


def test(home):
    target = Path(mkdtemp(prefix="allocation-layout-", dir=HERE))
    checks = []
    for label in ("2010-109505", "2012-188076", "2024-641950"):
        original = home / label / "frame.zst"
        receipt = json.loads((original.parent / "CHILD_STDOUT.json").read_bytes())
        need(receipt["results"]["frame"]["archive"] == pin(original), "CLOSED_ORIGINAL_PRIVATE_ARCHIVE_DRIFT")
        before = stat(original)
        raw = original.read_bytes()
        need(len(raw) <= 6 << 20, "SMALL_CLOSED_FILE_LAYOUT_TEST_ONLY")
        copied = target / (label + ".zst")
        with copied.open("xb") as file:
            file.write(raw)
            file.truncate(len(raw))
            file.flush()
            os.fsync(file.fileno())
        after = stat(copied)
        need(before["device"] == after["device"] and before["inode"] != after["inode"]
             and pin(copied)["sha256"] == pin(original)["sha256"] and stat(original) == before,
             "FRESH_NONALIAS_SAME_VOLUME_BYTE_COPIED")
        checks.append({"scope": label, "keys": receipt["keys"], "source_archive": pin(original), "copy": pin(copied),
                       "source": before, "copy_after_closed": after})
    return {"scope": str(target), "project_write_method": "new inode regular Python write+explicit truncate+fsync+close",
            "tests": checks, "original_archives_written": 0, "market_body_reads": 0,
            "compression_extents_or_dedup_inferred": False}


if __name__ == "__main__":
    source = Path(sys.argv[1]).resolve()
    need(source.parent == HERE and source.name.startswith("expanded-run-"), "EXACT_OWNED_PRIVATE_ARCHIVES")
    print(json.dumps(test(source), ensure_ascii=False, indent=2))
