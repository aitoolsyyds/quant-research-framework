"""Replay the original January financial archive reader on verified external storage."""

from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory


def readback(original, scratch):
    release = original.parents[1] / "D_财报162首201001完整池实际计算_v110"
    spec = spec_from_file_location("d110_original_readback", release / "readback.py")
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    if reader.RUN != original:
        raise ValueError("The original verifier is bound to another calculation batch")
    with TemporaryDirectory(prefix=".d110-original-readback-", dir=scratch) as folder:
        reader.HERE = Path(folder)
        for name in ("terminal_receipt.json", "launch_receipt.json", "producer_canonical.exit"):
            shutil.copy2(release / name, reader.HERE / name)
        reader.run()
        current = json.loads((reader.HERE / "readback.json").read_text())
        archived = json.loads((release / "readback.json").read_text())
        for receipt in (current, archived):
            del receipt["disk_free_at_readback_bytes"]
            del receipt["time"]
        if current != archived:
            raise ValueError("The original readback does not match its frozen receipt")
        index = json.loads((reader.HERE / "output_index.json").read_text())
        if index != json.loads((release / "output_index.json").read_text()):
            raise ValueError("The original output index differs from the archive")
    return current, index


if __name__ == "__main__":
    original, target = map(Path, sys.argv[1:])
    if not original.is_symlink() or original.resolve(strict=True) != target:
        raise ValueError("The original result path does not point to the verified external directory")
    readback(original, target.parent)
