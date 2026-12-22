"""Re-run the completed fiscal archive's original reader using disposable external outputs."""

from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory


def readback(original, scratch):
    review = original.parents[1] / "D_财报28完整月池实际演算_v95"
    launch = json.loads((review / "launch_receipt.json").read_text())
    if Path(launch["native_output_dir"]) != original:
        raise ValueError("The original reader is bound to a different producer directory")
    entry = spec_from_file_location("d95_original_readback", review / "verify_delivery.py")
    reader = module_from_spec(entry)
    entry.loader.exec_module(reader)
    with TemporaryDirectory(prefix=".d95-original-readback-", dir=scratch) as folder:
        reader.OUT = Path(folder)
        for name in ("launch_receipt.json", "native_exit.txt", "run.log"):
            shutil.copyfile(review / name, reader.OUT / name)
        reader.main()
        checks = json.loads((reader.OUT / "readback.json").read_text())
        stored = json.loads((review / "readback.json").read_text())
        for doc in (checks, stored):
            del doc["verification_pid"]
        if checks != stored:
            raise ValueError("Original reader results disagree with the archived readback")
        generated_index = json.loads((reader.OUT / "linked_outputs.json").read_text())
        if generated_index != json.loads((review / "linked_outputs.json").read_text()):
            raise ValueError("Original reader file pins disagree with the archived output index")
    return checks, generated_index


if __name__ == "__main__":
    original, destination = map(Path, sys.argv[1:])
    if not original.is_symlink() or original.resolve(strict=True) != destination:
        raise ValueError("Original address does not point to the verified external directory")
    check, index = readback(original, destination.parent)
    print(f"CHECKED {check['keys']} keys {check['buckets']} buckets {len(index)} linked files")
