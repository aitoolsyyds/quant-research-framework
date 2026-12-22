"""Run the original fiscal readback with disposable files on the verified results volume."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory


def verify_archive(original, scratch):
    if original.name == "real_run_v1" and original.parent.name == "D_财报8年季混合内存预算恢复_v98":
        review = original.parent
        program, entry = "verify_delivery.py", "main"
        controls = ("native.exit", "launch_receipt.json", "native_run.log")
        index_name = "linked_outputs.json"
        mode = "mixed"
    elif original.name == "real_201002_201003_v1" and original.parent.name == "D_财报162前两月统一批次准备_v111":
        review = original.parents[1] / "D_财报两月完整池实际计算_v115"
        program, entry = "readback.py", "write_delivery"
        controls = ("terminal_receipt.json", "launch_receipt.json", "producer_native.exit",
                    "native_start_observation.txt")
        index_name = "output_index.json"
        mode = "columnar"
    else:
        raise ValueError("Not a supported archived fiscal batch")
    sys.path.insert(0, str(review))
    spec = spec_from_file_location("original_fiscal_readback", review / program)
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    if reader.RUN != original:
        raise ValueError("The original fiscal reader is bound to another producer")
    with TemporaryDirectory(prefix=".fiscal-original-readback-", dir=scratch) as folder:
        reader.H = Path(folder)
        for name in controls:
            shutil.copy2(review / name, reader.H / name)
        getattr(reader, entry)()
        observed = json.loads((reader.H / "readback.json").read_text())
        expected = json.loads((review / "readback.json").read_text())
        if mode == "mixed":
            for doc in (observed, expected):
                del doc["readback_pid"]
        else:
            for doc in (observed, expected):
                del doc["resource"]["disk_free_at_readback"]
        if observed != expected:
            raise ValueError("Original fiscal reader differs from the archived readback")
        index = json.loads((reader.H / index_name).read_text())
        if index != json.loads((review / index_name).read_text()):
            raise ValueError("The original reader returned a different output index")
    return observed, index


if __name__ == "__main__":
    original, destination = map(Path, sys.argv[1:])
    if not original.is_symlink() or original.resolve(strict=True) != destination:
        raise ValueError("Original output does not link to the checksum-verified external directory")
    verify_archive(original, destination.parent)
