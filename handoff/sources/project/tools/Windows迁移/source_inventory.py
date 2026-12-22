"""Write source hashes only on the verified T7. Never publish an interrupted list."""
from pathlib import Path
import json
import os
import sys
from verify_tree import records

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from quant_results_volume import MOUNT, ROOT, require_external_output


def main():
    stage = ROOT / ".临时计算" / "LOCAL_USER-20261217"
    require_external_output(stage)
    if stage.resolve() != stage:
        raise ValueError("Unexpected staging path")
    stage.mkdir(mode=0o700, exist_ok=True)
    excluded = {stage, *(MOUNT / name for name in
                         (".Spotlight-V100", ".Trashes", ".fseventsd", ".DS_Store"))}
    target = stage / "t7.jsonl"
    if target.exists():
        raise FileExistsError(target)
    part = stage / "t7.jsonl.part"
    with part.open("x", encoding="utf-8") as out:
        for i, row in enumerate(records(MOUNT, excluded), 1):
            out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
            if i % 50000 == 0:
                out.flush()
                require_external_output(part)
                print(i, flush=True)
        out.flush()
        os.fsync(out.fileno())
    require_external_output(part, target)
    part.rename(target)
    print("rows", i)


if __name__ == "__main__":
    main()
