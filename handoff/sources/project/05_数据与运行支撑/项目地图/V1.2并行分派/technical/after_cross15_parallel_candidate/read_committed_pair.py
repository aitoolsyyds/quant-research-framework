"""Read the live pair's sealed blocks using the original PRICE265 structure checker."""

from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from time import time_ns

import managed
import prepare


WORK = Path(__file__).resolve().parent
BOARD = WORK / "controller_launch"
ORIGINAL = WORK.with_name("wave19_next_coverage") / "read_committed_prefix.py"
P = prepare.P


def read_pair():
    launch_path = BOARD / "LAUNCH.json"
    dispatch = P.read(launch_path)
    parent = dispatch["pid"]
    attempt, = (WORK / "attempts").glob(f"*_{parent}")
    started_path = attempt / "STARTED.json"
    started = P.read(started_path)
    assert dispatch["source"] == "ACTUAL_CHILD_LAUNCH" and dispatch["slot"] == started["slot"]
    assert started["pid"] == parent and started["order"] == list(prepare.PAIR)
    assert started["identity"] == dispatch["birth_identity"]
    slot = managed.read_pin(started["slot"], Path(started["slot"]["path"]))
    inode = slot["predecessor"]["same_inode"]
    assert all(started["lease"][key] == value for key, value in inode.items())
    identity = P.process_identity(parent)
    if identity is None:
        assert managed.existing(), "ACTUAL_TERMINAL_RECEIPT_REQUIRED"
    else:
        assert list(identity) == started["identity"]

    spec = spec_from_file_location("_native_committed_prefix_reader", ORIGINAL)
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    assert reader.prepare is prepare
    lanes = []
    for native in prepare.PAIR:
        lane_path = attempt / str(native) / "LAUNCH.json"
        lane = P.read(lane_path)
        assert lane["argv"][lane["argv"].index("--native") + 1] == str(native)
        checked = reader.read_prefix(native)
        lanes.append({"lane_launch": P.pin(lane_path), **checked})
    return {"parent_started": P.pin(started_path), "dispatch_launch": P.pin(launch_path),
            "source_reader": P.pin(ORIGINAL), "results": lanes}


if __name__ == "__main__":
    assert __debug__, "UNOPTIMIZED_PYTHON_REQUIRED"
    result = read_pair()
    destination = BOARD / f"MODERATOR_COMMITTED_PAIR_{time_ns()}.json"
    with destination.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert P.read(destination) == result
    for lane in result["results"]:
        print({key: lane[key] for key in ("native", "verified_blocks", "planned_blocks", "verified_keys",
                                         "parquet_checked", "independent_numeric_samples", "formal_increment")})
    print(destination)
