"""Independently read the sealed blocks of the two current PRICE265 lanes."""

import json
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from time import time_ns

import prepare


WORK = Path(__file__).resolve().parent
BOARD = WORK / "stage_gate_candidate/after_fiscal_candidate"
ORIGINAL = WORK.with_name("wave19_next_coverage") / "read_committed_prefix.py"
P = prepare.P


def read_pair():
    native_launch = P.read(BOARD / "NATIVE_LAUNCH.json")
    parent = native_launch["pid"]
    attempt, = (WORK / "attempts").glob(f"*_{parent}")
    started = P.read(attempt / "STARTED.json")
    assert started["pid"] == parent and started["slot"] == native_launch["slot"]
    assert started["order"] == list(prepare.launch.CANDIDATES)
    identity = P.process_identity(parent)
    if identity is not None:
        assert list(identity) == started["identity"]
    else:
        assert (attempt / "NATIVE_RESULT.json").is_file(), "PARENT_EXIT_NOT_YET_SEALED"

    spec = spec_from_file_location("_wave19_committed_prefix_reader", ORIGINAL)
    reader = module_from_spec(spec)
    spec.loader.exec_module(reader)
    assert reader.prepare is prepare
    results = []
    for native in started["order"]:
        lane = P.read(attempt / str(native) / "LAUNCH.json")
        assert "--native" in lane["argv"] and lane["argv"][lane["argv"].index("--native") + 1] == str(native)
        checked = reader.read_prefix(native)
        results.append({"lane_launch": P.pin(attempt / str(native) / "LAUNCH.json"), **checked})
    return {"parent_started": P.pin(attempt / "STARTED.json"), "dispatch_launch": P.pin(BOARD / "NATIVE_LAUNCH.json"),
            "source_reader": P.pin(ORIGINAL), "results": results}


if __name__ == "__main__":
    result = read_pair()
    destination = BOARD / f"MODERATOR_COMMITTED_PAIR_{time_ns()}.json"
    with destination.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert P.read(destination) == result
    for lane in result["results"]:
        print({key: lane[key] for key in ("native", "verified_blocks", "planned_blocks", "verified_keys",
                                         "planned_keys", "parquet_checked", "formal_increment")})
    print(destination)
