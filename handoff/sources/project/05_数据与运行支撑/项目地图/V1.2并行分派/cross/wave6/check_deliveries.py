"""Independently verify the persisted wave6 bytes against frozen D88 inputs."""
import json
from collections import Counter
from hashlib import file_digest
from pathlib import Path

import numpy as np


out = Path(__file__).resolve().parent
report = json.loads((out / "readback.json").read_text())
gaps = json.loads((out / "unresolved_members.json").read_text())
pins = {}
for pin in report["inputs"]:
    source = Path(pin["path"])
    with source.open("rb") as handle:
        assert source.stat().st_size == pin["bytes"]
        assert file_digest(handle, "sha256").hexdigest() == pin["sha256"]
    pins[source.name] = source
index = report["d88_node_index"]
with np.load(pins["premath_rosters.npz"], allow_pickle=False) as original, np.load(
        out / "conditional_HISTORY_201701.npz", allow_pickle=False) as output:
    assert output["node"].item() == "HISTORY:201701"
    axis = original["native"]
    assert len(set(axis)) == len(axis) == 21052
    assert [int(x) for x in axis[output["state"] != original["state"][index]]] == [119247]
    assert [int(x) for x in axis[output["reason"] != original["reason"][index]]] == [119247]
    n = list(axis).index(119247)
    assert (original["state"][index, n], output["state"][n]) == (2, 1)
    assert (original["reason"][index, n], output["reason"][n]) == (4, 3)
    for field in ("exchange_line", "sic_line", "life_line"):
        np.testing.assert_array_equal(output[field], original[field][index])
    for field in ("native", "master_line"):
        np.testing.assert_array_equal(output[field], original[field])
    remaining = [int(x) for x in axis[output["state"] == 2]]
    assert len(remaining) == 233 and sum(original["state"][index] == 2) == 234
assert sorted(remaining) == sorted(row["native"] for row in gaps["members"])
assert dict(Counter(row["reason"] for row in gaps["members"])) == gaps["conditional_unknown_by_reason"]
for row in gaps["members"]:
    assert row["missing_fields"] and row["primary_source_paths"] and row["retest"]
    assert all(value is None for value in row["timing"].values())
    for source_row in row["source_rows"].values():
        assert Path(source_row["source_path"]).name in pins
        assert source_row["physical_line"] > 1
assert report["strict_usable_added"] == 0 and report["formal_credit"] == 0
frozen_shard = json.loads(pins["strict_same_provider_201801.json"].read_text())
target, = [row for row in frozen_shard["rows"]
           if row["security_id"] == "SHARADAR:109765" and row["source_id"].endswith(":MeanRankRevGrowth")]
assert target["value_status"] == "HELD" and target["raw_value"] is None
assert report["frozen_factor_rows"]["strict_same_provider"]["reason"] == target["reason"]
print(f"PASS independent delivery readback: {len(report['inputs'])} frozen/code SHA pins, "
      f"{len(axis)} keys, only CHNR changed, {len(remaining)} complete unresolved-member records")
