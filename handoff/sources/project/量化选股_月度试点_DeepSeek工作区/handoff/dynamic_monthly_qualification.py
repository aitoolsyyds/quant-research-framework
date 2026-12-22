"""Read frozen own eligibility at the monthly decision clock."""

from collections import Counter
from datetime import datetime, timedelta
import json

import numpy as np

from audit_first_fiscal_reuse import ROOT, hash_file


QUAL = ROOT.parent / "因子研究与量化选股/本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned"


class MonthlyQualification:
    def __init__(self):
        self.ready = json.loads((QUAL / "READY.json").read_bytes())
        axis = QUAL / "axis.npz"
        assert hash_file(axis) == self.ready["axis"]["sha256"]
        with np.load(axis, allow_pickle=False) as file:
            self.index = {int(n): i for i, n in enumerate(file["native"])}
        assert len(self.index) == 21052
        self.parts = {}
        self.pins = {"READY": hash_file(QUAL / "READY.json"), "axis": hash_file(axis)}

    def resolve(self, month, native, cutoff):
        key = "DELAYED:" + month
        item = self.ready["nodes"][key]
        node = item["node"]
        at = datetime.fromisoformat(node["known_at_model"])
        assert node["is_XNAS_roster"] and node["domain"] == "XNAS_COMMON_NATIVE_V2_1"
        assert at == cutoff + timedelta(seconds=1)
        part = item["part"]
        if part not in self.parts:
            directory = QUAL / part
            raster = directory / "raster.npz"
            receipt = directory / "COMMIT.json"
            commit = json.loads(receipt.read_bytes())
            assert raster.stat().st_size == commit["raster"]["bytes"]
            assert hash_file(raster) == commit["raster"]["sha256"]
            with np.load(raster, allow_pickle=False) as file:
                self.parts[part] = (file["keys"].copy(), file["state"].copy(), file["reason"].copy(),
                                    {v: k for k, v in commit["reason_codes"].items()})
            self.pins[part] = {"raster": commit["raster"]["sha256"], "receipt": hash_file(receipt)}
        keys, values, reasons, meanings = self.parts[part]
        i = item["index"]
        assert keys[i] == key
        row = values[i]
        counts = Counter(row.tolist())
        assert {name: counts[j] for j, name in enumerate(("EXCLUDED", "ELIGIBLE", "UNKNOWN"))} == item["census"]
        j = self.index.get(native)
        return {"qualification": None if j is None else int(row[j]), "reference_unknown": counts[2],
                "period_key": key, "reason": None if j is None else meanings[int(reasons[i, j])],
                "part": part, "row_index": i, "axis_index": j, "known_at_model": at.isoformat()}
