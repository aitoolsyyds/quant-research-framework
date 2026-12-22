"""Read real local assets; reproduce local checks, without network or writes.

The saved WRDS email observation is intentionally not refreshed by this script.
"""
import hashlib
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

board = Path(__file__).resolve().parents[2]
base = board / "数据备份/OSAP_2026.10"
panels = []
for path in sorted((base / "公开数据/Firm Level Characteristics").glob("*.parquet")):
    columns = pq.ParquetFile(path).schema_arrow.names
    industry_names = {"sic", "siccd", "siccrsp", "sic2d", "industry", "sector", "gics", "gsector", "gind", "gsubind"}
    row = {"path": str(path), "column_count": len(columns),
           "industry_fields": [x for x in columns if x.lower() in industry_names],
           "candidate_fields": [x for x in columns if x in {"Mom12m", "AssetGrowth"}]}
    if path.name == "Predictors.parquet":
        data = pq.read_table(path, columns=["permno", "yyyymm", "Mom12m", "AssetGrowth"]).to_pandas()
        row["candidate_coverage"] = {}
        for candidate in ["Mom12m", "AssetGrowth"]:
            valid = data.loc[data[candidate].notna()]
            row["candidate_coverage"][candidate] = {
                "nonnull_rows": len(valid), "permno_count": int(valid.permno.nunique()),
                "min_yyyymm": int(valid.yyyymm.min()), "max_yyyymm": int(valid.yyyymm.max()),
                "nonfinite_nonnull": int((~np.isfinite(valid[candidate])).sum()),
                "note": "data coverage only; not performance evaluation or approval"}
    panels.append(row)

source = base / "公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5"
files = []
for relative in ["Signals/pyCode/Predictors/Mom12m.py", "Signals/pyCode/Predictors/AssetGrowth.py",
                 "Signals/pyCode/DataDownloads/CRSPMonthly.py", "Signals/pyCode/DataDownloads/CRSPDaily.py",
                 "Signals/pyCode/DataDownloads/CompustatAnnual.py", "Docs/CRSP-v2-Migration.md"]:
    path = source / relative
    files.append({"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})

saved = json.loads((Path(__file__).parent / "local_evidence.json").read_text())
assert panels == saved["panels"], "Local panel evidence changed; inspect before updating the report."
assert files == saved["source_files"], "Fixed source evidence changed."
print(json.dumps({"local_reproduction": "matches_saved_evidence", "panels": panels,
                  "source_files": files, "wrds_email": "not refreshed by this local script"}, ensure_ascii=False, indent=2))
