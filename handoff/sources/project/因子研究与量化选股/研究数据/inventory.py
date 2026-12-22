"""Read existing real assets only; write inventory evidence beside this script.

Run from the project root with .venv-qlib/bin/python. No network or credentials.
"""
from pathlib import Path
import hashlib
import importlib.metadata as md
import json
import platform
import subprocess
import sys
import zipfile

import pandas as pd
import pyarrow.parquet as pq

OUT = Path(__file__).resolve().parent
ROOT = OUT.parents[1]
BOARD = OUT.parent
BASE = BOARD / "数据备份/OSAP_2026.10"


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def env_info():
    result = {}
    code = """import json,sys,importlib.metadata as m
out={'python':sys.version.split()[0],'packages':{}}
for p in ['pandas','numpy','pyarrow','pyqlib','exchange_calendars','alphalens-reloaded','wrds']:
 try: out['packages'][p]=m.version(p)
 except m.PackageNotFoundError: out['packages'][p]=None
print(json.dumps(out))
"""
    for rel in [".venv-qlib/bin/python", "因子研究与量化选股/.venv/bin/python"]:
        p = ROOT / rel
        r = subprocess.run([str(p), "-c", code], capture_output=True, text=True)
        result[str(p)] = json.loads(r.stdout) if r.returncode == 0 else {"error": r.stderr}
    return result


def main():
    manifest = json.loads((BASE / "manifest.json").read_text())
    rows = []
    for item in manifest["files"]:
        p = BASE / item["path"]
        entry = {"source": "OpenSourceAP/CrossSection", "path": str(p),
                 "version": manifest["dataset_commit"], "coverage": "see local metadata / release notes",
                 "frequency": "documentation", "keys": [], "units": "not applicable",
                 "available_at": "release snapshot, not historical live vintage",
                 "license_status": "data: CC BY 4.0 as declared in saved README; code: GPL-2.0",
                 "quality_status": "exists_and_size_checked_only", "limitations": [],
                 "exists": p.is_file(), "expected_bytes": item["bytes"],
                 "actual_bytes": p.stat().st_size if p.exists() else None,
                 "upstream_recorded_sha256": item["sha256"], "source_url": item["source_url"]}
        entry["size_match"] = entry["actual_bytes"] == entry["expected_bytes"]
        if p.suffix == ".parquet":
            f = pq.ParquetFile(p)
            cols = f.schema_arrow.names
            entry.update(rows=f.metadata.num_rows, columns=cols,
                         schema={x.name: str(x.type) for x in f.schema_arrow})
            if "Firm Level Characteristics" in item["path"]:
                keys = f.read(columns=["permno", "yyyymm"]).to_pandas()
                entry.update(frequency="monthly signal", keys=["permno", "yyyymm"],
                             units="factor-specific; yyyymm integer; signed file already multiplied by Sign",
                             coverage={"min_yyyymm": int(keys.yyyymm.min()),
                                       "max_yyyymm": int(keys.yyyymm.max()),
                                       "unique_permno": int(keys.permno.nunique())},
                             key_quality={"duplicate_rows_after_first": int(keys.duplicated().sum()),
                                          "null_keys": int(keys.isna().any(axis=1).sum()),
                                          "rows_after_release_end_202512": int((keys.yyyymm > 202512).sum()),
                                          "invalid_month": int((~keys.yyyymm.mod(100).between(1, 12)).sum())},
                             quality_status="full_key_scan_only; factor values and PIT not accepted",
                             limitations=["No returns, OHLCV, symbol history or historical eligibility in these columns",
                                          "Signal-specific coverage required after candidate freeze",
                                          "Month availability is author's convention, not timestamp proof"])
            elif "Portfolios" in item["path"]:
                entry.update(frequency="daily portfolio return" if "DailyPortfolios" in item["path"] else "monthly portfolio return",
                             keys=[x for x in ["signalname", "port", "date"] if x in cols],
                             units="ret percent (divide by 100 for decimal); code convention to retain",
                             limitations=["Aggregated author portfolios; not stock-level prices/labels or our execution"])
            else:
                entry["limitations"] = ["Documentation table, not market observations"]
        rows.append(entry)

    daily_checks = []
    for p in sorted((BOARD / "核查/OSAP_High52_2026-11-30").glob("*_daily.csv")):
        df = pd.read_csv(p)
        checks = {"duplicates": int(df.date.duplicated().sum()),
                  "missing_cells": int(df.isna().sum().sum()),
                  "ohlc_violations": int(((df.low > df[["open", "close"]].min(axis=1)) |
                                           (df.high < df[["open", "close"]].max(axis=1))).sum()),
                  "nonpositive_close": int((df.close <= 0).sum()),
                  "negative_volume": int((df.volume < 0).sum()),
                  "date_monotonic": bool(df.date.is_monotonic_increasing)}
        daily_checks.append({"path": str(p), "sha256": sha256(p), "checks": checks})
        rows.append({"source": "Yahoo chart, previously saved audit sample", "path": str(p),
                     "version": "2026-11-30 audit snapshot; see audit manifest", "rows": len(df),
                     "coverage": {"symbol": p.stem.replace("_daily", ""), "start": df.date.min(), "end": df.date.max()},
                     "frequency": "daily", "keys": ["file symbol", "date"],
                     "units": "USD reported historical adjusted quote; shares volume; adjclose separate",
                     "available_at": "current downloaded vintage; historical revisions unknown",
                     "license_status": "not accepted for redistribution/commercial use; terms retrieval failed",
                     "quality_status": "sample value checks only", "checks": checks,
                     "limitations": ["Three chosen surviving companies; no historical universe/delist coverage",
                                      "Historical quote close is not an as-traded execution price", "Not full market acceptance"]})

    french = BOARD / ".french-source.zip"
    with zipfile.ZipFile(french) as z:
        members = z.namelist()
        header = z.read(members[0]).decode("utf-8-sig").splitlines()[:3]
    rows.append({"source": "Kenneth French Data Library", "path": str(french),
                 "version": "saved snapshot; header CRSP 202609", "sha256": sha256(french),
                 "coverage": "existing reference checks 2000-01 to 2024-12 only; not full archive audit",
                 "frequency": "monthly portfolio", "keys": ["month", "portfolio group"],
                 "units": "percent", "available_at": "published/revised snapshot; not a historical live vintage",
                 "license_status": "public download; further use terms not independently accepted",
                 "quality_status": "zip readable, hash checked; prior reference report only",
                 "limitations": ["Not individual-stock observations"], "zip_members": members, "header": header})
    result = {"inventory_version": "0.1", "checked_date": "2026-11-30 Australia/Melbourne",
              "scope": "A-D inventory only; no frozen rules, new downloads or execution backtest",
              "ownership": "Directory did not exist at initial listing; created by this data-preparation child task",
              "manifest_source": str(BASE / "manifest.json"),
              "osap_release": manifest["release"], "code_commit": manifest["code_commit"],
              "integrity_scope": "existence/size rechecked; prior full hash evidence retained, not recomputed",
              "osap_manifest_files": len(manifest["files"]),
              "missing_or_size_mismatch": [r["path"] for r in rows if r.get("size_match") is False],
              "host": {"platform": platform.platform(), "python": sys.version},
              "environments": env_info(), "assets": rows,
              "permissions": {"school_account": "contact.invalid",
                              "wrds_request": "pending approval, email dated 2026-11-30 00:23 Melbourne",
                              "wrds_subscription_crsp_compustat": "unknown; no successful authenticated data read",
                              "email_evidence": "https://mail.google.com/mail/u/4/#search/WRDS/FMfcgzQjhKPmtDJhQRPLqrGnjcGvmjPB",
                              "followup_search": "from:(wharton.upenn.edu) newer_than:7d returned only 2 request-related messages",
                              "license_to_commercial_use_school_data": "unknown; do not infer from account eligibility"},
              "template_status": "Pattern read, synthetic __main__ not run because user prohibits synthetic data. No template self-test claim.",
              "trust_verdict": "NO-GO for broad stock-level PIT research/labels; usable existing signals and limited arithmetic samples only"}
    (OUT / "inventory.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    (OUT / "quality_checks.json").write_text(json.dumps(daily_checks, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"assets": len(rows), "manifest_files": len(manifest["files"]),
                      "size_errors": result["missing_or_size_mismatch"],
                      "panels": [{"path": r["path"], "rows": r["rows"], "coverage": r["coverage"],
                                  "key_quality": r["key_quality"]} for r in rows if "key_quality" in r],
                      "daily": daily_checks, "environments": result["environments"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
