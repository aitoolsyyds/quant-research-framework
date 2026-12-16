"""Inspect pinned catalog metadata only. Never acquire or calculate market data."""
import argparse
import csv
from io import StringIO
import json
from pathlib import Path

from domains.control.contracts import _require
from domains.data_support import releases


def inventory():
    report = releases.inventory()
    idx = report["assets"]["components"]
    raw = releases._file(Path(idx["path"]), releases.guard.ROOT, releases.FACTOR_INDEX)
    rows = list(csv.DictReader(StringIO(raw.decode("utf-8-sig"))))
    pinned = {
        "JKP153:gp_at": ("SHARADAR_JKP_NATIVE_STRICT4Q_gp_at_V10", "monthly"),
        "JKP153:ret_12_1": ("PROJECT_FIXEDSNAP_CLOSEADJ_COMPLETE_MONTH_ENDPOINTS_JKP_WINDOWS_v1", "monthly"),
        "TALIB::NATR": ("PROJECT_STATE_SEED20180102_DAILY_v1", "daily"),
        "TALIB::ROC": ("MOM_ROC_direct_endpoint_real.1", "daily"),
    }
    index, definitions = {}, {}
    for row in rows:
        _require(all(isinstance(v,str) and v.strip() for v in row.values()), "EMPTY_CATALOG_FIELD")
        key = (row["source_id"],row["component"])
        _require(key not in index, "DUPLICATE_COMPONENT")
        index[key] = row["formula_version"]
        factor = key[0]
        if factor not in pinned:
            continue
        _require(factor not in definitions and (row["formula_version"],row["frequency"]) == pinned[factor],
                 "VERSION_MISMATCH")
        params = json.loads(row["parameters"])
        if factor == "JKP153:ret_12_1":
            _require((params["i"],params["j"],params["minimum_count"]) == (1,12,13), "MOMENTUM_WINDOW")
        elif factor == "JKP153:gp_at":
            _require(json.loads(row["required_roles"])["strict_four_quarters"] is True, "FISCAL_WINDOW")
        elif factor == "TALIB::NATR":
            _require(params["optInTimePeriod"] == 14, "NATR_WINDOW")
        else:
            _require(params["timeperiod"] == 10, "ROC_WINDOW")
        definitions[factor] = {k:row[k] for k in ("component","formula_version","definition_sha256","frequency")}
    _require(definitions.keys() == pinned.keys() and len(index) == report["components"], "CATALOG_GAP")
    return dict(factors=report["factors"],components=len(index),definitions=report["definitions"],
                first_group=definitions, registry_sha256=releases.FACTOR_INDEX, inventory_only=True,
                coverage=report["coverage"], permission_verified=report["permission_verified"])


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description="只读核对因子目录与数据发布状态")
    parser.add_argument("action",choices=("inventory","status"))
    action = parser.parse_args(argv).action
    try:
        output = dict(release=releases.release_status(),execution_eligible=False,operation="metadata_only")
        if action == "inventory":
            output.update(inventory=inventory())
    except (KeyError,TypeError,ValueError,OSError,RuntimeError) as error:
        parser.exit(2,f"目录或发布状态未通过核验。{type(error).__name__}\n")
    print(json.dumps(output,ensure_ascii=False,sort_keys=True))


if __name__ == "__main__":
    main()
