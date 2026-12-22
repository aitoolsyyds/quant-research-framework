"""Project six frozen JSON receipts. Never follow paths embedded in evidence."""

from datetime import datetime, timezone

from domains.control.storage import guard
from domains.data_support import releases as r


_RULES = r.CENTER / "00_执行管理" / r.RULESET
_PLAN = "c00380477deb9a62d454bb3619f658541408e6fcb5061206b93d03b2fd35384e"
_PINS = {
    "Q01": (_RULES / "覆盖边界/Q01下载完整性.json",
            "7c0294e0f0f582646e21e0586d3d23074cdc16bd64d787ab6c1365edfcaf1fba"),
    "B07": (_RULES / "字段状态逐键回读/bd95244435c6d831/字段及用途边界.json",
            "1565e40a0a74fe5a8080b51d5053cd05a55dceb2b895d23cd46046d6323487f2"),
    "A07": (_RULES / "许可核实/20261213-条款与账户证据.json",
            "c531270596bb2a074c106c076a701093f0c44b92aa2ea4a6b5700ba37f9dd8d6"),
    "Q21": (r.CENTER / "03_数据质量核验" / r.SNAPSHOT / "Q21_usage.json",
            "1b5ce96b0423765e27cacdf8c839922c9bc305a4781ce1f8102bfcd483da658b"),
}
_GAPS = {
    "Historical pool and availability unverified": "历史股票池和数据可用时点未核实",
    "Input field quality not released": "输入字段质量未获发布",
    "Observation horizons, terminal payments and delisting proceeds not verified":
        "观察期限、期末支付和退市回收款未核实",
}
_ERRORS = (OSError, RuntimeError, ValueError, KeyError, TypeError)


def _coverage(doc, tables, plan):
    cases = doc["cases"]
    states = doc["states"]
    r._check(cases.keys() == states.keys() and len(cases) == plan["partitions"]
             and doc["tables"].keys() == tables, "coverage scope")
    result = []
    for table in sorted(tables):
        keys = [k for k in cases if k.split(".")[2] == table]
        count = sum(cases[k]["rows"] for k in keys)
        r._check(keys and count == doc["tables"][table], "table count")
        result.append(dict(table=table, rows=count, partitions=len(keys),
                           verified=sum(states[k] == "VERIFIED" for k in keys),
                           first=min((cases[k]["first"] for k in keys if cases[k]["first"]), default=None),
                           last=max((cases[k]["last"] for k in keys if cases[k]["last"]), default=None)))
    r._check(sum(t["rows"] for t in result) == doc["rows"], "row count")
    return dict(rows=doc["rows"], tables=result, verified=sum(t["verified"] for t in result))


def _project(code, doc, tables, plan):
    if code == "Q21":
        purposes = doc["purposes"]
        r._check(doc["catalog"] == plan["binding"]["catalog_db"]
                 and purposes.keys() == set(r.USES), "purpose binding")
        rows = []
        for key in r.USES:
            item = purposes[key]
            rows.append(dict(purpose=key, keys=item.get("keys"), unknown=item.get("unknown_positions"),
                             gaps=[_GAPS[g] for g in item["gaps"]], eligible=item["release"]["eligible"]))
        return dict(at=doc["at"], state=doc["status"], purposes=rows)

    r._check((doc["plan"], doc["snapshot"], doc["version"]) == (_PLAN, r.SNAPSHOT, r.RULESET),
             "receipt binding")
    if code == "Q01":
        return _coverage(doc, tables, plan)
    if code == "A07":
        return dict(at=doc["observed"], state=doc["states"][code], contract=doc["contract_verified"],
                    retention=doc["retention_confirmed"], cloud=doc["cloud_eligible"])
    r._check(doc["tables"] == len(tables) and doc["fields"] == plan["fields"]
             and len(doc["parts"]) == plan["partitions"]
             and {key.split("/")[0] for key in doc["parts"]} == tables, "quality scope")
    return dict(state=doc["states"][code], fields=doc["field_display"], rows=doc["row_display"])


def summary():
    """Status describes receipt availability only, never a quality or license decision."""
    try:
        guard.require_external_output(r.CENTER)
        plan = r._decode(r._file(_RULES / "版本清单.json", guard.ROOT, _PLAN))
        bind = plan["binding"]
        r._check((bind["manual"], bind["version"], bind["snapshot"]) ==
                 (r.PLAN_SHA, r.RULESET, r.SNAPSHOT), "plan binding")
        catalog = r._decode(r._file(r.CENTER / "05_检索与数据接口/候选目录.json", guard.ROOT, bind["catalog"]))
        r._check(catalog["published"] is False and catalog["sha256"] == bind["catalog_db"], "catalog binding")
    except _ERRORS:
        return dict(status="unavailable", message="无法核对 T7、版本清单或候选目录。")

    tables = set(catalog["manifests"])
    receipts = {}
    missing = []
    for code, (path, pin) in _PINS.items():
        try:
            doc = r._decode(r._file(path, guard.ROOT, pin))
            receipts[code] = _project(code, doc, tables, plan) | {"sha256": pin}
        except _ERRORS:
            missing.append(code)
    return dict(status="partial" if missing else "ok", checked_at=datetime.now(timezone.utc).isoformat(),
                snapshot=r.SNAPSHOT, rules=r.RULESET, plan_sha256=_PLAN, created=catalog["created"],
                tables=len(tables), partitions=plan["partitions"], fields=plan["fields"],
                receipts=receipts, missing=missing)
