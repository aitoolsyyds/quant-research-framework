"""Read the frozen component index and its definitions, never score or account data."""

import csv
from datetime import datetime, timezone
from io import StringIO

from domains.control.storage import guard
from domains.data_support import releases


_INDEX = "因子历史库/规划与交接/2015-2025/指标与组件.csv"
_DEFINITION = {
    "VERIFIED_WITH_PROJECT_CONVENTION": "已核对，含项目约定",
    "VERIFIED_AUTHORITY_ALIGNED": "已核对，与来源一致",
}
_LEGACY = {
    "SINGLE_ENDPOINT": "单一截点",
    "PARTIAL_HISTORY": "部分历史",
    "PARTIAL_REFERENCE_STATE_HISTORY": "部分参考池历史",
    "CONDITIONAL_HISTORY": "附条件的历史记录",
    "ACCEPTED_OWN_HISTORICAL_VARIANT": "仅原历史变体验收",
}


def _rows():
    root = guard.ROOT
    raw = releases._file(root / _INDEX, root, releases.FACTOR_INDEX)
    index = list(csv.DictReader(StringIO(raw.decode("utf-8-sig"))))
    keys = {(x["source_id"], x["component"]) for x in index}
    pins = {(x["definition"], x["definition_sha256"]) for x in index}
    if (len(index) != 578 or len(keys) != 578 or len({k[0] for k in keys}) != 527
            or len(pins) != 24 or len(dict(pins)) != 24):
        raise ValueError("Incomplete catalogue")

    # The pinned index is the only authority for definition names and hashes.
    definitions = {}
    for name, pin in sorted(pins):
        raw = releases._file(root / name, root, pin)
        definitions[name] = releases._decode(raw)["definitions"]

    rows = []
    for item in index:
        factor = item["source_id"]
        spec = definitions[item["definition"]][factor]
        version = spec.get("route_version") or spec.get("project_version") or spec["effective_project_version"]
        if spec.get("source_id", factor) != factor or version != item["formula_version"]:
            raise ValueError("Definition mismatch")

        # Candlestick definitions record the trigger and output sign separately.
        formula = spec.get("formula") or spec["sign_meaning"]
        rows.append(dict(
            factor_id=factor, component_id=item["component"], frequency=item["frequency"],
            name=spec.get("name_zh", ""), purpose=spec.get("purpose") or spec["purpose_and_trigger"],
            formula=formula, explanation=spec.get("verified_formula", ""),
            parameters=item["parameters"], version=version, definition_sha256=item["definition_sha256"],
            definition=_DEFINITION[spec.get("status") or spec["authority_status"]],
            legacy_coverage=_LEGACY[item["legacy_evidence"]],
            coverage="未核实当期覆盖", verification="待核对独立复算回执",
            effectiveness="待核对有效性检验", adoption="仅供查阅，未核实正式采用",
        ))
    return rows


def summary():
    """Return a fresh, JSON-safe projection. Never serve a partial or stale copy."""
    try:
        guard.require_external_output(guard.ROOT)
        rows = _rows()
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, csv.Error):
        return {"status": "unavailable", "rows": [],
                "message": "无法读取或核对冻结目录。请检查 T7 挂载、指标索引与定义文件版本。"}
    return dict(status="ok", source="因子历史库 · 2015–2025 冻结目录",
                source_sha256=releases.FACTOR_INDEX, checked_at=datetime.now(timezone.utc).isoformat(),
                factors=527, components=len(rows), rows=rows)
