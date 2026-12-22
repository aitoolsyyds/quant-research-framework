"""Join the frozen output keys to the current, scope-limited evidence ledger."""
from collections import Counter
import csv
from datetime import datetime
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
FACTOR = HERE.parent
ROOT = FACTOR.parent
HISTORY = FACTOR / "Goal接手推进_2026-12-03"
PIPELINE = FACTOR / "本地自动流水线_2026-12-03"
LEDGER = FACTOR / "中控/新中控接手_2026-12-01/阶段进度百分比_当前.json"
SCOPE = HERE / "factor_scope_readback.json"


def require(condition, action):
    if not condition:
        raise ValueError(action)


def recursive_endpoint_status(entry):
    accepted = entry["accepted_buckets"]
    complete_buckets = set(range(64))
    buckets = set(accepted)
    require(len(accepted) == len(buckets) and buckets <= complete_buckets,
            "Invalid fixed-endpoint recursive price buckets")
    require(0 <= entry["accepted_natives"] <= entry["planned_natives"]
            and entry["accepted_keys"] == entry["accepted_natives"] * 107
            and entry["planned_keys"] == entry["planned_natives"] * 107,
            "Invalid fixed-endpoint recursive price keys")
    complete = entry["accepted_keys"] == entry["planned_keys"]
    require(complete == (buckets == complete_buckets), "Recursive fixed-endpoint bucket/key completion disagrees")
    return "SINGLE_ENDPOINT" if complete else "PARTIAL_SINGLE_ENDPOINT"


def reconcile():
    pins = {}

    def read(label, path):
        raw = path.read_bytes()
        pins[label] = {"path": str(path.relative_to(ROOT)), "sha256": sha256(raw).hexdigest()}
        return raw

    scope = json.loads(read("initial_readback", SCOPE))
    catalog_path = ROOT / scope["catalog"]["path"]
    catalog = json.loads(read("frozen_catalog", catalog_path))
    require(pins["frozen_catalog"]["sha256"] == scope["catalog"]["sha256"], "Frozen catalog drift")
    raw_register = read("frozen_register", HERE / "frozen_component_register.csv")
    require(pins["frozen_register"]["sha256"] == scope["register_sha256"], "Frozen component register drift")
    register = list(csv.DictReader(StringIO(raw_register.decode("utf-8-sig"))))
    current = json.loads(read("official_progress", LEDGER))
    price = json.loads(read("price_group_plan", catalog_path.parent.parent / "C_REAL价格265共享接入_v44/plan.json"))
    month = json.loads(read("month_source_inventory", PIPELINE / "month61_autonomous_v1/inventory_v2.json"))
    daily = json.loads(read("daily6_frozen_source_specs", HISTORY / "other6_preparation/SIX_FROZEN_SOURCE_SPECS.json"))
    cross = json.loads(read("cross26_native_request", HISTORY / "cross26_first_production_v1/REQUEST.json"))

    names = {key: set(batch["source_ids"]) for key, batch in catalog["batches"].items()}
    require(set(price["records"]) == names["PRICE265"], "Price source membership drift")
    require(set(month["formal_source_ids"]) == names["MONTH56"] | names["REFERENCE5"], "Month source membership drift")
    daily_ids = {item["source_id"] for item in daily}
    cross_ids = {item["source_id"] for item in cross["sources"]}
    moment_ids = {"OSAP:2026.10:MomRev", "OSAP:2026.10:MomVol"}
    require(
        (len(daily_ids), len(cross_ids)) == (6, 26)
        and not daily_ids & cross_ids and daily_ids | cross_ids | moment_ids == names["DYNAMIC34"],
        "Dynamic source classification drift",
    )
    require(set(current["OTHER39_History2_formal_state_axis_current"]["versions"]) == names["HISTORY2"],
            "History state source membership drift")

    price77_axis = "PRICE77_fixed_seed_single_endpoint_current"
    price77_status = recursive_endpoint_status(current[price77_axis])
    categories = {
        "price188": ("PRICE188_single_endpoint_current", "SINGLE_ENDPOINT",
                     "完成证券和日期分段的真实输出，用原有样本逐批独验；补齐剩余历史和全轴读回。"),
        "price77": (price77_axis, price77_status,
                    ("补齐固定截点以外的历史日期，沿原冻结种子独验各来源的数值，并从原入口读回。"
                     if price77_status == "SINGLE_ENDPOINT" else
                     "沿冻结递归种子补齐尚缺的证券及历史日期，并按范围保存检查点、独验与原入口读回。")),
        "month": ("MONTH61_formal_axis_current", "PARTIAL_HISTORY",
                  "完成未接受桶年和独验，分别保留输入缺失与域状态；按同一正式事务登记。"),
        "fiscal": ("FISCAL162_formal_axis_current", "PARTIAL_HISTORY",
                   "完成未入账年月的 64 桶和独验，绑定财报可用版本；按同一正式事务登记。"),
        "daily6": ("OTHER39_daily6_formal_axis_current", "PARTIAL_HISTORY",
                   "完成剩余桶年的真实产物、冻结样本及原生退出，再做正式读回。"),
        "cross26": ("OTHER39_cross26_formal_state_axis_current", "PARTIAL_REFERENCE_STATE_HISTORY",
                    "补齐桶年及当时参考池、可用时点和有限值抽样；按同一版本逐期读回。"),
        "history2": ("OTHER39_History2_formal_state_axis_current", "CONDITIONAL_HISTORY",
                     "补全原截面参考池及当时摄入，按同一冻结算式和原状态逐期复验。"),
        "momrev": ("OTHER39_MomRev_formal_state_axis_current", "CONDITIONAL_HISTORY",
                   "收齐当期合法参考池和时点，复验有限输出与完整排名。"),
        "momvol": ("OTHER39_MomVol_formal_state_axis_current", "CONDITIONAL_HISTORY",
                   "核对隔离扩展版和全局资格绑定、确认参考池并复验有限输出。"),
        "firmagemom": ("OTHER39_FirmAgeMom_formal_state_axis_current", "CONDITIONAL_HISTORY",
                       "关闭参考池与收益口径缺口后，复验逐期有限值。"),
        "firmage": ("OTHER39_FirmAge_formal_axis_current", "ACCEPTED_OWN_HISTORICAL_VARIANT",
                    "复用已签字的原生观察月龄版本；其他可用时点、口径或评分用途分别验收。"),
        "beta": ("OTHER39_BetaTailRisk_formal_axis_current", "ACCEPTED_OWN_HISTORICAL_VARIANT",
                 "复用正式质量条件版本；单独核原特征数据口径和使用时点。"),
    }
    by_source = {
        sid: "price77" if item["group"] == "S03" else "price188"
        for sid, item in price["records"].items()
    }
    for key, members in (
        ("month", month["formal_source_ids"]), ("fiscal", names["FISCAL162"]),
        ("daily6", daily_ids), ("cross26", cross_ids), ("history2", names["HISTORY2"]),
        ("momrev", ["OSAP:2026.10:MomRev"]), ("momvol", ["OSAP:2026.10:MomVol"]),
        ("firmage", ["OSAP:2026.10:FirmAge"]), ("firmagemom", ["OSAP:2026.10:FirmAgeMom"]),
        ("beta", names["BETA1"]),
    ):
        require(not by_source.keys() & set(members), f"Overlapping source assignment: {key}")
        by_source.update(dict.fromkeys(members, key))

    output = []
    seen = set()
    for row in register:
        sid, component = row["source_id"], row["component"]
        source = catalog["records"][sid]
        require((sid, component) not in seen and component in source["components"]
                and row["batch"] == source["batch_id"]
                and row["frozen_version"] == source["effective_project_version"]
                and row["catalog_contract_hash"] == source["contract_hash"], f"Frozen key drift: {sid} {component}")
        key = by_source[sid]
        axis, status, closure = categories[key]
        output.append({
            "source_id": sid, "component": component, "frozen_version": row["frozen_version"],
            "frozen_contract_sha256": row["catalog_contract_hash"], "axis": key,
            "current_evidence_status": status, "closing_evidence": closure,
        })
        seen.add((sid, component))
    expected = {(sid, component) for sid, source in catalog["records"].items() for component in source["components"]}
    require(seen == expected and (len(by_source), len(seen)) == (527, 578), "Frozen inventory coverage mismatch")

    counts_by_axis = Counter(row["axis"] for row in output)
    counters = (
        "accepted_keys", "planned_keys", "total_keys", "accepted_bucket_years", "total_bucket_years",
        "planned_bucket_years", "accepted_months", "planned_months", "planned_periods", "accepted_natives",
        "planned_natives", "finite_arithmetic_sample_cases", "prespecified_independent_cases",
        "prespecified_state_cases", "prespecified_state_clock_cases", "receipt", "latest_receipt",
        "endpoint", "project_version", "axis_version", "scope", "all_keys_independent_arithmetic",
    )
    by_axis = {}
    for key, (axis, status, _) in categories.items():
        entry = current[axis]
        metric = {k: entry[k] for k in counters if k in entry}
        if key == "price77":
            metric["accepted_buckets"] = len(entry["accepted_buckets"])
            metric["planned_buckets"] = 64
            for counter in ("independent_numeric_cases", "independent_nonfinite_cases", "all_dates_complete",
                            "all77_independent_arithmetic"):
                if counter in entry:
                    metric[counter] = entry[counter]
            if entry.get("latest_receipts"):
                metric["latest_receipt"] = entry["latest_receipts"][-1]
        if "accepted_periods" in entry:
            periods = entry["accepted_periods"]
            require(len(periods) == len(set(periods)) and all(len(v) == 6 and v.isdigit() for v in periods),
                    "Invalid accepted fiscal periods")
            metric["accepted_periods_count"] = len(periods)
        total = metric.get("planned_keys", metric.get("total_keys"))
        if total is not None:
            require(0 <= metric["accepted_keys"] <= total, f"Invalid accepted key count: {key}")
            metric["remaining_axis_keys"] = total - metric["accepted_keys"]
        by_axis[key] = {"official_field": axis, "status": status, "frozen_components": counts_by_axis[key],
                        "frozen_definitions": sum(value == key for value in by_source.values()), "axis_metrics": metric}
    require(sha256(LEDGER.read_bytes()).hexdigest() == pins["official_progress"]["sha256"],
            "Official ledger changed during read, retry")
    return {
        "checked_at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "definitions": len(by_source), "components": len(seen),
        "scope": "Exact frozen identity and official evidence mapping. Counts apply once to each whole axis.",
        "overall_completion": None, "efficacy_or_production_adoption_established": False,
        "axis_details": by_axis, "sources": pins, "components_and_closing_evidence": output,
    }


if __name__ == "__main__":
    json.dump(reconcile(), sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")
