"""Build and check historical-factor batch plans. Never starts a calculator."""

import argparse
import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import shlex
import sys
from tempfile import TemporaryDirectory
from urllib.parse import quote

TOOLS = Path(__file__).resolve().parents[1]
PROJECT = TOOLS.parent
WORKSPACE = PROJECT / "量化选股_月度试点_DeepSeek工作区"
BOARD = PROJECT / "因子研究与量化选股"
sys.path[:0] = [str(TOOLS), str(WORKSPACE)]
from quant_results_volume import ROOT, external_output_lock, require_external_output
from calculation527.catalog import registry, NATIVE
from quant_pilot import real_pilot

LIBRARY = ROOT / "因子历史库"
PLAN = LIBRARY / "规划与交接" / "2015-2025"
OLD = WORKSPACE / "handoff"
REUSE = OLD / "527全量组件与复用索引.json"
HISTORICAL = BOARD / "V1.2全量验收"
INTERFACE = (real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01"
             / "review_batch_v2_1" / "batch_interface_v2_1.json")
CLI = ".venv-qlib/bin/python -B 'tools/历史因子批次/计划.py'"
KEY = ("security_id", "observation_date", "source_id", "component", "formula_version")

# Lanes use the owning history register's reuse axes. MONTH56 and REFERENCE5
# share the old month axis but have different source requirements.
PROFILES = {
    "price188": ("daily", "price,actions", "冻结窗口与技术参数。按分片读取完整预热",
                 "run_price43_expressions.py", "audit_remaining_price_scope.py"),
    "price77": ("daily", "price,actions", "递归固定起算、连续前缀、类型化行情和质量标志",
                "run_price74_prefix.py", "audit_remaining_price_scope.py"),
    "fiscal": ("monthly", "fiscal,issuer,assets", "按时点财报原件、报期、币种及发行人映射",
               "run_fiscal_section.py", "audit_fiscal_section.py"),
    "month56": ("monthly", "price,actions", "真实月末、长窗口、成交额和适用的市场参考序列",
                "monthly_reuse_cohort.py;run_monthly_market7.py", "audit_monthly_section.py"),
    "reference5": ("monthly", "price,reference", "FF3、无风险利率、日期掩码及各自实际可用版本",
                   "reference5_cohort.py", "audit_reference5_section.py"),
    "cross26": ("daily", "price,actions", "逐节点完整参考截面和历史证券资格，输出桶不缩小参考池",
                "", "cross_reference_audit.py"),
    "daily6": ("daily", "price,actions", "历史日频目标池、价量及因子各自窗口",
               "run_dynamic6_daily.py", "audit_daily_section.py"),
    "momrev": ("monthly", "price,actions", "动量及反转窗口、交易日历和冻结参考截面",
               "", "dynamic_monthly_qualification.py"),
    "momvol": ("monthly", "price,actions", "动量、成交量窗口、交易日历和冻结参考截面",
               "", "dynamic_monthly_qualification.py"),
    "beta": ("monthly", "price,reference", "端点合规的长期参考收益、完整依赖池及有效配对",
             "beta_tail_cohort.py", "audit_beta_section.py"),
    "firmage": ("monthly", "issuer", "上市、首次交易、证券存续及左截断",
                "firmage_cohort.py", "audit_agefam_section.py"),
    "firmagemom": ("monthly", "issuer,price,actions", "历史身份、年龄分组完整参考池及动量",
                   "", "audit_age_momentum_beta.py"),
    "history2": ("monthly", "fiscal,issuer,assets", "逐年财报和研发历史、历史排名与研发参考池",
                 "", "audit_history2_section.py"),
}


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def put_json(path, data):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def put_csv(path, rows):
    with path.open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream)


def input_locations():
    doc = load(INTERFACE)
    d = doc["datasets"]
    return {
        "interface": INTERFACE, "calendar": Path(doc["calendar"]["path"]),
        "roster": Path(d["eligibility"]), "security": Path(d["security_master"]),
        "price": real_pilot.DAILY / "store" / "manifest.json",
        "actions": Path(d["actions"]), "fiscal": real_pilot.FISCAL,
        "issuer": Path(d["issuer_company_factor_bridges"]), "assets": Path(d["annual_assets"]),
        "reference": OLD / "市场参考数据预检.json",
        "old_scope": HISTORICAL / "historical_scope_current.json",
        "old_gaps": HISTORICAL / "remaining_scopes_current.json",
    }


def catalog():
    rules = dict(registry())
    reuse = load(REUSE)
    rows = []
    seen = set()
    for ref in reuse["components_and_reuse_axes"]:
        sid, component = ref["source_id"], ref["component"]
        rule = rules[sid]
        if ((sid, component) in seen or component not in rule["components"]
                or ref["current_version"] != rule["current_version"]
                or ref["family"] != rule["family"]):
            raise ValueError(f"Frozen route drift: {sid}/{component}")
        seen.add((sid, component))
        lane = {"REFERENCE5": "reference5", "MONTH56": "month56"}.get(
            rule["family"], ref["official_reuse_axis"])
        root = LIBRARY / "指标" / quote(sid, safe="")
        rows.append({
            "source_id": sid, "component": component, "family": rule["family"],
            "lane": lane, "frequency": PROFILES[lane][0], "formula_version": rule["current_version"],
            "definition": rule["definition_file"], "definition_sha256": rule["authority_sha256"],
            "calculator": rule["calculation_file"], "entry": rule["calculation_entry"],
            "required_roles": json.dumps(rule["required_roles"], ensure_ascii=False, sort_keys=True),
            "parameters": json.dumps(rule["parameters"], ensure_ascii=False, sort_keys=True),
            "legacy_reuse_axis": ref["official_reuse_axis"],
            "legacy_evidence": ref["official_evidence_at_read"],
            "factor_directory": str(root),
            "value_partition_template": str(root / "数值" /
                f"版本={quote(rule['current_version'], safe='')}" / "年份={YYYY}" / "批次={batch_id}"),
        })
    if len(rules) != 527 or seen != {(sid, field) for sid, row in rules.items()
                                      for field in row["components"]} or len(seen) != 578:
        raise ValueError("Expected 527 indicators and 578 exact components")
    return rows


def calendar(path):
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        rows = [r["session_date"] for r in csv.DictReader(stream)
                if "2015-01-01" <= r["session_date"] <= "2025-12-31"]
    if rows != sorted(set(rows)) or len(rows) != 2766 or len({r[:7] for r in rows}) != 132:
        raise ValueError("Date scope or trading calendar changed")
    return rows


def tables():
    definitions = catalog()
    inputs = input_locations()
    sessions = calendar(inputs["calendar"])
    cohorts = {lane: [c for c in definitions if c["lane"] == lane] for lane in PROFILES}
    rows = []
    for month in sorted({day[:7] for day in sessions}):
        days = [d for d in sessions if d.startswith(month)]
        for lane, (frequency, sources, requirement, examples, reviewer) in PROFILES.items():
            batch_id = f"{month}-{lane}"
            batch_root = LIBRARY / "批次" / month / lane
            period = days if frequency == "daily" else days[-1:]
            cols = cohorts[lane]
            rows.append({
                "batch_id": batch_id, "month": month, "lane": lane, "frequency": frequency,
                "first_observation": period[0], "last_observation": period[-1],
                "observation_count": len(period), "indicator_count": len({c["source_id"] for c in cols}),
                "component_count": len(cols), "component_lookup": f"指标与组件.csv where lane = {lane}",
                "input_ids": ",".join(("interface", "calendar", "roster", "security", *sources.split(","))),
                "specific_inputs": requirement,
                "status": "WAITING_BOUND_FULL_SCOPE_ADAPTER",
                "inspect_command": f"{CLI} show {batch_id}",
                "preflight_command": f"{CLI} preflight {batch_id}",
                "prepare_or_compute_command": f"{CLI} command {batch_id} --action compute",
                "resume_command": f"{CLI} command {batch_id} --action resume",
                "verify_command": f"{CLI} verify {batch_id}",
                "batch_root": str(batch_root),
                "input_binding": str(batch_root / "输入绑定.json"),
                "execution_binding": str(batch_root / "执行绑定.json"),
                "receipt": str(batch_root / "验收回执.json"),
                "output_shards": "指标与组件.csv → value_partition_template；批次回执登记每个已提交分片",
                "existing_reference_only": examples, "existing_review_reference": reviewer,
            })
    return definitions, inputs, sessions, rows


def build():
    require_external_output(PLAN)
    definitions, inputs, sessions, rows = tables()
    PLAN.parent.mkdir(parents=True, exist_ok=True)
    lock = PLAN.parent / ".计划生成.lock"
    with external_output_lock(lock), TemporaryDirectory(dir=PLAN.parent) as temporary:
        if PLAN.exists():
            raise ValueError(f"Existing plan is preserved: {PLAN}")
        staged = Path(temporary) / PLAN.name
        staged.mkdir()
        put_csv(staged / "批次任务表.csv", rows)
        put_csv(staged / "指标与组件.csv", definitions)
        put_csv(staged / "交易日.csv", [{"trade_date": d, "month": d[:7]} for d in sessions])
        put_json(staged / "公共输入候选索引.json", {
            key: {"path": str(p), "resolved_path": str(p.resolve()), "available_path": p.exists(),
                  "manifest_sha256": digest(p) if p.is_file() and p.suffix == ".json" else None,
                  "status": "CANDIDATE_SOURCE_REQUIRES_BATCH_SCOPE_AND_CLOCK_BINDING"}
            for key, p in inputs.items()
        })
        paths = ("批次任务表.csv", "指标与组件.csv", "交易日.csv", "公共输入候选索引.json")
        put_json(staged / "计划清单.json", {
            "range": ["2015-01-01", "2025-12-31"], "months": 132, "trade_sessions": len(sessions),
            "definitions": 527, "components": 578, "batches": len(rows), "formal_compute_started": False,
            "files": {name: digest(staged / name) for name in paths},
            "route_catalog_sha256": digest(REUSE),
        })
        require_external_output(PLAN, staged)
        staged.rename(PLAN)


def verify_plan_files():
    require_external_output(PLAN)
    plan = load(PLAN / "计划清单.json")
    for name, sha in plan["files"].items():
        if digest(PLAN / name) != sha:
            raise ValueError(f"Plan file changed: {name}")


MVP_FACTORS = {
    "price188": "TALIB::ROC",
    "price77": "TALIB::NATR",
    "month56": "JKP153:ret_12_1",
    "fiscal": "JKP153:gp_at",
}
MVP_TABLE_SHA256 = "903330c8a8f26521d59bdd71855c871f31067731bf4ec4a1436eda8da434f0ab"


def batch_components(row):
    return [item for item in read_csv(PLAN / "指标与组件.csv")
            if item["lane"] == row["lane"]
            and ("mvp_source_id" not in row or item["source_id"] == row["mvp_source_id"])]


def select(batch_id):
    verify_plan_files()
    parent_id = batch_id.removesuffix("-mvp")
    row = next((r for r in read_csv(PLAN / "批次任务表.csv") if r["batch_id"] == parent_id), None)
    if row is None:
        raise ValueError(f"Unknown batch: {batch_id}")
    if parent_id != batch_id:
        source_id = MVP_FACTORS.get(row["lane"])
        if source_id is None:
            raise ValueError(f"Lane outside the MVP: {parent_id}")
        folder = Path(row["batch_root"]) / "MVP首批"
        row.update(batch_id=batch_id, parent_batch_id=parent_id, mvp_source_id=source_id,
                   indicator_count="1", component_lookup=f"指标与组件.csv where source_id = {source_id}",
                   batch_root=str(folder))
        components = batch_components(row)
        if len(components) != 1:
            raise ValueError(f"Expected one frozen MVP component: {source_id}")
        row["component_count"] = str(len(components))
        for key in ("input_binding", "execution_binding", "receipt"):
            row[key] = str(folder / Path(row[key]).name)
        for key in ("inspect_command", "preflight_command", "prepare_or_compute_command",
                    "resume_command", "verify_command"):
            row[key] = row[key].replace(parent_id, batch_id)
        table = PLAN / "MVP首批任务表.csv"
        if digest(table) != MVP_TABLE_SHA256:
            raise ValueError("MVP task table changed")
        planned = next(r for r in read_csv(table) if r["batch_id"] == batch_id)
        component = components[0]
        for key in ("component", "formula_version", "parameters"):
            row[key] = component[key]
        row["value_partition_template"] = (component["value_partition_template"]
            .replace("{YYYY}", row["month"][:4]).replace("{batch_id}", batch_id))
        if planned != row:
            raise ValueError(f"MVP plan differs from frozen component or batch: {batch_id}")
    return row


def find_factor(source_id):
    verify_plan_files()
    definitions = [
        row for row in read_csv(PLAN / "指标与组件.csv") if row["source_id"] == source_id
    ]
    if not definitions:
        raise ValueError(f"Unknown frozen source ID: {source_id}")
    lane = definitions[0]["lane"]
    return {
        "definitions": definitions,
        "batches": [row["batch_id"] for row in read_csv(PLAN / "批次任务表.csv") if row["lane"] == lane],
    }


def check_binding(row):
    batch_root = Path(row["batch_root"])
    binding = Path(row["input_binding"])
    require_external_output(batch_root, binding)
    bound = load(binding)
    if bound["batch_id"] != row["batch_id"] or bound["scope"] != "APPROVED_FULL_POOL":
        raise ValueError("Input binding needs the exact batch and approved full-pool scope")
    if bound["task_table_sha256"] != digest(PLAN / "批次任务表.csv"):
        raise ValueError("Input binding refers to a different task table")
    required = set(row["input_ids"].split(",")) - {"interface"}
    if required - bound["sources"].keys():
        raise ValueError(f"Missing input roles: {sorted(required - bound['sources'].keys())}")
    for source in bound["sources"].values():
        if not source["version"] or not source["clock_evidence"] or not source["files"]:
            raise ValueError("Input lacks version, time evidence or pinned files")
        for pin in source["files"]:
            if digest(Path(pin["path"])) != pin["sha256"]:
                raise ValueError(f"Input changed: {pin['path']}")
    target = Path(bound["expected_keys"]["path"])
    require_external_output(target)
    if digest(target) != bound["expected_keys"]["sha256"]:
        raise ValueError("Expected-key manifest changed")
    scope_receipt = bound["scope_receipt"]
    receipt_path = Path(scope_receipt["path"])
    require_external_output(receipt_path)
    if digest(receipt_path) != scope_receipt["sha256"]:
        raise ValueError("Target and reference pool receipt changed")
    receipt = load(receipt_path)
    if (receipt["batch_id"] != row["batch_id"]
            or receipt["expected_keys_sha256"] != bound["expected_keys"]["sha256"]
            or receipt["status"] != "TARGET_AND_REFERENCE_SCOPE_VERIFIED"):
        raise ValueError("Pool receipt does not verify the bound expected keys")
    return bound


def command(row, action):
    check_binding(row)
    path = Path(row["execution_binding"])
    require_external_output(path)
    bound = load(path)
    if (bound["batch_id"] != row["batch_id"]
            or bound["input_binding_sha256"] != digest(Path(row["input_binding"]))
            or bound["status"] != "APPROVED_AND_VERIFIED_ON_REAL_TARGET_SCOPE"):
        raise ValueError("Full-scope calculator has no matching accepted binding")
    adapter = Path(bound["adapter_path"]).resolve(strict=True)
    if not adapter.is_relative_to(PROJECT) or digest(adapter) != bound["adapter_sha256"]:
        raise ValueError("Calculator path or hash differs from the accepted binding")
    for pin in bound["acceptance_receipts"]:
        proof = Path(pin["path"])
        require_external_output(proof)
        if digest(proof) != pin["sha256"]:
            raise ValueError("Calculator acceptance receipt changed")
    args = bound[action + "_args"]
    if not bound["acceptance_receipts"] or not isinstance(args, list) or not all(isinstance(a, str) for a in args):
        raise ValueError("Missing accepted calculator receipt or exact argument array")
    if str(row["batch_root"]) not in args:
        raise ValueError("Calculator arguments do not bind the batch output")
    return shlex.join([str(PROJECT / ".venv-qlib/bin/python"), "-B", str(TOOLS / "quant_results_volume.py"),
                       "--output", row["batch_root"], "--", str(PROJECT / ".venv-qlib/bin/python"),
                       "-B", str(adapter), *args])


def records(path):
    if path.suffix == ".parquet":
        import pyarrow.parquet as pq
        for group in pq.ParquetFile(path).iter_batches(batch_size=65536):
            yield from group.to_pylist()
    else:
        yield from read_csv(path)


def aware_clock(value):
    clock = datetime.fromisoformat(str(value))
    if clock.utcoffset() is None:
        raise ValueError("Timestamps must include a UTC offset")
    return clock


def check_natr_boundary(key, state, first_possible_date):
    if key[2] != "TALIB::NATR" or key[4] != "PROJECT_STATE_SEED20180102_DAILY_v1":
        return
    if key[1] < "2018-01-02" and state != "HELD_VERSION":
        raise ValueError(f"NATR observation precedes the frozen seed: {key}")
    if key[1] < first_possible_date and state in ("FINITE", "REUSED_FINITE"):
        raise ValueError(f"NATR needs at least 15 sessions from its frozen seed: {key}")


def verify(row):
    from collections import Counter
    bound = check_binding(row)
    proof_path = Path(row["receipt"])
    require_external_output(proof_path)
    proof = load(proof_path)
    if (proof["batch_id"] != row["batch_id"]
            or proof["input_binding_sha256"] != digest(Path(row["input_binding"]))):
        raise ValueError("Output receipt refers to a different batch or input")
    valid = {
        (r["source_id"], r["component"], r["formula_version"]): Path(
            r["value_partition_template"].replace("{YYYY}", row["month"][:4])
            .replace("{batch_id}", row["batch_id"])
        )
        for r in batch_components(row)
    }
    calendar = list(read_csv(PLAN / "交易日.csv"))
    sessions = [r["trade_date"] for r in calendar]
    first_natr_date = sessions[sessions.index("2018-01-02") + 14]
    days = [r["trade_date"] for r in calendar if r["month"] == row["month"]]
    if row["frequency"] == "monthly":
        days = days[-1:]
    expected = {}
    seen_dates = set()
    for r in records(Path(bound["expected_keys"]["path"])):
        key = tuple(str(r[name]) for name in KEY)
        if not r["security_id"] or key[2:] not in valid or key[1] not in days or key in expected:
            raise ValueError(f"Invalid or duplicate expected key: {key}")
        expected[key] = aware_clock(r["cutoff_utc"])
        seen_dates.add(key[1])
    if seen_dates != set(days) or {k[2:] for k in expected} != valid.keys():
        raise ValueError("Expected scope missing a scheduled date or component")
    if len(expected) != proof["expected_rows"]:
        raise ValueError("Expected-key count disagrees with receipt")
    counts = Counter()
    for shard in proof["shards"]:
        path = Path(shard["path"])
        require_external_output(path)
        if digest(path) != shard["sha256"]:
            raise ValueError(f"Result changed: {path}")
        count = 0
        for r in records(path):
            key = tuple(str(r[col]) for col in KEY)
            cutoff = expected.pop(key, None)
            base = valid.get(key[2:])
            if cutoff is None or base is None or not path.resolve().is_relative_to(base.resolve()):
                raise ValueError(f"Unexpected, duplicate, or misplaced result: {key}")
            if aware_clock(r["cutoff_utc"]) != cutoff:
                raise ValueError(f"Cutoff changed: {key}")
            state = r["state"]
            check_natr_boundary(key, state, first_natr_date)
            if state in ("FINITE", "REUSED_FINITE"):
                if not Decimal(str(r["raw_value"])).is_finite():
                    raise ValueError(f"Invalid numeric result: {key}")
                available = r.get("available_utc")
                if not available or aware_clock(available) > cutoff:
                    raise ValueError(f"Value lacks verified availability before cutoff: {key}")
                if not r["provenance_id"]:
                    raise ValueError(f"Value lacks provenance: {key}")
            elif (state not in ("RULE_NULL", "HELD_SOURCE", "HELD_CLOCK", "HELD_VERSION")
                  or r.get("raw_value") not in (None, "") or not r["reason"]):
                raise ValueError(f"Invalid missing-value state: {key}")
            counts[state] += 1
            count += 1
        if count != shard["rows"]:
            raise ValueError(f"Shard row count changed: {path}")
    if expected or dict(counts) != proof["states"]:
        raise ValueError("Missing keys or receipt state counts differ")
    for pin in proof["independent_receipts"]:
        require_external_output(Path(pin["path"]))
        if digest(Path(pin["path"])) != pin["sha256"]:
            raise ValueError("Independent evidence changed")
    return {"batch_id": row["batch_id"], "states": counts,
            "status": "KEYS_RECONCILED_WITH_HOLDS" if any(k.startswith("HELD") for k in counts)
            else "KEYS_RECONCILED", "independent_numeric_review_linked": bool(proof["independent_receipts"]),
            "formal_adoption": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    sub.add_parser("build")
    lookup = sub.add_parser("find")
    lookup.add_argument("source_id")
    for op in ("show", "preflight", "command", "verify"):
        child = sub.add_parser(op)
        child.add_argument("batch_id")
        if op == "command":
            child.add_argument("--action", choices=("compute", "resume"), required=True)
    args = parser.parse_args()
    try:
        if args.operation == "build":
            build()
            result = load(PLAN / "计划清单.json")
        elif args.operation == "find":
            result = find_factor(args.source_id)
        else:
            row = select(args.batch_id)
            if args.operation == "show":
                result = {"batch": row, "components": batch_components(row)}
            elif args.operation == "preflight":
                check_binding(row)
                result = {"batch_id": row["batch_id"], "status": "INPUT_BINDING_VERIFIED"}
            elif args.operation == "command":
                print(command(row, args.action))
                return 0
            else:
                result = verify(row)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (OSError, RuntimeError, KeyError, ValueError, TypeError, InvalidOperation) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
