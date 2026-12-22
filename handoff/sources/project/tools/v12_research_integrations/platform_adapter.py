"""Bounded QuantMind Platform checks against original project evidence."""

import ast
from collections import Counter
import csv
from hashlib import sha256
import importlib.util
import io
import json
import math
from pathlib import Path
import statistics


WORKS = Path("因子研究与量化选股")
REGISTER = WORKS / "V1.2全量验收/frozen_component_register.csv"
STATUS = WORKS / "V1.2全量验收/historical_scope_current.json"
PHASE = WORKS / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CATALOG = PHASE / "D_REAL统一计算入口_v46/catalog.json"
PRICE_CORE = PHASE / "A_共享价格计算组_v2"
PRICE_INPUT = PRICE_CORE / "shared_OHLCV_cache_v1/OHLCV_grid_REAL.parquet"
TARGET = Path(
    "05_数据与运行支撑/项目地图/V1.2并行分派/selection/reproduction/Mom12m-202105.json"
)
PIN_REGISTER = "16dcd728da81cb0b8a5e928f8332aeaf43effe07f16f0a103397661bafde098c"
PIN_CATALOG = "3fd9f3eb4ac4889f7a245751559dd7fbfd3562024a85c7ff5efe06b79faa3e6e"
PIN_PRICES = "18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae"
PIN_NATIVE_PY = "3cf0236351f6661032efc38fc65f9d62b52f1c9f8fd1fbeb1c85729a9947d0c4"
PIN_NATIVE_LIB = "c4516eb2aaba8efdc78bf316a0e65fac5e266400fdc2273117cfd27daa53b5c5"
PIN_TARGET = "cb8781c965f63578e296a52c8741aceab6ee6e6ca301bb2028c4a499559f4e62"
UPSTREAM_COMPILER = Path("tools/four_project_sources/platform/backend/shared/dsl/compiler.py")
PIN_COMPILER = "3cb6e79e327b87800ce0e70fe6b4f314918a88f5073949e2f9c887e542c459a9"
WMA_ID = "TALIB::WMA"
SURVEY = Path("05_数据与运行支撑/项目地图/外部来源调研/2026-12-10_冻结527免费与付费全量核查/冻结527_逐项现成值与远程计算核查.csv")
PIN_SURVEY = "b104bd92f65a96d7d3f8129cda9405f726e4853977446eae94e7473a52af647a"


def _read(project, relative, expected):
    raw = (project / relative).read_bytes()
    if sha256(raw).hexdigest() != expected:
        raise ValueError(f"PLATFORM_SOURCE_HASH_CHANGED: {relative.name}")
    return raw


def source_survey(project, definitions):
    raw = _read(project, SURVEY, PIN_SURVEY).decode("utf-8-sig")
    records = list(csv.DictReader(io.StringIO(raw)))
    by_id = {row["定义ID"]: row for row in records}
    if len(records) != 527 or by_id.keys() != definitions or sum(int(row["输出分量数"]) for row in records) != 578:
        raise ValueError("PLATFORM_SURVEY_IDENTITY_MISMATCH")
    counts = Counter()
    sources = {}
    for key, row in by_id.items():
        code = row["核查结论"].split("_", 1)[0]
        label = {
            "A": "作者版公开文件有列",
            "B": "作者版目录有候选，权限及值待验",
            "C": "远程计算候选，冻结口径待验",
        }.get(code, "现成值来源待核")
        if not row["能否现在替换正式冻结值"].startswith("否"):
            raise ValueError("PLATFORM_SURVEY_CANNOT_PUBLISH_REPLACEMENTS")
        counts[label] += 1
        sources[key] = {"evidence_state": label, "candidate": row["候选来源"], "column_or_endpoint": row["来源列或端点"],
                        "recorded_observation": row["本轮实际验证"], "remaining_checks": row["仍需核对"],
                        "formal_replacement": False}
    return dict(counts), sources


def catalog(project: Path, params: dict) -> dict:
    from backend.services.engine.data_platform.quantdb_factor_dictionary import definition_for

    register = _read(project, REGISTER, PIN_REGISTER).decode("utf-8-sig")
    official_catalog = json.loads(_read(project, CATALOG, PIN_CATALOG))
    status_bytes = (project / STATUS).read_bytes()
    status = json.loads(status_bytes)
    records = list(official_catalog["records"].values())
    checked = {}
    for definition in records:
        key = definition["source_id"]
        for component in definition["components"]:
            if (key, component) in checked:
                raise ValueError("PLATFORM_FROZEN_COMPONENT_DUPLICATE")
            checked[key, component] = definition
    live = {
        (item["source_id"], item["component"]): item
        for item in status["components_and_closing_evidence"]
    }
    register_rows = list(csv.DictReader(io.StringIO(register)))
    rows = {
        (item["source_id"], item["component"]): item for item in register_rows
    }
    if not (
        len({row["source_id"] for row in records}) == len(records) == status["definitions"] == 527
        and len(rows) == len(register_rows) == len(checked) == len(live) == status["components"] == 578
        and len(status["components_and_closing_evidence"]) == len(live)
        and rows.keys() == checked.keys() == live.keys()
        and status["sources"]["frozen_register"]["sha256"] == PIN_REGISTER
        and status["sources"]["frozen_catalog"]["sha256"] == PIN_CATALOG
    ):
        raise ValueError("PLATFORM_FROZEN_COVERAGE_MISMATCH")
    source_counts, external_sources = source_survey(project, {key[0] for key in checked})
    components = []
    for key, row in rows.items():
        version = row["frozen_version"]
        contract = row["catalog_contract_hash"]
        original = checked[key]
        current = live[key]
        if not (
            version == original["effective_project_version"] == current["frozen_version"]
            and contract == original["contract_hash"] == current["frozen_contract_sha256"]
        ):
            raise ValueError("PLATFORM_FROZEN_VERSION_MISMATCH")
        components.append(
            {
                "definition_id": key[0],
                "component_id": key[1],
                "version": version,
                "contract_sha256": contract,
                "parameters": original["parameters"],
                "source_ref": original["source_contract_ref"],
                "axis": current["axis"],
                "fixed_scope_acceptance": row["fixed_scope_acceptance"],
                "historical_status": current["current_evidence_status"],
                "closing_evidence": current["closing_evidence"],
                "external_source": external_sources[key[0]],
            }
        )
    comparison_columns = ("mom_rsi_14", "ind_relative_momentum_20")
    upstream_candidates = {
        key: definition_for(key) for key in comparison_columns
    }
    return {
        "source_id": "V12_FROZEN_FACTOR_CATALOG",
        "source_sha256": PIN_CATALOG,
        "permission": "project_frozen_definition_metadata",
        "register_sha256": PIN_REGISTER,
        "status_sha256": sha256(status_bytes).hexdigest(),
        "definitions": 527,
        "components": 578,
        "rows": components,
        "method": "Native QuantMind QuantDB metadata, alongside original 02 identities",
        "consumer": "02",
        "upstream_candidates": upstream_candidates,
        "upstream_candidate_equivalence": "unverified_and_not_used_to_match",
        "source_survey": {"sha256": PIN_SURVEY, "counts": source_counts, "formal_replacements_accepted": 0},
        "historical_full_scope": "paused",
        "limitations": [
            "Upstream market metadata and the authoritative project registry remain independent.",
            "Historical completeness, calculation correctness, efficacy, and actual adoption are separate.",
        ],
    }


def _project_reference(project):
    relative = PRICE_CORE / "native.py"
    _read(project, relative, PIN_NATIVE_PY)
    _read(project, PRICE_CORE / "source_reference.dylib", PIN_NATIVE_LIB)
    spec = importlib.util.spec_from_file_location("_v12_platform_wma_reference", project / relative)
    if spec is None or spec.loader is None:
        raise ValueError("PLATFORM_FROZEN_NATIVE_REFERENCE_UNAVAILABLE")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.call


def _candidate_wma(project, pandas, numpy):
    # The full DSL package fails at this commit because its compiler imports
    # a logger symbol absent from the upstream module. Reuse the exact helper
    # emitted by the pinned compiler, without running the trading DSL package.
    upstream = ast.parse(_read(project, UPSTREAM_COMPILER, PIN_COMPILER))
    compiler, = (node for node in upstream.body if isinstance(node, ast.ClassDef) and node.name == "DSLCompiler")
    method, = (
        node for node in compiler.body
        if isinstance(node, ast.FunctionDef) and node.name == "_generate_technical_indicators"
    )
    returned, = (statement for statement in method.body if isinstance(statement, ast.Return))
    generated = ast.literal_eval(returned.value)
    helpers = ast.parse(generated)
    function, = (node for node in helpers.body if isinstance(node, ast.FunctionDef) and node.name == "wma")
    body = ast.Module(body=[function], type_ignores=[])
    namespace = {"pd": pandas, "np": numpy}
    exec(compile(body, "<pinned QuantMind DSL WMA helper>", "exec"), namespace)
    return namespace["wma"], sha256(generated.encode()).hexdigest()


def compare(project: Path, params: dict) -> dict:
    import numpy as np
    import pandas as pd
    import pyarrow.parquet as pq
    raw = _read(project, PRICE_INPUT, PIN_PRICES)
    candidate, generated_sha = _candidate_wma(project, pd, np)
    native = _project_reference(project)
    columns = [
        "native_security_id", "session_date", "source_observation_present",
        "native_key_state", "close_purpose_quality_ready", "field_issue_mask", "close",
    ]
    month_from, month_to = "2019-11-01", "2020-12-31"
    # The pre-reviewed file is 280 KiB. Avoid dataset-level background I/O for this bounded read.
    parquet = pq.ParquetFile(io.BytesIO(raw), pre_buffer=False)
    rows = parquet.read(columns=columns, use_threads=False).to_pylist()
    records = sorted(
        (row for row in rows if row["native_security_id"] == 108939
         and month_from <= row["session_date"].date().isoformat() <= month_to),
        key=lambda row: row["session_date"],
    )
    if not records or len({row["session_date"] for row in records}) != len(records):
        raise ValueError("PLATFORM_SAMPLE_IDENTITY_MISMATCH")
    values = []
    for record in records:
        value = record["close"]
        usable = (
            record["source_observation_present"]
            and record["native_key_state"] in {"EXACT_SNAPSHOT_JOIN", "EXACT_RECONCILED_SNAPSHOT_CLASS"}
            and record["close_purpose_quality_ready"] is True
            and type(record["field_issue_mask"]) is int
            and not record["field_issue_mask"] & 776
            and value is not None
            and math.isfinite(value)
            and value > 0
        )
        values.append(float(value) if usable else math.nan)
    values = np.array(values, dtype=np.float64)

    def checked(series):
        actual = candidate(pd.Series(series), 30).to_numpy()
        expected = np.full(len(series), math.nan)
        edges = np.flatnonzero(np.diff(np.r_[False, np.isfinite(series), False]))
        for left, right in zip(edges[::2], edges[1::2], strict=True):
            if right - left >= 30:
                begin, segment = native("WMA", series[left:right].tolist(), {"optInTimePeriod": 30})
                expected[left + begin : left + begin + len(segment)] = segment
        return actual, expected

    actual, expected = checked(values)
    target = np.array([row["session_date"].year == 2020 for row in records])
    finite = target & np.isfinite(expected)
    same = np.isclose(actual, expected, rtol=1e-10, atol=1e-12, equal_nan=True)
    fixture = np.arange(1.0, 101.0)
    fixture[40] = math.nan
    gap_actual, gap_expected = checked(fixture)
    gap_passed = bool(np.allclose(gap_actual, gap_expected, rtol=1e-10, atol=1e-12, equal_nan=True))
    if not np.any(finite):
        raise ValueError("PLATFORM_NO_FINITE_REFERENCE_OUTPUT")
    mismatches = int(np.count_nonzero(target & ~same))
    return {
        "source_id": WMA_ID,
        "definition_id": WMA_ID,
        "component_id": WMA_ID,
        "source_sha256": PIN_PRICES,
        "input_path": PRICE_INPUT.as_posix(),
        "permission": "project_pinned_bounded_local_price_research",
        "reference_sha256": PIN_NATIVE_LIB,
        "candidate_generated_source_sha256": generated_sha,
        "upstream_compiler_sha256": PIN_COMPILER,
        "security_id": "SHARADAR:108939",
        "symbol": None,
        "market": "US",
        "currency": "USD",
        "timezone": "America/New_York",
        "target_year": 2020,
        "window": 30,
        "price_basis": "split-adjusted close in the pinned usability grid",
        "consumer": "02",
        "method": "Pinned QuantMind DSL WMA helper versus the V1.2 native oracle",
        "target_rows": int(np.count_nonzero(target)),
        "finite_pairs": int(np.count_nonzero(finite & np.isfinite(actual))),
        "max_abs_difference": float(np.max(np.abs(actual[finite] - expected[finite]))),
        "mismatches": mismatches,
        "synthetic_gap_test": "matched" if gap_passed else "mismatch",
        "outcome": "matched_bounded_sample" if mismatches == 0 and gap_passed else "mismatch",
        "limitations": [
            "Bounded WMA30 evidence only. No full-history calculation or speed claim.",
            "The full upstream DSL import fails because the compiler's logger import is missing.",
            "No change to official formulas, release state or prior factor acceptance.",
        ],
    }


def quality(project: Path, params: dict) -> dict:
    from backend.shared.inference_stats import compute_score_distribution

    envelope = json.loads(_read(project, TARGET, PIN_TARGET))
    target = envelope["target"]
    positions = target["positions"]
    values = [float(row["score"]) for row in positions]
    if len(values) != 10 or len({row["security_id"] for row in positions}) != 10 or not all(map(math.isfinite, values)):
        raise ValueError("PLATFORM_SCORE_SET_MISMATCH")
    distribution = compute_score_distribution(values)
    if (
        distribution["count"] != len(values)
        or sum(bucket["count"] for bucket in distribution["histogram"]) != len(values)
        or distribution["mean"] != round(statistics.fmean(values), 6)
        or (distribution["min"], distribution["max"]) != (min(values), max(values))
    ):
        raise ValueError("PLATFORM_QUALITY_ARITHMETIC_MISMATCH")
    return {
        "source_id": target["factor_id"],
        "source_sha256": PIN_TARGET,
        "input_path": TARGET.as_posix(),
        "permission": "project_readonly_published_historical_scores",
        "consumer": "02",
        "market": "US",
        "currency": target["currency"],
        "timezone": "America/New_York",
        "decision_at": target["decision_at"],
        "score_definition_version": target["definition_version"],
        "batch_id": target["batch_id"],
        "target_id": envelope["target_id"],
        "method": "Native QuantMind score distribution with independent count and mean",
        "distribution": distribution,
        "limitations": [
            "Display and statistics for ten already-selected historical scores only.",
            "No new scoring, fitting, efficacy test or policy adoption.",
        ],
    }
