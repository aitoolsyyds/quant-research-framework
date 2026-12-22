"""Reconcile exact frozen IDs, output components and current implementation routes."""

from collections import Counter
import csv
import hashlib
import importlib.util
import json
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1]
PROJECT = WORKSPACE.parent
BOARD = PROJECT / "因子研究与量化选股"
DEFINITIONS = BOARD / "527指标最终验收"
CORRECTIONS = BOARD / "因子定义修正"
NATIVE = BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46"


def digest(body):
    return hashlib.sha256(body).hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def check_pins():
    ready = load(NATIVE / "CODE_READY.json")
    for pin in ready["code_pins"]:
        path = Path(pin["path"])
        if not path.is_relative_to(BOARD):
            raise ValueError("native pin outside the owning project")
        body = path.read_bytes()
        if len(body) != pin["bytes"] or digest(body) != pin["sha256"]:
            raise ValueError(f"native source has drifted: {path.name}")


def definition_path(filename, mirror):
    relative = Path(filename)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"Invalid definition path: {filename}")
    original = DEFINITIONS / relative
    if original.resolve(strict=True) != mirror / original.relative_to(PROJECT):
        raise ValueError(f"Unexpected T7 definition target: {filename}")
    return original


def registry():
    spec = importlib.util.spec_from_file_location("quant_results_volume", PROJECT / "tools/quant_results_volume.py")
    guard = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(guard)
    mirror = guard.require_external_output(guard.ROOT / DEFINITIONS.relative_to(PROJECT))
    check_pins()
    frozen = load(DEFINITIONS / "527逐项验收状态.json")["definitions"]
    rows = load(NATIVE / "catalog.json")["records"]
    overrides = load(CORRECTIONS / "当前修正.json")["effective_research_overrides"]
    if len(frozen) != 527 or set(frozen) != set(rows):
        raise ValueError("calculation catalog and exact frozen-ID denominator differ")
    changed = {key for key, card in frozen.items() if card["current_version"] != rows[key]["effective_project_version"]}
    if changed != set(overrides):
        raise ValueError("a definition-version change has no current override route or vice versa")
    evidence = {}
    for sid, card in frozen.items():
        pin = card["definition_authority"]
        path = definition_path(pin["file"], mirror)
        if path not in evidence:
            body = path.read_bytes()
            evidence[path] = (digest(body), json.loads(body)["definitions"])
        hashed, batch = evidence[path]
        if (hashed != pin["sha256"] or sid not in batch
                or card["final_status"] not in ("VERIFIED_AUTHORITY_ALIGNED", "VERIFIED_WITH_PROJECT_CONVENTION")):
            raise ValueError(f"definition acceptance/evidence mismatch for {sid}")
        old = rows[sid]
        if len(set(old["components"])) != card["component_count"] or len(old["components"]) != card["component_count"]:
            raise ValueError(f"component coverage mismatch for {sid}")
        source = Path(old["component_path"])
        if not source.is_file() or not source.is_relative_to(BOARD):
            raise ValueError(f"missing native arithmetic source for {sid}")
        if sid in overrides and Path(overrides[sid]).resolve(strict=True) != path.resolve(strict=True):
            raise ValueError(f"current correction points to a different authority for {sid}")
        yield sid, {
            "source_id": sid, "family": old["batch_id"], "components": old["components"],
            "current_version": card["current_version"], "prior_version": old["effective_project_version"],
            "route": "CURRENT_CORRECTION" if sid in changed else "EXISTING_NATIVE",
            "component_schema": old["component_schema"], "required_roles": old["field_role_contract"],
            "parameters": old["parameters"], "source_authority": pin["source"],
            "authority_sha256": hashed, "definition_file": str(path.relative_to(PROJECT)),
            "calculation_file": str((CORRECTIONS / "current.py" if sid in changed else source).relative_to(PROJECT)),
            "calculation_entry": "calculate_corrected" if sid in changed else old["effective_component_entry"],
            "native_calculation_file": str(source.relative_to(PROJECT)),
            "native_prior_acceptance": old["controller_REAL_acceptance"],
        }


def summary(records):
    family = Counter(row["family"] for row in records.values())
    routes = Counter(row["route"] for row in records.values())
    return {"source_ids": len(records), "components": sum(len(row["components"]) for row in records.values()),
            "families": dict(sorted(family.items())), "routes": dict(routes), "formal_compute": "PAUSED"}


def write_table(path, records):
    fields = ("source_id", "family", "route", "components", "current_version", "prior_version",
              "calculation_file", "calculation_entry", "definition_file", "source_authority")
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        for row in records.values():
            writer.writerow([" | ".join(row[key]) if key == "components" else row[key] for key in fields])
