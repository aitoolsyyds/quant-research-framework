"""Build the calculation inventory from the frozen source and qualification axes."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
PIPELINE = HERE.parent
BOARD = PIPELINE.parent
ROOT = BOARD.parent
NUM = BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL = BOARD / "中控/新中控接手_2026-12-01"
PYTHON = ROOT / ".venv-qlib/bin/python"
STAGE = "calculation_correctness_only"
YEARS = range(2010, 2026)
PERIODS = [f"{year}{month:02}" for year in YEARS for month in range(1, 13)]
RUNS = HERE / "runs"
ADOPTION = HERE / "adoption_candidate.json"
MONTH_RUNNER = NUM / "A_MONTH61通用富缓存与空历史修复_v92"
MONTH_WAVE = NUM / "A_MONTH61后续波次通用运行与03_04准备_v104"
FISCAL = NUM / "D_财报通用二月批次配置工厂_v117"

COUNTS = {"PRICE265": 265, "MONTH56": 56, "REFERENCE5": 5, "FISCAL162": 162,
          "DYNAMIC34": 34, "AGEFAM2": 2, "HISTORY2": 2, "BETA1": 1}
LIMITS = {
    "production_slots": 1, "comparison_slots": 1,
    "memory_budget_bytes": 9 * 2**30, "min_free_disk_bytes": 8 * 2**30,
    "classes": {
        "fiscal": {"lane": "production", "rss_bytes": 4 * 2**30, "threads": 2,
                   "output_bytes": 256 * 2**20},
        "month": {"lane": "production", "rss_bytes": 2 * 2**30, "threads": 2,
                  "output_bytes": 64 * 2**20},
        "comparison": {"lane": "comparison", "rss_bytes": 2 * 2**30,
                       "threads": 2, "output_bytes": 16 * 2**20},
    },
}

def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def metadata(path, expected=None):
    path = Path(path)
    require(path.is_absolute() and path.resolve() == path, ("noncanonical_path", path))
    require(not any(part.startswith("dependency_windows") for part in path.parts) and path.suffix in {".json", ".py", ".md"},
            ("metadata_only", path))
    with path.open("rb") as handle:
        raw = handle.read(8 * 2**20 + 1)
    require(len(raw) <= 8 * 2**20, ("metadata_size_cap", path))
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha(raw)}
    if expected is not None:
        require(expected in (ref, ref["sha256"]), ("pin_changed", path))
    return ref, raw


def doc(path, expected=None):
    ref, raw = metadata(path, expected)
    return ref, json.loads(raw)


def read_ref(ref):
    return doc(ref["path"], ref)[1]


def payload_pin(ref, root):
    path = Path(ref["path"])
    require(path.is_relative_to(root) and path.resolve() == path, ("payload_path", path))
    stat = path.stat()
    require(path.is_file() and stat.st_size == ref["bytes"], ("payload_size_drift", path))
    return {**ref, "mtime_ns": stat.st_mtime_ns, "inode": stat.st_ino}


def write_json(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        handle.write("\n")


def setup_axes():
    controls = {}
    def get(name, path, pin=None):
        controls[name], content = doc(path, pin)
        return content

    contract = get("implementation_contract", PIPELINE / "IMPLEMENTATION_CONTRACT.json")
    require(contract["revision"] == 2 and contract["stage"] == STAGE and
            contract["efficacy_authorized"] is False, "implementation_scope")
    scope_path = (PIPELINE / contract["scope"]["reuse_scope_file"]).resolve()
    scope = get("scope", scope_path)
    require(scope["study_output_period"] == ["2010-01-01", "2025-12-31"]
            and scope["native_definitions"] == 527 and scope["denominator"] == 533
            and scope["raw_output_only"] is True, "formal_scope")
    sources = get("sources", NUM / "B_正式范围八类最小适配审计_v47/source_index527.json")
    catalog = get("native_catalog", NUM / "D_REAL统一计算入口_v46/catalog.json")["records"]
    schedule = get("other_schedule", NUM / "D_其余39来源全期供给盘点_v130/source_schedule.json")
    other = {r["source_id"]: r["formal_output_grid"] for r in schedule["sources"]}
    require(len(other) == len(schedule["sources"]) == 39, "other_source_duplicates")
    rows = {}
    for original in sources["rows"]:
        sid, native = original["source_id"], original["family"]
        require(sid not in rows and native in COUNTS, ("source_duplicate_or_family", sid))
        family = {"MONTH56": "MONTH61", "REFERENCE5": "MONTH61",
                  "DYNAMIC34": "OTHER39", "AGEFAM2": "OTHER39",
                  "HISTORY2": "OTHER39", "BETA1": "OTHER39"}.get(native, native)
        item = catalog[sid]
        components = item["components"]
        require(item["source_id"] == sid and item["batch_id"] == native and components
                and len(components) == len(set(components)), ("catalog_source_components", sid))
        rows[sid] = {"source_id": sid, "family": family, "native_family": native,
                     "components": components,
                     "grid": other[sid] if family == "OTHER39" else
                             "DAILY" if family == "PRICE265" else "MONTHLY"}
    require(set(rows) == set(catalog), "catalog_exact_source_set")
    component_counts = Counter()
    for row in rows.values():
        component_counts[row["family"]] += len(row["components"])
    require(component_counts == {"PRICE265":316,"MONTH61":61,"FISCAL162":162,"OTHER39":39}
            and all(len(r["components"]) == 1 for r in rows.values() if r["family"] != "PRICE265"),
            "catalog_component_counts")
    require(Counter(x["native_family"] for x in rows.values()) == COUNTS, "source_counts")
    require(set(other) == {s for s, r in rows.items() if r["family"] == "OTHER39"}, "other_exact_set")
    require(Counter(x["grid"] for x in rows.values()) == {"DAILY": 297, "MONTHLY": 230}, "grid_count")
    skip = sources["skip6"]
    require(len(set(skip)) == len(skip) == 6 and not set(skip).intersection(rows), "skip_set")
    fiscal = get("fiscal_schedule", NUM / "D_财报162全历史计算与存储排程准备_v104/monthly_schedule.json")
    fiscal = {r["period"]: r for r in fiscal["months"]}
    require(sorted(fiscal) == PERIODS and sum(r["total_keys"] for r in fiscal.values()) == 79327674
            and all(r["total_keys"] == r["eligible_natives"] * 162 for r in fiscal.values()), "fiscal_grid")
    c79_root = NUM / "C_正式MONTH61资格批次轴_v79"
    c79 = get("c79", c79_root / "delivery_manifest.json",
              "7368e59f9cb616800d51b472b92df0f9ed08526686064d7dcec1567d65d2c82e")
    c79_ref = next(p for p in c79["files"] if p["relative_path"] == "batch_summaries_1024.json")
    month_raw = get("month_axis", c79_root / "batch_summaries_1024.json", c79_ref["sha256"])
    month = {(r["bucket"], int(r["year"])): r for r in month_raw}
    require(set(month) == {(b, y) for b in range(64) for y in YEARS}
            and len(month_raw) == 1024 and sum(r["output_rows"] for r in month.values()) == 29870297,
            "month_grid")
    a97 = get("month_prepared_bounds", NUM / "A_MONTH61余62桶正式排程_v97/month61_remaining_schedule.json",
              "d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3")
    require(set(a97["source_ids"]) == {s for s, r in rows.items() if r["family"] == "MONTH61"},
            "month_source_identity")
    rest = get("other_readset", NUM / "D_其余39来源全期供给盘点_v130/READSET_AND_BUDGET.json")
    daily = get("other_daily", NUM / "D_其余39来源日资格采用补充_v131/D130_DAILY_SCOPE_ADDENDUM.json")
    c136 = daily["adopted_root_c136_index"]
    if isinstance(c136, dict):
        get("daily_qualification", Path(c136["path"]), c136)
    else:
        get("daily_qualification", CTL / "C136全日资格4024日采用索引_v1.json")
    require(sum(r["sessions"] for r in daily["year_controls"].values()) == 4024 and
            sum(r["required_32_daily_keys"] for r in daily["year_controls"].values()) == 328441440
            and daily["exact_expected_keys"]["remaining_7_monthly"] == 3427739, "other_axes")
    return controls, rows, skip, fiscal, month, daily, rest


def fiscal_history(fiscal):
    """Find only controller-supported months. A result marker alone has no effect."""
    accepted = {"201001": CTL / "D110财报162首201001完整池中控限定验收_v1.json"}
    candidates = [CTL / "D115财报201002与201003整批中控限定验收_v1.json",
                  *sorted(CTL.glob("D117财报*整批中控限定验收_v1.json"))]
    for path in candidates:
        _, found = doc(path)
        periods = found.get("periods") or re.findall(r"20[0-9]{4}", path.name)
        require(len(periods) == 2 and all(p in fiscal for p in periods)
                and found["keys"] == sum(fiscal[p]["total_keys"] for p in periods)
                and found.get("effects") is False and found["status"].startswith("ACCEPTED"),
                ("invalid_historic_fiscal_receipt", path))
        for p in periods:
            require(p not in accepted, ("overlapping_fiscal_receipts", p))
            accepted[p] = path
    for p in ("201102", "201103"):
        if p in accepted:
            continue
        paths = sorted(CTL.glob(f"D117财报{p}完整月池中控限定验收_v1.json"))
        if paths:
            ref, evidence = doc(paths[0])
        else:
            ref, evidence = doc(CTL / f"D117财报{p}完整池独立算术与时序中控结果_v1.json")
        if (evidence["keys"] == fiscal[p]["total_keys"] and evidence["effects"] is False and
            evidence["status"].startswith(("ACCEPTED_COMPLETE_MONTH", "PASS_FULL_MONTH_KEYS"))
            and evidence["difference_count"] == 0):
            accepted[p] = Path(ref["path"])
    receipts = {}
    for num in (95, 98, 101, 103, 105):
        pattern = f"D{num}财报*完整月池*中控限定验收_v*.json"
        candidates = sorted(CTL.glob(pattern))
        if candidates:
            receipts[num] = doc(candidates[-1])[0]
    return accepted, receipts


def make_inventory():
    controls, rows, skip, fiscal, monthly, daily, other = setup_axes()
    accepted, pilot = fiscal_history(fiscal)
    work = []
    for (b, y), r in sorted(monthly.items()):
        work.append(dict(id=f"month61.{b:02}.{y}", family="MONTH61", bucket=b, year=y,
                         keys=r["output_rows"], key_sha256=r["canonical_key_sha256"],
                         status="awaiting_independent_validation_binding"))
    remaining = [p for p in PERIODS if p not in accepted and p != "202012"]
    for pos in range(0, len(remaining), 2):
        group = remaining[pos:pos+2]
        work.append(dict(id="fiscal162." + ".".join(group), family="FISCAL162", periods=group,
                         keys=sum(fiscal[p]["total_keys"] for p in group),
                         status="registered_candidate" if len(group) == 2 else "single_month_runner_needed"))
    for p, receipt in sorted(accepted.items()):
        work.append(dict(id=f"fiscal162.reuse.{p}", family="FISCAL162", periods=[p],
                         keys=fiscal[p]["total_keys"], status="adopted_readback_candidate",
                         evidence=doc(receipt)[0]))
    work.append(dict(id="fiscal162.reuse.202012", family="FISCAL162", periods=["202012"],
                     keys=fiscal["202012"]["total_keys"], status="accepted_scope_existing",
                     evidence=list(pilot.values()), reuse_requires="full five-group manifest and version check"))
    gaps = {
        "DYNAMIC32": "Historical ranking nodes and full reference histories, per-node cutoff and calculator batch binding.",
        "DYNAMIC2": "Per-endpoint monthly reference pool and native count supply.",
        "AGEFAM2": "Per-endpoint native observation coverage and clock/locator supply.",
        "HISTORY2": "All history cohorts and fiscal cutoff coverage with strict and conditional versions kept separate.",
        "BETA1": "Full provider-native market reference, off-canonical coverage, and 202012/202101 seam.",
    }
    for y in YEARS:
        work.append(dict(id=f"other39.dynamic32.{y}", family="OTHER39", lane="DYNAMIC32",
                         year=y, keys=daily["year_controls"][str(y)]["required_32_daily_keys"],
                         status="blocked_full_scope_supply", reason=gaps["DYNAMIC32"]))
    for p in PERIODS:
        for lane, n in (("DYNAMIC2", 2), ("AGEFAM2", 2), ("HISTORY2", 2), ("BETA1", 1)):
            work.append(dict(id=f"other39.{lane.lower()}.{p}", family="OTHER39", lane=lane,
                             periods=[p], keys=fiscal[p]["eligible_natives"] * n,
                             status="blocked_full_scope_supply", reason=gaps[lane]))
    for y in YEARS:
        work.append(dict(id=f"price265.{y}", family="PRICE265", year=y,
                         source_endpoint_pairs=daily["year_controls"][str(y)]["counts"]["ELIGIBLE"] * 265,
                         keys=daily["year_controls"][str(y)]["counts"]["ELIGIBLE"] * 316,
                         status="technical_adapter_owned"))
    require(len(set(r["id"] for r in work)) == len(work), "work_identity_collision")
    totals = Counter()
    for r in work:
        totals[r["family"]] += r["keys"]
    require(totals == {"MONTH61": 29870297, "FISCAL162": 79327674, "OTHER39": 331869179,
                       "PRICE265": 3243359220}, ("work_count", totals))
    return dict(schema_version=1, stage=STAGE, efficacy_authorized=False, dry_run=True,
                sources=list(rows.values()), skip6=skip, controls=controls, work=work,
                component_output_keys=dict(totals),
                source_endpoint_pairs={**dict(totals), "PRICE265": sum(r["source_endpoint_pairs"] for r in work if r["family"] == "PRICE265")},
                component_counts=dict(Counter(x["family"] for x in rows.values() for _ in x["components"])),
                other_existing=other["actual_pilot_receipts"],
                existing_receipts_are_limited=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    require(args.out.resolve().parent == HERE, "inventory_owned_output")
    write_json(args.out, make_inventory())


if __name__ == "__main__":
    main()
