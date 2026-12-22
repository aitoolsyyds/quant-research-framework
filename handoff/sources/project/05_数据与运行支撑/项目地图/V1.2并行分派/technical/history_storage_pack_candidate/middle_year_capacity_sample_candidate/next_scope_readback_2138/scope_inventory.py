"""Read registered technical owner paths and known receipt metadata."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re


def metadata(path):
    data = path.read_bytes()
    return json.loads(data), {"path": str(path), "sha256": sha256(data).hexdigest()}


root = Path.cwd()
years = set(range(2014, 2024))
midyear = re.compile(r"(?<!\d)(?:201[4-9]|202[0-3])(?!\d)")
goal = root / "因子研究与量化选股/Goal接手推进_2026-12-03"
techmap = root / "05_数据与运行支撑/项目地图/V1.2并行分派/technical"
audit = root / "因子研究与量化选股/V1.2全量验收"
progress = root / "因子研究与量化选股/技术265进度统计/技术265进度_当前.json"
marker = re.compile(r"^(?:READY|COMMIT|CHECK_\d+|check\.exit|FINAL_READBACK|NATIVE_TERMINAL_READBACK)\.json$")
plans = {}
for name in ("technical_generic_scope_execution_v1", "technical_generic_scope_execution_v2",
             "technical_bucket08_scope_binding_v1", "technical_bucket27_30_oldyear_execution_v1",
             "technical_bucket44_remaining_years_v1"):
    folder = goal / name
    if (folder / "PLAN.json").is_file():
        plan, receipt = metadata(folder / "PLAN.json")
        paths = [Path(row["write_path"]) for row in plan["scopes"] if int(row["year"]) in years]
    else:
        receipt = None
        paths = [folder / str(year) for year in sorted(years)]
    present = [path for path in paths if path.is_dir()]
    run_dirs = sorted(str(run) for path in present for run in path.rglob("runs") if run.is_dir())
    plans[name] = {"plan": receipt, "middle_owner_paths": len(paths),
                   "present_owner_paths": [str(path) for path in present], "runs_dirs": run_dirs}

scan_roots = [p for p in goal.iterdir() if p.is_dir() and p.name.startswith(("technical", "tech265"))]
scan_roots += [p for p in audit.iterdir() if p.is_dir() and p.name.startswith(("technical", "tech265"))]
scan_roots.append(techmap)
found = {"nonprivate": [], "private_or_fixture": []}
for parent in sorted(scan_roots):
    for path in parent.rglob("*.json"):
        relative = path.relative_to(parent.parent)
        if not marker.fullmatch(path.name) or not midyear.search(str(relative)):
            continue
        test = re.search(r"private|fixture|synthetic|rehears|sandbox|pytest", str(relative), re.I)
        found["private_or_fixture" if test else "nonprivate"].append(str(path))

expected = {}
for year in range(2014, 2019):
    data, result = metadata(goal / f"technical_generic_expected_eight_queue_v1/RESULT_{year}.json")
    exit_data, receipt = metadata(goal / f"technical_generic_scope_execution_v2/scopes/bucket_02/{year}/native/scope/expected.exit.json")
    expected[year] = {"result": result, "exit_receipt": receipt, "pid": exit_data["pid"],
                      "exit": exit_data["native_exit"], "fixed_samples": data["samples"],
                      "bucket_structural_plan_keys": data["keys"], "production_calls": data["production_calls"]}
progress_data, progress_ref = metadata(progress)
years_done = Counter(int(row["year"]) for row in progress_data["computed_rows"])
print(json.dumps({
    "observed_utc": datetime.now(timezone.utc).isoformat(),
    "progress": progress_ref, "computed_by_year": dict(sorted(years_done.items())),
    "midyear_computed_rows": sum(years_done[year] for year in years),
    "owner_plan_roots": plans, "metadata_scan_root_count": len(scan_roots),
    "metadata_scan_patterns": ["Goal technical*/tech265*", "V1.2全量验收 technical*/tech265*", "V1.2并行分派/technical"],
    "potential_receipt_paths": {kind: sorted(paths) for kind, paths in found.items()},
    "retained_original_bucket02_expected": expected,
    "market_payload_opened": 0, "production_started": False,
}, ensure_ascii=False, indent=2))
