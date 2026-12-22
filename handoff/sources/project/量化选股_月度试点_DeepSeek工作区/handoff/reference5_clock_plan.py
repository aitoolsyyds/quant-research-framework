"""Reconcile eligible completed-period clocks for the five frozen reference factors."""

from datetime import timedelta
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_first_fiscal_reuse import ROOT, calendar, hash_file
from calculation527.catalog import NATIVE, registry
from fiscal_independent_202503 import checked
from quant_pilot.price265_workspace import load_module


def run():
    shared = NATIVE.parent / "C_参考日期RF五项共享上下文_v37"
    binding = json.loads((shared / "dependency_bindings.json").read_text())["completed_period"]
    gate = load_module("_reference5_clock", checked(binding))
    sessions, error = gate.load_sessions()
    assert sessions and error is None
    market = calendar()
    reference_calendar = {str(day): close for day, close in sessions if 2021 <= day.year <= 2025}
    active_calendar = {str(day): bounds[1] for day, bounds in market.items() if "2021" <= str(day) < "2026"}
    assert active_calendar == reference_calendar
    dates = [str(day) for day, _ in sessions]
    gate.load_sessions = lambda path: (sessions, None)
    widths = {"rmax1_21d": 1, "rmax5_21d": 1, "ami_126d": 6,
              "prc_highprc_252d": 12, "rmax5_rvol_21d": 12}
    specs = {sid: item for sid, item in registry() if item["family"] == "REFERENCE5"}
    assert {sid.rsplit(":", 1)[-1] for sid in specs} == widths.keys()
    session_months = [day.year * 12 + day.month - 1 for day, _ in sessions]
    plan = []
    for year in range(2021, 2026):
        for month in range(1, 13):
            end = year * 12 + month - 1
            period = f"{year}{month:02d}"
            folder = ROOT / "runs" / f"pilot6-{period}-delayed-v1"
            roster = json.loads((folder / "receipt.json").read_text())
            assert hash_file(folder / "raw_factors.csv") == roster["values_sha256"]
            periods = {}
            for width in sorted(set(widths.values())):
                selected = [i for i, mn in enumerate(session_months) if end - width < mn <= end]
                assert selected[0] > 0
                assert set(session_months[selected[0]:selected[-1] + 1]) == set(range(end - width + 1, end + 1))
                dependencies = dates[selected[0] - 1:selected[-1] + 1]
                deadline = sessions[selected[-1]][1] + timedelta(hours=4)
                modeled = gate.evaluate_time(dependencies, roster["cutoff"], purpose=gate.PURPOSE)
                intended = gate.evaluate_time(dependencies, deadline.isoformat(), purpose=gate.PURPOSE)
                assert modeled["historical_published_available_at"] is None
                periods[str(width)] = {
                    "first_return_base_session": dependencies[0],
                    "last_session": dependencies[-1],
                    "dependency_sessions": len(dependencies),
                    "required_rf_months": modeled["dependency_months"],
                    "research_use_not_before": modeled["research_use_not_before"],
                    "archive_status": modeled["status"],
                    "original_status": intended["status"],
                }
            plan.append({"period": period, "archive_cutoff": roster["cutoff"],
                         "original_deadline": deadline.isoformat(),
                         "roster_sha256": roster["values_sha256"], "windows": periods})
    archive_allowed = sum(
        row["windows"][str(width)]["archive_status"] == "ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY"
        for row in plan for width in widths.values())
    original_allowed = sum(
        row["windows"][str(width)]["original_status"] == "ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY"
        for row in plan for width in widths.values())
    result = {"source_periods": len(plan) * len(specs), "archive_allowed": archive_allowed,
              "original_allowed": original_allowed, "calendar_sha256": gate.CALENDAR_SHA,
              "clock_gate": binding, "actual_historical_publication_verified": False,
              "source_windows": {sid: {"months": widths[sid.rsplit(":", 1)[-1]],
                                       "version": spec["current_version"]} for sid, spec in specs.items()},
              "periods": plan}
    path = ROOT / "handoff/市场参考五项时点对账.json"
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stage:
        json.dump(result, stage, ensure_ascii=False, indent=2)
        stage.write("\n")
    Path(stage.name).replace(path)
    assert json.loads(path.read_text()) == result
    print(json.dumps({k: result[k] for k in ("source_periods", "archive_allowed", "original_allowed")}))


if __name__ == "__main__":
    run()
