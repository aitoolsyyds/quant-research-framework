"""Pin the exact 158 daily technical indicators that follow the candle cohort."""

from collections import Counter
from datetime import date
import json

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.catalog import registry
from candle53_cohort import daily_price_roster
from candle_full_dispatch import atomic_json
from quant_pilot.pilot_inputs import calendar, delivery_index, store_manifest
from quant_pilot.price265_workspace import STC_SEED, WorkspaceRuntime


PRIOR_REPORTS = (
    "四项日频400股诊断总对账.json", "第二组日频400股诊断总对账.json",
    "第三组日频400股诊断总对账.json", "第四组日频400股诊断总对账.json",
    "第五组日频400股诊断总对账.json", "固定起算三项日频400股诊断总对账.json",
)


def main():
    handoff = ROOT / "handoff"
    rt = WorkspaceRuntime()
    prices = {sid: spec for sid, spec in registry() if spec["family"] == "PRICE265"}
    candles = {sid for sid in prices if rt.plan["records"][sid]["group"] == "S02"}
    cal = calendar()
    ready = delivery_index(sorted(cal), cal)
    months = {}
    for year in range(2021, 2026):
        for month in range(1, 13):
            period = f"{year}{month:02d}"
            ids, digest, prior, published = daily_price_roster(period)
            days = sorted(day for day in cal if day.year == year and day.month == month)
            assert len(ids) == len(set(ids)) == 400 and published <= ready[days[0]]
            months[period] = {"roster_period": prior, "roster_sha256": digest,
                              "first_session": days[0].isoformat(), "last_session": days[-1].isoformat(),
                              "sessions": len(days), "securities": len(ids)}
    sessions = sum(m["sessions"] for m in months.values())
    assert sessions == 1255
    keys_per_component = sessions * 400

    existing, prior_reports = set(), {}
    for name in PRIOR_REPORTS:
        path = handoff / name
        old = json.loads(path.read_bytes())
        source_ids = set(old["sources"])
        assert len(source_ids) == len(old["sources"]) and source_ids <= prices.keys()
        assert existing.isdisjoint(source_ids)
        month_axis = old["months"]
        if isinstance(month_axis, dict):
            assert {p.replace("-", "") for p in month_axis} == months.keys()
        else:
            assert month_axis == len(months)
        ncomponents = sum(len(prices[sid]["components"]) for sid in source_ids)
        assert old["totals"]["keys"] == ncomponents * keys_per_component
        existing.update(source_ids)
        prior_reports[name] = {"sha256": hash_file(path), "sources": sorted(source_ids), "components": ncomponents}

    sources = {}
    for sid in sorted(prices.keys() - existing - candles):
        spec = prices[sid]
        group = rt.plan["records"][sid]["group"]
        route = {"group": group, "definition_version": spec["current_version"], "route": spec["route"],
                 "components": spec["components"], "required_roles": spec["required_roles"],
                 "definition_evidence": spec["definition_file"], "definition_sha256": spec["authority_sha256"],
                 "calculation_entry": spec["calculation_entry"], "calculation_file": spec["calculation_file"]}
        if group == "S03":
            rec = rt.rb["records"][sid]
            seed = STC_SEED if sid == "TALIB::STC" else date.fromisoformat(rec["accepted_route"]["registered_seed_start"])
            assert seed in cal and seed.year < 2021
            assert rec["seed_policy"] == "DECLARED_CONTEXT_SEED_NO_RESET"
            assert set(rec["outputs"]) == set(spec["components"])
            route.update(required_input_fields=rec["fields"], registered_seed=seed.isoformat(),
                         minimum_prefix_bars=rec["minimum_prefix_bars"], seed_policy=rec["seed_policy"],
                         unavailable_seed_action="HOLD_EXACT_KEY_WITHOUT_SUBSTITUTING_FIRST_LOADED_BAR")
        else:
            assert group == "S01"
            finite = rt.f.ROUTES[sid]
            route["workspace_frozen_route"] = finite["route_id"]
            route["kernel_kind"] = finite["kind"]
            if spec["route"] == "CURRENT_CORRECTION":
                route["required_execution_path"] = "CURRENT_CORRECTION_ENTRY_POINT"
        sources[sid] = route

    groups = Counter(r["group"] for r in sources.values())
    outputs = Counter()
    for report in sources.values():
        outputs[report["group"]] += len(report["components"])
    assert groups == {"S01": 84, "S03": 74} and outputs == {"S01": 93, "S03": 104}
    assert len(prices) == 265 and len(existing) == 46 and len(candles) == 61
    assert existing.isdisjoint(candles) and set(sources) | existing | candles == prices.keys()
    assert sum(v["components"] for v in prior_reports.values()) == 58
    result = {"status": "SCOPE_PINNED_PENDING_CANDLE_SECTION_CLOSEOUT", "frequency": "DAILY",
              "roster_basis": "PREVIOUS_MONTH_KNOWN_TARGET_POOL", "snapshot_id": store_manifest()["snapshot_id"],
              "months": months, "existing_reports": prior_reports, "candle_sources": sorted(candles),
              "indicator_counts": dict(groups), "component_counts": dict(outputs),
              "finite_kernel_counts": dict(Counter(r["kernel_kind"] for r in sources.values()
                                                   if r["group"] == "S01")),
              "target_keys": keys_per_component * outputs.total(), "sources": sources}
    out = handoff / "余下158项日频范围与种子.json"
    atomic_json(out, result)
    assert json.loads(out.read_bytes()) == result
    print(json.dumps({"groups": groups, "outputs": outputs, "target_keys": result["target_keys"]}), flush=True)


if __name__ == "__main__":
    main()
