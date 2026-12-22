"""Join the daily technical acceptance evidence without recomputing accepted values."""

from collections import Counter
import json

from audit_first_fiscal_reuse import ROOT, hash_file
from candle_full_dispatch import atomic_json
from price74_prefix_cohort import SCOPE


def attach(path):
    return {"path": str(path.relative_to(ROOT)), "sha256": hash_file(path)}


def read(path):
    return json.loads(path.read_bytes())


def main():
    handoff = ROOT / "handoff"
    scope = read(SCOPE)
    reports, seen = [], set()

    def record(path, ids, components, states, **extra):
        assert not (seen & ids)
        seen.update(ids)
        assert sum(states.values()) == components * 502000
        reports.append({**attach(path), "sources": sorted(ids), "components": components,
                        "states": dict(states), **extra})

    for name, pinned in scope["existing_reports"].items():
        path = handoff / name
        assert hash_file(path) == pinned["sha256"]
        baseline = read(path)["totals"]
        assert baseline["keys"] == baseline["finite"] + baseline["unavailable"]
        states = Counter(FINITE=baseline["finite"], SOURCE_NULL=baseline["unavailable"])
        evidence = {}
        if name.startswith("固定起算三项"):
            overlay_path = ROOT / "runs/price3-first-valid-segment-backfill-v1/receipt.json"
            overlay = read(overlay_path)
            raw = overlay_path.with_name("overlay.csv.gz")
            assert overlay["overlay_sha256"] == hash_file(raw) and not overlay["baseline_overwritten"]
            assert set(overlay["baseline"]) == set(overlay["overlay"]) == set(pinned["sources"])
            assert sum(row["old_finite"] for row in overlay["baseline"].values()) == states["FINITE"]
            for sid, row in overlay["overlay"].items():
                assert sum(row.values()) == overlay["baseline"][sid]["old_null"]
                states["FINITE"] += row["FINITE"]
                states["SOURCE_NULL"] -= row["FINITE"]
            evidence["add_only_overlay"] = [attach(overlay_path), attach(raw)]
        record(path, set(pinned["sources"]), pinned["components"], states, **evidence)

    suffix = "Section对账.json"
    new = [
        ("61项蜡烛图Section明细对账.json", 61, 61),
        ("日频修订六项" + suffix, 6, 6),
        ("日频43项表达式" + suffix, 43, 43),
        ("日频35项技术窗口" + suffix, 35, 44),
        ("日频74项递归" + suffix, 74, 104),
    ]
    for name, expected_sources, components in new:
        path = handoff / name
        item = read(path)
        ids = set(item["by_source"])
        assert len(ids) == expected_sources and item["target_keys"] == components * 502000
        assert item["actual_historical_publication_verified"] is False
        states = Counter(item["states"])
        unread = item["target_keys"] - states.total()
        assert unread >= 0
        if unread:
            assert name.startswith("日频74项") and unread == sum(item["uncommitted_shards"].values())
            states["UNCOMMITTED"] += unread
        if name.startswith("61项"):
            assert ids == set(scope["candle_sources"])
        else:
            assert ids <= scope["sources"].keys()
        record(path, ids, components, states)

    assert len(seen) == 265 and set(scope["sources"]) <= seen and sum(x["components"] for x in reports) == 316
    states = Counter()
    for row in reports:
        states.update(row["states"])
    assert states.total() == 158_632_000
    if not states["UNCOMMITTED"]:
        from audit_price74_prefix_gaps import main as audit_recursive_gaps
        from audit_price74_zigzag_rounding import main as audit_zigzag_boundaries
        from audit_price74_sar_reversals import main as audit_sar_reversals
        audit_recursive_gaps()
        audit_zigzag_boundaries()
        audit_sar_reversals()
    venue_path = ROOT / "runs/price3-missing-session-audit-v1/receipt.json"
    diagnostics = [
        attach(handoff / name)
        for name in ("日频递归固定起算日缺失来源对账.json", "日频CCI差异数值复核.json",
                     "日频递归KVO价格和比较差异诊断.json", "日频递归证书待核原因对账.json",
                     "日频递归AD和ADOSC差异复核.json", "日频递归MCGD有限值保护补证.json",
                     "日频Sortino无下行方差复核.json", "日频递归起算后行情缺口对账.json",
                     "日频递归ZIGZAG趋势边界复核.json", "日频递归SAR与扩展SAR转向复核.json")
        if (handoff / name).is_file()
    ]
    result = {"indicators": len(seen), "components": 316, "target_keys": states.total(),
              "arithmetic_and_source_states_before_venue_review": states,
              "arithmetic_or_source_rows_all_accounted": not states["UNCOMMITTED"],
              "existing_venue_review": {**attach(venue_path), "known_previously_finite_keys": read(venue_path)["venue_flags"]["finite"]},
              "later_venue_and_publication_review_open": True,
              "pending_diagnostic_evidence": diagnostics,
              "stc_exact_implementation_evidence": attach(handoff / "日频STC同分母精确计算复核.json"),
              "roster_basis": scope["roster_basis"], "reports": reports}
    out = handoff / "日频技术265项Section总对账.json"
    atomic_json(out, result)
    assert read(out) == result
    print({k: result[k] for k in ("indicators", "components", "target_keys", "arithmetic_or_source_rows_all_accounted")})
    return int(bool(states["UNCOMMITTED"]))


if __name__ == "__main__":
    raise SystemExit(main())
