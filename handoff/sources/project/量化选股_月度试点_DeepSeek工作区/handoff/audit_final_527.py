"""Close the exact frozen 527-factor scope against the eight Section receipts."""
import gzip
import json
from collections import Counter, defaultdict
from datetime import date

from audit_final_venue import HANDOFF, ROOT, digest, read
from calculation527.catalog import registry
from candle53_cohort import month_roster
from quant_pilot.pilot_inputs import calendar, delivery_index

SECTIONS = {
    "MONTH56": "月频56项",
    "FISCAL162": "财报162项",
    "REFERENCE5": "市场参考5项",
    "PRICE265": "日频技术265项",
    "DYNAMIC34": "动态34项",
    "AGEFAM2": "公司年龄与动量",
    "HISTORY2": "历史研发两项",
    "BETA1": "尾部Beta",
}


def source_states(states):
    return {
        "finite": sum(v for k, v in states.items() if k.casefold() == "finite"),
        "rule_null": sum(v for k, v in states.items() if
                         k.casefold() == "rule_null" or k.startswith("SOURCE_NULL")),
        "held": sum(v for k, v in states.items() if k.startswith("HELD") or k == "pending"),
    }


def evidence(path, expected=None):
    path = ROOT / path
    result = digest(path)
    if expected is not None:
        assert result == expected, path
    return {"path": str(path.relative_to(ROOT)), "sha256": result}


def main():
    index_path = HANDOFF / "527全量组件与复用索引.json"
    index = read(index_path)
    scope_path = HANDOFF / "余下158项日频范围与种子.json"
    scope = read(scope_path)
    months = {f"{year}{month:02d}" for year in range(2021, 2026) for month in range(1, 13)}
    assert scope["months"].keys() == months
    assert {m["securities"] for m in scope["months"].values()} == {400}
    assert sum(m["sessions"] for m in scope["months"].values()) == 1255
    specs = dict(registry())
    exact = {(sid, component): card["current_version"] for sid, card in specs.items()
             for component in card["components"]}
    indexed_rows = index["components_and_reuse_axes"]
    indexed = {(r["source_id"], r["component"]): r["current_version"] for r in indexed_rows}
    assert indexed == exact and len(indexed_rows) == len(exact) == 578 and len(specs) == 527
    assert all(row["family"] == specs[row["source_id"]]["family"] for row in indexed_rows)
    expected_families = {family: {sid for sid, card in specs.items() if card["family"] == family}
                         for family in SECTIONS}
    assert sum(map(len, expected_families.values())) == 527
    paths = {family: HANDOFF / f"{name}Section总对账.json" for family, name in SECTIONS.items()}
    data = {family: read(path) for family, path in paths.items()}
    month, fiscal, reference, price, dynamic, age, history, beta = data.values()
    assert month["all_targets_accounted_for"] and month["total"]["uncommitted"] == 0
    assert set().union(*map(set, month["source_groups"].values())) == expected_families["MONTH56"]
    assert sum(map(len, month["source_groups"].values())) == 56
    assert months == fiscal["periods"].keys() == reference["periods"].keys()
    assert fiscal["all_current_archive_hashes_readback"] and fiscal["uncommitted_periods"] == []
    assert not reference["uncommitted_shards"] and not reference["pending_keys"]
    assert reference["by_source"].keys() == expected_families["REFERENCE5"]
    assert price["arithmetic_or_source_rows_all_accounted"]
    assert set(dynamic["source_ids"]) == expected_families["DYNAMIC34"]
    assert set(age["source_ids"]) == expected_families["AGEFAM2"]
    assert set(history["source_ids"]) == expected_families["HISTORY2"]
    assert {beta["source_id"]} == expected_families["BETA1"]

    pending = Counter()
    for row in month["pending_monthly_returns"] + month["pending_market7"]:
        assert row["source_id"] in expected_families["MONTH56"] and str(row["period"]) in months
        pending[row["source_id"]] += 1

    fiscal_pins = []
    for period, item in sorted(fiscal["periods"].items()):
        audit_path = ROOT / item["audit"]
        audit = read(audit_path)
        assert audit["states"] == item["states"] and audit["period"] == period
        assert sum(audit["states"].values()) == len(expected_families["FISCAL162"]) * 400
        fiscal_pins.append(evidence(audit_path.relative_to(ROOT)))
        fiscal_pins.append(evidence(audit["evidence"], audit["receipt_sha256"]))
        locator = audit_path.with_name("pending.jsonl.gz")
        fiscal_pins.append(evidence(locator.relative_to(ROOT), audit["pending_sha256"]))
        row_keys = set()
        with gzip.open(locator, "rt") as stream:
            for line in stream:
                row = json.loads(line)
                sid, security, component = row["source_id"], row["security_id"], row["component_id"]
                assert row["period"] == period and (sid, component) in exact
                assert sid in expected_families["FISCAL162"] and (sid, security) not in row_keys
                row_keys.add((sid, security))
                pending[sid] += 1
        assert len(row_keys) == audit["states"]["HELD"]

    counted_price = set()
    for group in price["reports"]:
        group_ids = set(group["sources"])
        assert counted_price.isdisjoint(group_ids)
        counted_price.update(group_ids)
        evidence(group["path"], group["sha256"])
        definitions = sum(len(specs[sid]["components"]) for sid in group_ids)
        assert group["components"] == definitions
        assert sum(group["states"].values()) == definitions * 502000
        group_source_states = read(ROOT / group["path"]).get("by_source")
        if group_source_states is None:
            assert source_states(group["states"])["held"] == 0
            continue
        assert group_source_states.keys() == group_ids
        for sid, states in group_source_states.items():
            assert sum(states.values()) == len(specs[sid]["components"]) * 502000, sid
            pending[sid] += source_states(states)["held"]
        assert sum(pending[sid] for sid in group_ids) == source_states(group["states"])["held"]
    assert counted_price == expected_families["PRICE265"]

    d6_ids = {sid for sid in dynamic["source_ids"] if sid.startswith("FORMULAIC101:")
              and sid not in dynamic["cross26"]["definitions"]}
    assert len(d6_ids) == 6 and not source_states(dynamic["daily6"]["states"])["held"]
    cross = dynamic["cross26"]
    assert len(cross["definitions"]) == 26
    assert "native ids" in cross["key_expansion"].lower(), cross["key_expansion"]
    cross_keys = Counter()
    cross_sessions = set()
    cross_locator = cross["artifact"]
    cross_pin = evidence(cross_locator["path"], cross_locator["sha256"])
    with gzip.open(ROOT / cross_pin["path"], "rt") as stream:
        for line in stream:
            row = json.loads(line)
            session = row["period"]
            assert session not in cross_sessions
            cross_sessions.add(session)
            for state, natives in row["natives_by_state"].items():
                assert len(natives) == len(set(natives))
                cross_keys[state] += len(natives)
            assert len(set().union(*map(set, row["natives_by_state"].values()))) == sum(
                map(len, row["natives_by_state"].values())) == 400
    assert len(cross_sessions) == 1255
    assert {state: n * 26 for state, n in cross_keys.items()} == cross["states"]
    for sid in cross["definitions"]:
        pending[sid] += cross_keys["HELD_FULL_REFERENCE"]
    for name, item in dynamic["monthly"].items():
        pending[f"OSAP:2026.10:{name}"] += source_states(item["states"])["held"]
    for name in ("FirmAge", "FirmAgeMom"):
        pending[f"OSAP:2026.10:{name}"] += source_states(age[name]["states"])["held"]
    for sid, states in history["states"].items():
        pending[sid] += source_states(states)["held"]
    pending[beta["source_id"]] += source_states(beta["states"])["held"]

    hold_proofs = [
        ("月频必要收益缺口", [paths["MONTH56"]], "补齐该证券确切收益序列或复核规则明确应留空。"),
        ("财报发布、报表版本和历史窗口", [paths["FISCAL162"]],
         "补齐原始报表可用时点、经冻结公式规定的四季及历年序列、字段定义或来源版本。"),
        ("日频固定起算、数值及输入证据", [paths["PRICE265"], HANDOFF / "日频74项递归Section对账.json"],
         "按具体分片处理上市后起算规则、递归证书、精度分歧和 MCGD 原生源或保护条件。"),
        ("逐日和逐月全市场参考资格", [paths["DYNAMIC34"], paths["AGEFAM2"]],
         "补证完整参考池在每个决策日的股票资格、可用时间、排序字段与市场历史版本。"),
        ("研发与收入增长同钟证据", [paths["HISTORY2"]],
         "取得当前归档钟前的依赖和结果或发布证据，未命中的旧轴另补同钟证券月份。"),
        ("尾部 Beta 目标月样本", [paths["BETA1"]], "补证该证券在目标月有可使用的市场样本。"),
    ]
    for report in price["pending_diagnostic_evidence"]:
        evidence(report["path"], report["sha256"])
    for doc in (cross, age["FirmAgeMom"], history):
        evidence(doc["artifact"]["path"], doc["artifact"]["sha256"])
    evidence(dynamic["monthly_artifact"]["path"], dynamic["monthly_artifact"]["sha256"])

    counts = {
        "MONTH56": source_states(month["total"]),
        "FISCAL162": source_states(fiscal["states"]),
        "REFERENCE5": source_states(reference["states"]),
        "PRICE265": source_states(price["arithmetic_and_source_states_before_venue_review"]),
        "DYNAMIC34": source_states(Counter(dynamic["daily6"]["states"])
                    + Counter(cross["states"])
                    + sum((Counter(x["states"]) for x in dynamic["monthly"].values()), Counter())),
        "AGEFAM2": source_states(Counter(age["FirmAge"]["states"]) + Counter(age["FirmAgeMom"]["states"])),
        "HISTORY2": source_states(sum((Counter(x) for x in history["states"].values()), Counter())),
        "BETA1": source_states(beta["states"]),
    }

    closeout_path = HANDOFF / "日频场所统一对账.json"
    venue = read(closeout_path)
    venue_evidence = evidence(venue["ledger"], venue["ledger_sha256"])
    venue_by_source = Counter()
    venue_n = 0
    disputed = {}
    cal = calendar()
    available = delivery_index(sorted(cal), cal)
    with gzip.open(ROOT / venue["ledger"], "rt") as stream:
        for line in stream:
            row = json.loads(line)
            assert row["modeled_cutoff"] == available[date.fromisoformat(row["period_id"])].isoformat()
            venue_n += 1
            if row["kind"] == "BAR_WITH_WRONG_OR_UNPROVEN_VENUE":
                native = int(row["security_id"].split(":")[1])
                first = row["period_id"][:7].replace("-", "")
                disputed[native] = min(disputed.get(native, first), first)
            if row["after"] == "HELD_NASDAQ_VENUE":
                assert row["before"] == "FINITE"
                venue_by_source[row["source_id"]] += 1
    assert venue_n == venue["keys"] and len(disputed) == 3
    monthly_overlap = []
    for period in sorted(months):
        if period < min(disputed.values()):
            continue
        ids, roster_hash = month_roster(period)
        overlap = sorted(native for native, first in disputed.items() if first <= period and native in ids)
        monthly_overlap.append({"period": period, "roster_sha256": roster_hash, "overlap": overlap})
        assert not overlap
    assert sum(venue["newly_held_finite"].values()) == venue_by_source.total()
    pending.update(venue_by_source)
    for family, adjusted in venue["newly_held_finite"].items():
        assert sum(venue_by_source[sid] for sid in expected_families[family]) == adjusted
        counts[family]["finite"] -= adjusted
        counts[family]["held"] += adjusted
    hold_proofs.append(("日频 Nasdaq 场所及价格资格", [closeout_path],
                        "取得同证券同交易日的有效 Nasdaq 行情证明，或将停牌退市期间状态按冻结规则排除。"))

    per_indicator = []
    for sid, card in sorted(specs.items()):
        family = card["family"]
        scoped_daily = family == "PRICE265" or sid in d6_ids or sid in cross["definitions"]
        keys = len(card["components"]) * (502000 if scoped_daily else 24000)
        per_indicator.append({
            "source_id": sid, "family": family, "version": card["current_version"],
            "components": card["components"], "expected_keys": keys, "held": pending[sid],
            "no_known_key_level_holds": not pending[sid], "actual_publication_verified": False,
        })
    for family, state in counts.items():
        rows = [row for row in per_indicator if row["family"] == family]
        assert sum(row["expected_keys"] for row in rows) == sum(state.values())
        assert sum(row["held"] for row in rows) == state["held"]
        assert all(0 <= row["held"] <= row["expected_keys"] for row in rows)
        state["indicators"], state["components"] = len(rows), sum(len(row["components"]) for row in rows)
    assert {family: state["components"] for family, state in counts.items()} == index["by_family"]

    totals = {key: sum(group[key] for group in counts.values()) for key in
              ("finite", "rule_null", "held", "indicators", "components")}
    totals["expected"] = sum(totals[k] for k in ("finite", "rule_null", "held"))
    assert totals["expected"] == sum(row["expected_keys"] for row in per_indicator) == 180216000
    assert totals["indicators"] == 527 and totals["components"] == 578
    clock_path = HANDOFF / "现有归档行情时钟独立复核.json"
    assert "delivery timestamp model only" in read(clock_path)["rule_presently_proven_for_source"]
    out = {
        "scope": "本机 2021–2025 Nasdaq，每个目标期 400 证券，60 个月及 1,255 个交易日",
        "totals": totals, "unaccounted_keys": 0, "by_section": counts,
        "count_with_key_level_holds": sum(bool(row["held"]) for row in per_indicator),
        "actual_historical_publication_verified": False,
        "clock": {"receipt": evidence(clock_path.relative_to(ROOT)),
                  "scope": "日频使用下一交易日收盘归档钟。动态资格保留其批准的 +1 秒模型决策钟。研发两项的旧时钟超过当前截止，维持待核。财报等真实历史发布时间仍需来源留存证据。"},
        "venue": {"receipt": evidence(closeout_path.relative_to(ROOT)), "ledger": venue_evidence,
                  "newly_held": venue["newly_held_finite"], "current_month_target_overlap": monthly_overlap},
        "sections": {family: evidence(path.relative_to(ROOT)) for family, path in paths.items()},
        "fiscal_pending_and_output_receipt_pins": fiscal_pins,
        "scope_receipts": [evidence(p.relative_to(ROOT)) for p in (index_path, scope_path)],
        "remaining_requirements": [{"issue": name, "evidence": [str(path.relative_to(ROOT)) for path in artifacts],
                                    "follow_up": detail} for name, artifacts, detail in hold_proofs],
        "indicators": per_indicator,
    }
    final = HANDOFF / "527项本机总验收.json"
    temporary = final.with_suffix(".tmp")
    temporary.write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(final)
    assert read(final) == out
    print(json.dumps({"totals": totals, "count_with_key_level_holds": out["count_with_key_level_holds"]},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
