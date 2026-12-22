"""Resolve OTHER39 input plans and scoped reuse evidence without opening values."""
from argparse import ArgumentParser
import json
from pathlib import Path

from inventory import CTL, NUM, STAGE, doc, metadata, read_ref, require, setup_axes

FAMILY = "OTHER39"


def inspect():
    controls, rows, _, fiscal, _, daily, evidence = setup_axes()
    fixed_ref, fixed = doc(CTL / "统一REAL已验八类当前产物索引_v1.json")
    require(fixed["accepted_sources"] == 527 and fixed["effects"] is False, "fixed_real_acceptance")
    source_detail = {r["source_id"]: r for r in read_ref(controls["other_schedule"])["sources"]}
    roles_manifest, records = doc(NUM / "B_剩余39指标输出角色与全历史接口盘点_v144/delivery_manifest.json")
    require(records["status"] == "B144_READ_ONLY_39_SCOPE_FROZEN", "other39_role_scope")
    role_records = read_ref(records["members"]["sources39.json"])["records"]
    role_by_source = {r["source_id"]: r for r in role_records}
    require(len(role_by_source) == len(role_records) == 39 and set(role_by_source) == set(source_detail),
            "other39_role_source_set")
    cross_sectional = sorted(r["source_id"] for r in role_records
                             if r["indicator_type"] == "日频横截面与时序混合")
    single_security = sorted(r["source_id"] for r in role_records
                             if r["indicator_type"] == "日频单证券时序或价量变换")
    require(len(cross_sectional) == 26 and len(single_security) == 6 and
            set(cross_sectional + single_security) ==
            {r["source_id"] for r in role_records if r["formal_calc_grid"] == "DAILY_SESSION"},
            "daily_dependency_class_scope")
    accepted = {}
    for family in ("DYNAMIC34", "AGEFAM2", "HISTORY2", "BETA1"):
        details = fixed["families"][family]
        expected = {r["source_id"] for r in rows.values() if r["native_family"] == family}
        require(set(details["sources"]) == expected and details["source_count"] == len(expected),
                "fixed_other_source_set")
        accepted[family] = {"source_ids": sorted(expected), "fixed_rows": details["rows"],
                            "receipt": details["acceptance"],
                            "runners": {s: source_detail[s]["fixed_real_entry"]["entry"]
                                        for s in sorted(expected)}}
    quote = metadata(NUM / "D_剩余39共享输入适配_v67/market_prepare.py")[0]
    inputs = metadata(NUM / "D_剩余39共享输入适配_v67/supply.py")[0]
    history = metadata(NUM / "D_History2条件参考与通知时点修复_v87/delivery_manifest.json")[0]
    return dict(stage=STAGE, family=FAMILY, efficacy_authorized=False, sources=len(source_detail),
                fixed_real=dict(acceptance=fixed_ref, scope="202012", families=accepted),
                components={"daily":32, "monthly":7, "per_definition":1},
                daily=dict(sessions=4024, keys=daily["exact_expected_keys"]["remaining_32_daily"],
                           qualifier=controls["daily_qualification"], role_manifest=roles_manifest,
                           ranking_reference_sources=cross_sectional,
                           single_security_sources=single_security),
                monthly=dict(periods=len(fiscal), keys=7*sum(v["eligible_natives"] for v in fiscal.values())),
                input_adapters=dict(quote_prepare=quote, supplied_context=inputs, history=history),
                input_budgets={k:evidence[k] for k in ("stage1","stage2","stage3")},
                accepted_input_or_pilot=evidence["actual_pilot_receipts"],
                status="FULL_HISTORY_BLOCKED_ON_EXACT_REFERENCE_SUPPLY_AND_BATCH_COMPARATORS",
                gaps=daily["separately_prepare"], numeric_body_opens=0, effects=False)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.parse_args()
    print(json.dumps(inspect(), ensure_ascii=False))
