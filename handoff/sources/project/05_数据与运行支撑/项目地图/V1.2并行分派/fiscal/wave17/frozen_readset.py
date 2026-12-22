"""Match the two frozen months to D104 and C110 without decoding oracle values."""
from hashlib import sha256
import json

import run_pair as r


def main():
    a=r.A
    saved=a.read(r.STAGING)
    refs=saved["metadata_inputs"]
    schedule=a.read(a.checked(refs["schedule"]))
    samples=a.read(a.checked(refs["sample_schedule"]))
    assert schedule["status"]=="D104_PLANNED_ONLY" and (schedule["month_count"],schedule["keys"])==(192,79_327_674)
    assert samples["source_count"]==len(set(samples["source_ids"]))==162
    assert samples["key_schema"]==["security_id","source_id","period_id","component_id"]
    d104={m["period"]:m for m in schedule["months"]}
    c110={m["period"]:m for m in samples["months"]}
    result={}
    for month in r.PERIODS:
        prepared=saved["expected"][month]
        b_ready=a.checked(prepared["ready"])
        assert b_ready.name==f"expected_{month[:4]}.json"
        release=a.read(b_ready)
        assert release["status"]=="INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and release["effects"] is False
        oracle=release["months"][month]
        plan,sample=d104[month],c110[month]
        assert plan["decision_at"]==sample["score"]==oracle["decision_at"]==saved["calendar"][month]["decision_at"]
        assert plan["total_keys"]==sum(plan["keys_by_group"].values())==sample["full_scope_keys"]==saved["calendar"][month]["keys"]
        assert sample["full_eligible_natives"]==plan["eligible_natives"] and plan["eligible_natives"]*162==plan["total_keys"]
        assert len(set(sample["sample_native_ids"]))==oracle["native_count"]==18
        assert sample["sample_keys"]==oracle["keys"]==prepared["frozen_sample_count"]==2916
        assert sum(oracle["states"].values())==2916 and oracle["source_count"]==162
        fixed=sorted((f"SHARADAR:{native}",source,month,"raw_exact")
                     for native in sample["sample_native_ids"] for source in samples["source_ids"])
        tab=sha256("".join("\t".join(key)+"\n" for key in fixed).encode()).hexdigest()
        stable=sha256(json.dumps(fixed,separators=(",",":")).encode()).hexdigest()
        assert len(set(fixed))==2916 and tab==sample["key_sha256"]==oracle["c110_tab_key_sha256"]
        assert stable==prepared["frozen_key_sha256"]==oracle["expected_key_sha256"]
        assert oracle["expected_rows"]==prepared["expected_rows"]
        assert a.checked(oracle["expected_rows"]).suffix==".gz"
        result[month]={"calendar":{"source_observation_day":plan["source_observation_day"],
            "next_session_date":plan["next_session_date"],"signal_cutoff_utc":plan["decision_at"]},
            "planned_keys":plan["total_keys"],"eligible_natives":plan["eligible_natives"],
            "uncertain_included":plan["included_transition_uncertain"],"unknown_excluded":plan["unknown_outside_required_axis"],
            "B_keys":len(fixed),"B_predeclared_states":oracle["states"],"B_ready":prepared["ready"],
            "B_expected_body_checksum":oracle["expected_rows"],"B_c110_tab_sha256":tab,"B_original_key_sha256":stable}
    assert sum(m["planned_keys"] for m in result.values())==r.KEYS
    data={"status":"PASS_D104_C110_AND_CROSS_YEAR_ORIGINAL_B_READSET","at":a.now(),"scope":r.SCOPE,
        "staging":a.pin(r.STAGING),"D104":refs["schedule"],"C110":refs["sample_schedule"],"months":result,
        "compute_inputs":saved["planned_io"],"prepared_cache_prior_actual":saved["cache_reuse_witness"],
        "original_producer":saved["producer"],"original_check_adapter":saved["independent_adapter"],
        "original_check_arithmetic":saved["comparator"],"original_policy":saved["policy"],
        "original_raw_bodies_opened":0,"prepared_numeric_bodies_opened":0,"oracle_numeric_bodies_decoded":0,
        "physical_vendor_release_time_verified":False,"production_started":False}
    path=r.HOME/"FROZEN_SCOPE_CHECK.json"
    a.save(path,data)
    print(json.dumps(a.pin(path),ensure_ascii=False))


if __name__=="__main__":
    main()
