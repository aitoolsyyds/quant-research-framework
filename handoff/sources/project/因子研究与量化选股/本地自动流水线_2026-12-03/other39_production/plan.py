"""Build a metadata-only candidate by narrowing C's existing accepted carrier."""
import argparse
from collections import Counter
import json
from pathlib import Path

from support import (BOARD,C47,CAPS,CARRIER,CTL,HERE,NUM,SOURCES,STAGE,SUPPLY,UNITS,VERSION,
                     document,load,need,pin,save)

B144 = NUM / "B_剩余39指标输出角色与全历史接口盘点_v144"
C125 = NUM / "C_技术265六日两桶校准入口准备_v125"
B46 = NUM / "B_最终计算组合入口候选_v46"
D107 = NUM / "D_财报共享依赖列式存储校准_v107"


def specs():
    b=pin(B144/"delivery_manifest.json")
    doc=document(b)
    roles_ref=doc["members"]["sources39.json"]
    roles=document(roles_ref)["records"]
    r={x["source_id"]:x for x in roles if x["indicator_type"]=="日频单证券时序或价量变换"}
    need(set(r)==set(SOURCES) and len(roles)==39,"exact_residual_source_binding")
    frozen=pin(C47.parent/"C_横截面34共享上下文_v36/exact34_specs.json")
    version={x["source_id"]:x for x in document(frozen)}
    evidence=pin(C47.parent/"C_Formulaic历史价格变化率八项_v6/return_definition_evidence.json")
    need("stocks.close(t)/stocks.close(t-1)-1" in document(evidence)["project_definition"], "035_price_basis")
    output=[]
    for sid,(window,names) in SOURCES.items():
        one=r[sid]
        two=version[sid]
        fields={f"stocks.{f}" for f in names}
        extra={"stocks.closeadj"} if sid.endswith(":035") else set()
        need(set(one["effective_required_fields"])==fields|extra and
             one["project_version"]==two["binding"]["project_version"] and
             one["source_version"]==two["source_version"] and one["emitted_components"]==["raw"] and
             one["window"]["complete_daily_rows_under_floor_all_temporal_windows_candidate"]==window,
             "source_role_version_or_window_drift")
        output.append(dict(source_id=sid,math=one["math"],fields=list(names),window=window,unit=UNITS[sid],
                           source_version=two["source_version"],project_version=one["project_version"],
                           parameters=two["binding"]["parameters"],variant_key=two["binding"]["variant_key"],
                           operator=two["binding"]["kernel_reuse_refs"]["operator"],
                           closeadj_required=False))
    return output,dict(role_manifest=b,role_records=roles_ref, c36=frozen, returns035=evidence,
                       fixed_b46=pin(B46/"DELIVERY_READY.json"), shared_storage=pin(D107/"schema.json"))


def plan():
    airport=pin(CARRIER/"first_bucket_2010_44_meta.json")
    base=document(airport)
    need((base["bucket"],base["year"],base["days"],base["candidate_axis_members"])==(44,"2010",252,309),
         "same_c125_d77_bucket_year")
    ctl={Path(x["path"]).name:x for x in base["input_controls"]}
    qa=document(base["qual_index"])
    native=document(base["native_index"])
    code=pin(C125/"readset.json")
    c125=document(code)
    cal_code=pin(C125/"calibrate.py")
    calmod=load(cal_code,"_other39_c125_calendar")
    from support import consume
    calendar=calmod.as_sessions(consume(base["calendar"]))
    first=qa["appointments"][0]["observation_session"]
    last=qa["appointments"][-1]["observation_session"]
    idx=[x["date"] for x in calendar].index(first)
    need(idx>=32,"all_formula_prewarm_available")
    lower=calendar[idx-32]["date"]
    narrow=[w for info in native["observations"].values() for w in info["windows"]
            if w["day_end"]>=lower and w["day_start"]<=last]
    needed={w["path"] for w in narrow}
    parts=[p for p in base["parts"] if p["path"] in needed]
    need({p["path"] for p in parts}==needed and
         len({(w["path"],w["cache_row_group"]) for w in narrow})==len(narrow),"exact_unique_frame_readset")
    need(all(Path(x["path"]).stat().st_size==x["bytes"] for x in [*parts,base["qual_npz"]]),
         "prepared_object_stat_drift")
    numeric_bytes=base["qual_npz"]["bytes"]+sum(p["bytes"] for p in parts)
    need(numeric_bytes+base["calendar"]["bytes"]<=CAPS["logical_input_bytes"],"first_bucket_input_budget")
    inputs,bindings=specs()
    remaining=Counter(x["indicator_type"] for x in document(bindings["role_records"])["records"])
    return dict(schema_version=1,stage=STAGE,efficacy_authorized=False,execution_enabled=False,
            status="FIRST_BUCKET_YEAR_PREPARED_READSET_CANDIDATE",mode="prepared_real",
            scope=dict(bucket=44,year="2010",year_range=[2010,2025],observations=252,
                       candidates=309,output_domain="C136_XNAS_COMMON_NATIVE_V2_1_ELIGIBLE",
                       calendar_start=lower,first_session=first,last_session=last,
                       basis="next_XNAS_close_plus_one_second"),
            version=VERSION,sources=inputs,source_bindings=bindings,
            shared_with_technical=airport,controls=[ctl[k] for k in ("input_contract.json",
                "D77两桶缓存C89独验中控限定验收_v1.json","delivery_manifest.json","INPUT_COMPLETE.json",
                "C136全日资格4024日采用索引_v1.json","C125六日两桶已有缓存覆盖中控限定采用_v1.json","coverage_evidence.json")],
            code=dict(runtime=pin(C47/"runtime.py"),runtime_request=pin(C47/"readset_plan.json"),
                      supply=pin(SUPPLY),frame=c125["upstream_code"]["frame"],calendar=cal_code,
                      carrier=pin(CARRIER/"annual.py")),
            qual_index=base["qual_index"],qual_npz=base["qual_npz"],qual_commit=ctl["COMMIT.json"],
            calendar=base["calendar"],native_index=base["native_index"],census=base["census"],parts=parts,
            exact_candidate_frame_count=len(narrow),prepared_encoded_cap=sum(p["bytes"] for p in parts),
            mask_encoded_cap=base["qual_npz"]["bytes"],logical_encoded_bytes=numeric_bytes+base["calendar"]["bytes"],
            output_keys=None,output_keys_rule="6 × the bucket-year eligible C136 mask positions",
            projected_raw_archive_bytes=0,existing_cache_reused=True,market_or_qualification_body_reads=0,
            actual_pub_and_available=None,caps=CAPS,remaining_roles=dict(remaining),
            unresolved=dict(independent_B_expected="required before real scheduler registration",
                            monthly_scope="7 separate monthly supplies",cross_sectional_scope="26 own-node reference supplies"))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out",type=Path,required=True)
    args=p.parse_args()
    need(args.out.is_absolute() and args.out.resolve()==args.out and args.out.parent==HERE,"owned_metadata_output")
    value=plan()
    ref=save(args.out,value)
    print(json.dumps(dict(ref=ref,scope=value["scope"],parts=len(value["parts"]),
                          frames=value["exact_candidate_frame_count"],bytes=value["logical_encoded_bytes"]),ensure_ascii=False))


if __name__=="__main__":
    main()
