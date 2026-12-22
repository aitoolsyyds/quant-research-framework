"""Metadata-only scope and single-pass cache plan for 2010 bucket 44."""
from collections import Counter
from pathlib import Path
import argparse
import json

from common import (CAPS,C47,CTL,HERE,NUM,PREFIX,RANK_PREFIX,STAGE,VERSION,doc,frozen_code,
                    load,need,pin,read,save,specs)

SHARED=NUM/"D_其余63桶价量共享缓存准备_v74"
A73=NUM/"A_首完整桶年共享输入与薄接入_v73"
D65=NUM/"D_资格节点边界与压缩预算修复_v65"
C136=NUM/"C_技术265全期日资格入口准备_v136"


def plan():
    code=frozen_code()
    source,bindings=specs()
    qref=pin(CTL/"C136全日资格4024日采用索引_v1.json")
    q=doc(qref)
    need(q["observations"]==4024 and q["candidate_axis"]==21052 and q["counts"]["ELIGIBLE"]==10263795,
         "approved_full_output_schedule")
    y=q["years"]["2010"]
    ann=doc(y["index"])
    approvals=[pin(path) for path in (CTL/"D78余60桶原生范围与元数据中控独立验收_v1.json",
        CTL/"D77两桶缓存C89独验中控限定验收_v1.json")]
    sixty=doc(approvals[0])
    need(sixty["status"]=="PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY","distinct_preparation_acceptance_level")
    cache_refs={r["bucket"]:r["cache_manifest"] for r in sixty["per_bucket"]}
    for b in (0,8,35,44):
        cache_refs[b]=pin((A73 if b==8 else SHARED/f"bucket_{b:02d}_input_v1")/"INPUT_DATA_MANIFEST.json")
    need(set(cache_refs)==set(range(64)),"all_64_shared_buckets_once")
    price44=doc(pin(HERE.parent/"technical_adapter/price_production_real/first_bucket_2010_44_meta.json"))
    cal_ref=price44["calendar"]
    cal=load(code["calendar"],"_cross_plan_calendar").as_sessions(read(cal_ref))
    dates=[r["date"] for r in cal]
    first=ann["appointments"][0]["observation_session"];last=ann["appointments"][-1]["observation_session"]
    n,e=dates.index(first),dates.index(last)
    need(n>=PREFIX and e-n+1==len(ann["appointments"])==252,"exact_calendar_output_year")
    quotes=dates[n-PREFIX:e+1]
    ranked=dates[n-RANK_PREFIX:e+1]
    decision_dates={a["decision_session"] for a in ann["appointments"]}
    missing=[d for d in ranked if d not in decision_dates]
    need(len(missing)==10 and missing[-1]==first,"own_node_shift_pre2010_and_first_trading_day")
    rather=[]; controls=0
    for b,ref in sorted(cache_refs.items()):
        package=doc(ref)
        complete_ref=package["input_complete"]
        complete=doc(complete_ref)
        locate=next(x for x in complete["controls"] if Path(x["path"]).name=="native_index.json")
        ix=doc(locate)
        controls+=ref["bytes"]+complete_ref["bytes"]+locate["bytes"]
        need(ix["accepted_range"][0]=="1997-12-31" and ix["accepted_range"][1]>="2010-12-31"
             and not ix.get("blocking_input_issues") and not ix.get("duplicate_native_date_rows",0)
             and not ix.get("native_coverage_unresolved"),("source_date_or_quality_scope",b))
        selected=[w for item in ix["observations"].values() for w in item["windows"]
                 if w["day_end"]>=quotes[0] and w["day_start"]<=quotes[-1]]
        unique={(w["path"],w["cache_row_group"]) for w in selected}
        need(len(unique)==len(selected),"unique_candidate_frame_locator")
        names={p for p,_ in unique}
        parts=[{k:group["facts"][k] for k in ("path","bytes","sha256")}
               for group in complete["source_groups"] if group["facts"]["path"] in names]
        need({x["path"] for x in parts}==names and all(Path(p["path"]).stat().st_size==p["bytes"] for p in parts),
             ("current_prepared_objects",b))
        rather.append(dict(bucket=b,manifest=ref,input_complete=complete_ref,native_index=locate,parts=parts,candidate_frames=len(unique),
                     candidate_rows=sum(w["rows"] for w in selected),
                     present_candidates=len(ix["observations"]),known_absent=len(complete["natives_without_observations"]),
                     encoded_upper=sum(x["bytes"] for x in parts),
                     evidence="D77_C89_INDEPENDENT_QA" if b in (35,44) else
                              "A73_SHARED_INPUT" if b==8 else "D74_PHYSICAL_METADATA_RECHECK_REQUIRED"))
    cap=sum(x["encoded_upper"] for x in rather)
    need(max(x["encoded_upper"] for x in rather)<=CAPS["bucket_buffer_bytes"],"one_bucket_active_encoded_cap")
    plan=doc(pin(C136/"historical_plan.json"))
    inputs={k:v for k,v in plan["physical_input_pins"].items() if k!="independent_monthly_anchor_bits"}
    need(set(inputs)=={"calendar","canonical_v2_1","compressed_prepared_intervals","engine","predicate"},
         "exact_C136_interval_dependency")
    d65_template=pin(NUM/"D_四锚点参考节点与资格供给_v63/scope/prepared_readset.json")
    tmpl=doc(d65_template)
    trace=tmpl["engine_source_reference_only"]
    need(len(trace)==7,"C136_interval_source_lineage_only")
    return dict(schema_version=1,stage=STAGE,efficacy_authorized=False,version=VERSION,mode="prepared_real",
         real_enabled=False,status="METADATA_READSET_NOT_REAL_SCOPE_ADOPTION",scope=dict(bucket=44,year="2010",
            first=first,last=last,output_sessions=252,candidates=21052,output_candidate_bucket_count=309),
         official_full=dict(years=[2010,2025],sessions=4024,eligible_endpoints=10263795,keys=266858670,
             reference_only_not_part_of_output=True), sources=source,source_bindings=bindings,code=code,caps=CAPS,
         official_output_qualification=qref,output_first_year_index=y["index"],
         output_and_overlap_reference_mask=y["array"],output_first_year_commit=y["commit"],
         bootstrap_reference_only=dict(dates=missing,
             source=pin(C136/"historical_plan.json"),physical_inputs=inputs,source_files_lineage_only=trace,
             qualification=pin(D65/"qualification.py"),expected_native_axis=21052,
             payload_once_bytes=sum(x["bytes"] for x in inputs.values()),inflated_cap=64*2**20,
             approval_needed_for_numeric_preparation=True),
         shared_public_calendar=cal_ref,reference_dates=ranked,quote_dates=[quotes[0],quotes[-1]],
         quote_slots=len(quotes),inputs=dict(controls_cache_metadata_bytes=controls,body_logical_fields=list(
             ("native_security_id","source_namespace_id","date","source_row_id","field_issue_mask",
              "assumed_available_at","available_at","published_at","open","high","low","close","volume")),
             per_bucket=rather,all_bucket_encoded_upper=cap,decoded_frame_upper=sum(x["candidate_frames"] for x in rather),
             cache_parts=sum(len(x["parts"]) for x in rather),max_active_bucket_encoded=max(x["encoded_upper"] for x in rather),
             quote_or_qualification_body_opens=0,raw_archive_opens=0),acceptance_controls=approvals,
         exact_next_steps=["Materialize ten reference-only dates with D65 using C136 prepared intervals once.",
             "Rebase 2010 C136 rows by decision_session for own-node reference overlap, and by observation_session for output.",
             "Use the union of eligible reference and output native IDs to narrow frames again before shared staging.",
             "Resolve D78 sixty-bucket input semantics or verify each selected frame against its accepted transport/role contract.",
             "Independently freeze first bucket-year samples and adopt actual prepared-market read budget."],
         no_strict_actual_pub_claim=True,effects=False)


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("out",type=Path);a=p.parse_args()
    need(a.out.resolve()==a.out and a.out.parent==HERE,"exclusive_plan_output")
    d=plan(); s=save(a.out,d)
    print(json.dumps(dict(plan=s,prewarm=d["quote_dates"],first_own_rank=d["reference_dates"][0],
        reference_only=d["bootstrap_reference_only"]["dates"],cap=d["inputs"]["all_bucket_encoded_upper"],
        frames=d["inputs"]["decoded_frame_upper"]),ensure_ascii=False))
