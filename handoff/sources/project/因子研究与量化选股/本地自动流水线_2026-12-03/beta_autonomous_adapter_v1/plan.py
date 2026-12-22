"""Compile content-pinned BETA1 scopes. This executable opens control files only."""
from hashlib import sha256
import io
import json
from pathlib import Path
import sys

import numpy as np

HERE=Path(__file__).resolve().parent
P=HERE.parent
sys.path.insert(0,str(P/"other39_cross26"))
from common import CTL,NUM,doc,pin,read,save
VERSION="PROJECT_SHARADAR_QUALITY_CONDITIONED_NATIVE_PRICEINDEX_TAIL_BETA120ROWS_v2"
SOURCE="OSAP:2026.10:BetaTailRisk"
SOURCE_VERSION="9f053398c4995651d822e90d81526d0644c6f3e5"


def build():
    accepted=pin(P/"controller_checks/beta337_input_root_acceptance.json")
    status=doc(accepted)
    assert status["status"]=="ROOT_ACCEPTED_PREPARED_PRICE_INPUT_SCOPE_ONLY_WITH65_UNRESOLVED_TARGET_MONTHS"
    bundle=P/"beta_shared_337_v1"
    ready_pin=pin(bundle/"READY.json")
    assert ready_pin["sha256"]=="0b7b379baf0de8f1c9f95bea2d1cf003702d2af2b1986626caecfc5850529d59"
    ready=doc(ready_pin)
    assert status["manifest_sha256"]==ready["manifest"]["sha256"]
    # Large index is control metadata, never the price files it points to.
    i=doc(ready["input_ready"])
    idx=doc(i["index"])
    old_plan=doc(i["plan"])
    new_clocks=pin(P/"beta_bucket08_complement_v1/NEW_MONTH_CLOCKS.json")
    old_receipt=pin(CTL/"Beta完整参考域限定真实计算中控验收_v1.json")
    a=doc(old_receipt)
    assert a["tail_months"]==277 and a["project_version"]==VERSION
    v16=NUM/"A_市场历史共享输入_v16"
    state_pin=pin(v16/"production/state.json")
    history_source=doc(state_pin)
    older={int(b):r["monthly"] for b,r in history_source["buckets"].items()}
    new={r["bucket"]:r["ref"] for r in idx["observed_target_buckets"]}
    assert set(older)==set(new)==set(range(64))
    old_blocks=old_plan["old_tail"]["prepared_artifacts"]
    old_months=old_plan["old_tail"]["months"]
    new_months=old_plan["new_spool_months"]
    assert len(old_months)==277 and len(new_months)==60 and set(old_months).isdisjoint(new_months)
    for f in [*older.values(),*new.values(),*(r["values"] for r in old_blocks)]:
        path=Path(f["path"]);st=path.stat()
        assert st.st_size==f["bytes"] and ("mtime_ns" not in f or st.st_mtime_ns==f["mtime_ns"])
    axis_receipt=doc(pin(CTL/"财报162全历史资格轴与首月事前样本中控冻结_v1.json"))
    schedule=doc(axis_receipt["schedule"])["months"]
    with np.load(io.BytesIO(read(axis_receipt["axis"])),allow_pickle=False) as ax:
        ids=ax["ids"]
        periods=ax["periods"].tolist()
        assert periods==[r["period"] for r in schedule]
        eligible=np.unpackbits(ax["next_session_eligible"],axis=1,count=len(ids),bitorder="little").astype(bool)
    target_counts={}
    sample=[]
    allkeys=0
    for b in range(64):
        counts={}
        for j,m in enumerate(periods):
            ns=ids[eligible[j]&(ids%64==b)]
            m=m[:4]+"-"+m[-2:]
            counts[m]=int(len(ns))
            if len(ns):
                k=min(map(int,ns),key=lambda n:sha256(f"NATIVE_V2_BETA_SAMPLE_1|{b}|{m}|{n}".encode()).digest())
                sample.append([b,m,k])
        target_counts[b]=counts
        allkeys+=sum(counts.values())
    gaps=doc(ready["exact_target_input_gaps"])["keys"]
    assert len(gaps)==65 and all(not x["proven_source_null"] for x in gaps)
    gap_keys=[[x["native"]%64,x["month"],x["native"]] for x in gaps]
    allsample=sorted({tuple(x) for x in sample+gap_keys})
    rep_month="2021-01";rep_bucket=44
    rep_index=periods.index("202101")
    rep_ids=sorted(map(int,ids[eligible[rep_index]&(ids%64==rep_bucket)]))
    markets={m:dict(parts=idx["months"][m],body_bytes=sum(z["ref"]["bytes"] for z in idx["months"][m]),
                    expected_rows=sum(z["ref"]["rows"] for z in idx["months"][m])) for m in new_months}
    assert all(len(x["parts"])==64 for x in markets.values())
    controls=pin(NUM/"C_D27全参考域Beta独立QA准备_v1/execution_preparation_v4/run_config.json")
    ind=doc(controls)["independent_math"]
    native=pin(NUM/"D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py")
    old_bytes=sum(x["values"]["bytes"] for x in old_blocks)
    mb=markets[rep_month]["body_bytes"]
    tb=older[rep_bucket]["bytes"]+new[rep_bucket]["bytes"]
    sample_config=dict(rule="one native per nonempty bucket-month by fixed hash minimum, plus all explicit 65 gaps; representative all keys",
            sample_keys=allsample,keys=len(allsample),frozen_before_actual_numeric=True)
    p=save(HERE/"scope.json",dict(
        stage="calculation_correctness_only",efficacy_authorized=False,mode="CANDIDATE_DRY_RUN_NO_REAL_EXECUTION",
        source=SOURCE,source_version=SOURCE_VERSION,project_version=VERSION,formal_output_months=192,
        formal_output_keys=allkeys,eligible_new_60=sum(sum(v[m] for m in new_months) for v in target_counts.values()),
        market_old_months=old_months,market_new_months=new_months,market_inputs=markets,
        old_tail=old_blocks,old_tail_payload_bytes=old_bytes,older_monthly=older,new_monthly=new,
        target_counts=target_counts,target_axis=axis_receipt["axis"],target_schedule=axis_receipt["schedule"],
        new_clocks=new_clocks,calendar=doc(new_clocks)["calendar"],
        input_acceptance=accepted,input_bundle=ready_pin,old_reference_acceptance=old_receipt,
        old_monthly_QA=pin(CTL/"市场历史V16共享输入有界中控验收_v1.json"),legacy_monthly_state=state_pin,
        gaps=ready["exact_target_input_gaps"],gap_count=65,new_market_total_bytes=sum(x["body_bytes"] for x in markets.values()),
        all_target_history_bytes_once=sum(f["bytes"] for f in [*older.values(),*new.values()]),
        public_code=dict(native=native,tail_kernel=pin(NUM/"A_FAM_Beta数学与投影预算_v18/math_kernel.py"),
            domain=pin(NUM/"C_A18市场数学与共享投影审查_v1/native_domain_v2_public.py"),independent=ind,
            v16_endpoint=pin(v16/"input_kernel.py")),
        comparison=sample_config,representative=dict(market_month=rep_month,market_files=64,
            market_reference_rows=markets[rep_month]["expected_rows"],market_bytes_producer=mb,market_bytes_independent=mb,
            target_bucket=rep_bucket,target_month=rep_month,target_keys=rep_ids,target_history_file_bytes=tb,
            old_tail_join_read_bytes=old_bytes),
        resources=dict(production_slots=1,comparison_slots=1,threads=2,rss_bytes=1<<30,
            per_task_output_bytes=64<<20,min_disk_bytes=8<<30,per_task_timeout_seconds=1800,
            capacity_not_yet_measured_on_real=True),
        ready_for_real=False))
    print(json.dumps(dict(scope=p,formal_keys=allkeys,rep=len(rep_ids),rep_market_payload=mb,rep_target_payload=tb),
                     ensure_ascii=False))

if __name__=="__main__":
    build()
