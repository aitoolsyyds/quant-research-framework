"""Independent metadata and fixture-only Beta review. No production payloads."""
from collections import Counter
from contextlib import redirect_stdout
from csv import DictReader
from datetime import date,datetime,timezone,timedelta
from fractions import Fraction
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]
D=PIPE/"beta_autonomous_adapter_v1"
META={}
DATA_TYPES={".parquet",".gz",".zip",".npz",".arrow",".csv",".bin",".pkl",".zst",".sqlite3"}
AUDIT=Counter()
EXPECTED_MANIFEST="43077c1e7c47d11026a60b8beaf2151b4a356c6c789c02ffd580086925fc8d8e"


def syspin(path,raw=None):
    path=Path(path)
    raw=path.read_bytes() if raw is None else raw
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def control(p):
    q=Path(p["path"])
    z=q.read_bytes()
    assert syspin(q,z)=={k:p[k] for k in ("path","bytes","sha256")}, q
    return json.loads(z)


def audit(event,args):
    if event in {"sqlite3.connect","subprocess.Popen","os.exec","os.posix_spawn","socket.connect"}:
        raise AssertionError(event)
    if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if not p.is_relative_to(PIPE.parent):
        return
    assert not any("dependency_windows" in part for part in p.parts),p
    if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
        assert p.is_relative_to(HERE),p
        return
    if p.is_relative_to(HERE):
        return
    if p.suffix in DATA_TYPES:
        assert str(p) in META,p
        AUDIT[META[str(p)]]+=1
    else:
        assert p.name!="values.json",p
        AUDIT["source_control_opens"]+=1


def month_names(year0,m0,year1,m1):
    for i in range(12*year0+m0-1,12*year1+m1):
        y,m=divmod(i,12)
        yield f"{y:04}-{m+1:02}"


def metadata(s,worker):
    state=control(s["legacy_monthly_state"])
    accept=control(s["old_monthly_QA"])
    root=control(s["input_acceptance"])
    old=control(s["old_reference_acceptance"])
    bundle=control(s["input_bundle"])
    assert root["manifest_sha256"]==bundle["manifest"]["sha256"]
    assert old["tail_months"]==277 and old["project_version"]==s["project_version"] and old["actual_exit"]==0
    assert state["status"]=="COMPLETE" and state["completed_buckets"]==len(state["buckets"])==64
    assert {i:v["monthly"] for i,v in state["buckets"].items()}==s["older_monthly"]
    assert sum(v["rows"] for v in s["older_monthly"].values())==accept["accepted"]["monthly_keys"]==1723735
    assert len(s["old_tail"])==24
    assert s["market_old_months"]==list(month_names(1997,12,2020,12))
    assert sorted(m for b in s["old_tail"] for m in b["months"])==s["market_old_months"]
    assert s["market_new_months"]==list(month_names(2021,1,2025,12))
    expected=list(month_names(2010,1,2025,12))
    _,_,ref,schedule=worker.control(s)
    delays=Counter(int((schedule[m]-ref[m]).total_seconds()) for m in expected)
    assert set(schedule)==set(expected) and all(ref[m]<=schedule[m] for m in expected)
    clocks=control(s["new_clocks"])["new_months"]
    assert all(schedule[m].isoformat()==clocks[m]["Nasdaq_target_signal_at"] for m in clocks)
    with np.load(io.BytesIO(Path(s["target_axis"]["path"]).read_bytes()),allow_pickle=False) as ax:
        ids=ax["ids"]
        periods=ax["periods"].tolist()
        active=np.unpackbits(ax["next_session_eligible"],axis=1,count=len(ids),bitorder="little").astype(bool)
    assert periods==[m.replace("-","") for m in expected] and len(set(ids))==len(ids)
    per_bucket={str(b):(ids%64==b) for b in range(64)}
    sample=[]
    full=0
    late_keys=0
    for j,m in enumerate(expected):
        for b in range(64):
            ix=ids[active[j]&per_bucket[str(b)]]
            assert len(ix)==s["target_counts"][str(b)][m]
            full+=len(ix)
            if m>="2021-01":
                late_keys+=len(ix)
            if len(ix):
                n=min(map(int,ix),key=lambda n:sha256(f"NATIVE_V2_BETA_SAMPLE_1|{b}|{m}|{n}".encode()).digest())
                sample.append((b,m,n))
    gaps=control(s["gaps"])["keys"]
    gap_keys={(r["native"]%64,r["month"],r["native"]) for r in gaps}
    id_col={n:i for i,n in enumerate(ids)}
    assert len(gaps)==len(gap_keys)==65 and all(r["proven_source_null"] is False for r in gaps)
    assert all(active[expected.index(m),id_col[n]] for _,m,n in gap_keys)
    picks=set(sample)|gap_keys
    assert len(picks)==s["comparison"]["keys"]==12352 and picks=={tuple(x) for x in s["comparison"]["sample_keys"]}
    rep=sorted(map(int,ids[active[expected.index("2021-01")]&per_bucket["44"]]))
    assert rep==s["representative"]["target_keys"] and len(rep)==34
    assert full==s["formal_output_keys"]==489677 and late_keys==s["eligible_new_60"]==175350
    rep_compare={(44,"2021-01",n) for n in rep}
    actual_samples=picks|rep_compare
    market_n=market_size=0
    for m,group in s["market_inputs"].items():
        parts=group["parts"]
        assert {r["bucket"] for r in parts}==set(range(64)) and len(parts)==64
        assert sum(r["ref"]["rows"] for r in parts)==group["expected_rows"]
        assert sum(r["ref"]["bytes"] for r in parts)==group["body_bytes"]
        market_n+=group["expected_rows"]
        market_size+=group["body_bytes"]
    assert market_n==root["new_market_security_days"]==8406620 and market_size==268574601
    January=s["market_inputs"]["2021-01"]
    assert len(January["parts"])==64 and January["expected_rows"]==118996 and January["body_bytes"]==3918581
    targets=[*s["older_monthly"].values(),*s["new_monthly"].values()]
    olds=[x["values"] for x in s["old_tail"]]
    market=[p["ref"] for g in s["market_inputs"].values() for p in g["parts"]]
    all_files=[*targets,*olds,*market]
    assert len(all_files)==len({x["path"] for x in all_files})==3992
    for record in all_files:
        p=Path(record["path"])
        st=p.stat()
        assert p==p.resolve() and st.st_size==record["bytes"] and (st.st_mtime_ns==record.get("mtime_ns",st.st_mtime_ns))
    nominal=2*(market_size+sum(f["bytes"] for f in targets)+sum(f["bytes"] for f in olds)+861296)
    assert nominal==710861928

    full_cfg=json.loads((D/"scheduler_preview_full.json").read_bytes())
    rep_cfg=json.loads((D/"scheduler_preview_representative.json").read_bytes())
    activation=json.loads((D/"activation_preview.json").read_bytes())
    dag=activation["tasks"]
    assert not activation["real_enabled"] and not full_cfg["efficacy_authorized"]
    assert len(dag)==126 and len({q["output"] for q in dag.values()})==126
    cfg={r["id"]:r for r in full_cfg["tasks"]}
    assert len(cfg)==126==len(set(dag)) and all(cfg[r["id"]]==r for r in rep_cfg["tasks"])
    assert all(c["dependencies"]==dag[k]["dependencies"] and c["resume_policy"]=="fresh_only" and c["max_attempts"]==1
               for k,c in cfg.items())
    for b in range(64):
        task=dag[f"beta.bucket.{b:02}"]
        assert task["months"]==[m for m in expected if (b,m)!=(44,"2021-01")]
        assert len(task["dependencies"])==62 and len(task["references"])==61
        assert set(task["dependencies"])==set(dag)-{f"beta.bucket.{i:02}" for i in range(64)}
    assert set(dag["beta.representative-target"]["dependencies"])=={"beta.legacy-reference","beta.tail.2021-01"}
    assert full_cfg["resource_limits"]["production_slots"]==full_cfg["resource_limits"]["comparison_slots"]==1
    assert full_cfg["resource_limits"]["memory_budget_bytes"]==2<<30 and full_cfg["resource_limits"]["min_free_disk_bytes"]==8<<30
    return dict(full_keys=full,months=len(expected),new_target_keys=late_keys,unknown_gap_keys=len(gap_keys),
                configured_hash_samples=len(picks),distinct_number_compared_after_rep_override=len(actual_samples),
                late_extra_samples=len(rep_compare-picks),target_spine_clocks_delay_seconds=dict(delays),
                december_2020=dict(target=schedule["2020-12"].isoformat(),reference=ref["2020-12"].isoformat(),
                                   accepted_old_target=old["decision_at"]),
                january_2021=dict(target=schedule["2021-01"].isoformat(),reference=ref["2021-01"].isoformat(),
                                   market_parts=64,market_security_days=118996,target_keys=len(rep)),
                old_reference_months=277,old_v16_monthly_rows=1723735,body_files_statted=len(all_files),
                all_market_derived_rows=market_n,input_two_phase_upper_bytes=nominal,
                tasks=len(dag),representative_tasks=len(rep_cfg["tasks"]))


def direct_numerical(beta, native, independent):
    labels=list(month_names(2005,1,2015,3))
    labels.remove("2008-04")
    assert len(labels)==122
    utc=timezone.utc
    scores={m:datetime(int(m[:4]),int(m[5:]),15,tzinfo=utc) for m in labels}
    tails={}
    rows=[]
    for i,m in enumerate(labels):
        valid=(i>=50)
        x=Fraction(i%11-5,16)
        y=2*x+Fraction(1,8)
        tails[m]=dict(status="FINITE_ARTIFICIAL",value=float(x),reference_assumed_at=scores[m].isoformat())
        rows.append(dict(month=m,monthly_price_index_return_last_observed=float(y) if valid else None,
                         monthly_return_status=0 if valid else 2,endpoint_field_issue_mask=0,assumed_available_at=scores[m],
                         v16_bucket=44,v16_file_ordinal=i,locator_lane="ARTIFICIAL"))
    key=(labels[-1],44,scores[labels[-1]])
    a=beta.beta_point(native,independent,rows,tails,scores,key)
    e=beta.beta_point(native,independent,rows,tails,scores,key,reference=True)
    assert (a["pairs"],a["window_observed_rows"],Fraction(a["exact_beta"]),a["intercept"])==(72,120,2,.125)
    assert not beta.diff_beta(e,a) and "2008-04" not in {r["month"] for r in beta.exact_window(rows,labels[-1])}
    altered=rows.copy()
    altered[-1]=altered[-1]|{"monthly_return_status":2,"monthly_price_index_return_last_observed":None}
    assert beta.beta_point(native,independent,altered,tails,scores,key)["pairs"]==71
    later=dict(scores)
    later[labels[-1]]=scores[labels[-1]]+timedelta(seconds=1)
    try:
        beta.beta_point(native,independent,rows,tails,later,key)
    except ValueError as exc:
        assert "complete shared completed reference prefix" in str(exc)
    else:
        raise AssertionError("future configured reference clock accepted")
    tail_clock_future=dict(tails)
    tail_clock_future[labels[-1]]=tails[labels[-1]]|{"reference_assumed_at":later[labels[-1]].isoformat()}
    q=beta.beta_point(native,independent,rows,tail_clock_future,scores,key)
    assert q==a
    appended=rows+[rows[-1]|{"month":"2015-04","v16_file_ordinal":999}]
    assert beta.beta_point(native,independent,appended,tails,scores,key)==a
    return dict(pairs=72, pairs_after_known_exclusion=71, observed_rows=120, slope=2, intercept=.125,
                missing_calendar_month_preserved=True, appended_future_ignored=True,
                configured_late_reference_rejected=True, actual_late_reference_metadata_ignored=True)


def worker_control_counterexamples(s,beta,worker,native,ind):
    # Test the real Python worker's reference selection and receipt emission.
    # Inputs, output rows and all registered-control lookalikes below are fixture-owned.
    with TemporaryDirectory(prefix="beta-worker-",dir=HERE) as tmp:
        tmp=Path(tmp); utc=timezone.utc
        month="2021-01"
        model=datetime(2021,2,1,21,tzinfo=utc)
        malformed=tmp/"partial_market"
        malformed.mkdir()
        (malformed/"values.json").write_bytes(worker.packed(dict(month=month,status="FINITE_ARTIFICIAL",value=1,
            reference_assumed_at=(model+timedelta(days=1)).isoformat(),definition_version="UNBOUND_TEST_VERSION")))
        out=tmp/"result"
        act=tmp/"artificial_activation.json"
        scope=tmp/"artificial_scope.json"
        scope.write_bytes(worker.packed(dict(project_version=s["project_version"],
                 comparison=dict(sample_keys=[[44,month,44]]))))
        task=dict(output=str(out),kind="beta",bucket=44,months=[month],references=[str(malformed)],
                  representative=False)
        act.write_bytes(worker.packed(dict(real_enabled=True,efficacy_authorized=False,scope=syspin(scope),
                                         tasks={"fixture":task},code=[])))
        row=dict(month=month,permaticker=44,decision_at=model.isoformat(),source_id=s["source"],
                 definition_version=s["project_version"],window_observed_rows=72,pairs=72,value=2.0,
                 exact_beta="2",intercept=.125,status="FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT",
                 actual_published_at=None,actual_available_at=None)
        observed=[]
        def produce(_s,_c,_n,_i,b,months,tails,independent=False,sample=None):
            assert b==44 and months==[month]
            observed.append(tails[month])
            if independent:
                return [row],{}
            outside_sample=row|{"permaticker":108,"decision_at":"1900-01-01T00:00:00+00:00",
                                "source_id":"ARTIFICIAL:WRONG_SOURCE"}
            return [row,outside_sample],{}
        receipt=tmp/"receipt.json"
        env={"PIPELINE_RECEIPT":str(receipt),"PIPELINE_TASK_ID":"fixture","PIPELINE_TASK_IDENTITY":"a"*64,
             "PIPELINE_ATTEMPT":"1","PIPELINE_RUN_MODE":"fresh"}
        with patch.object(worker,"control",return_value=None),patch.object(worker,"math_modules",return_value=(native,ind)), \
             patch.object(worker,"target",side_effect=produce),patch.object(worker,"keys",return_value={month:[44,108]}):
            for phase in ("compute","check"):
                with patch.object(sys,"argv",["worker.py",phase,str(act),"fixture",str(out)]),patch.dict(os.environ,env):
                    worker.main()
        assert len(observed)==2 and observed[0]["definition_version"]=="UNBOUND_TEST_VERSION"
        assert not (malformed/"manifest.json").exists()
        proof=json.loads(receipt.read_bytes())
        assert proof["status"]=="passed" and proof["observed"]["counts"]["structure"]["checked"]==2
        with patch.object(worker,"control",return_value=None),patch.object(worker,"math_modules",return_value=(native,ind)), \
             patch.object(worker,"target",side_effect=AssertionError("repeat input read after commit")), \
             patch.object(sys,"argv",["worker.py","compute",str(act),"fixture",str(out)]):
            worker.main()
        return dict(missing_reference_manifest_accepted=True,wrong_reference_version_accepted=True,
                    future_actual_reference_clock_passed_to_target=True,
                    unsampled_wrong_decision_and_source_accepted_in_full_structure=True,
                    direct_completed_compute_repeats_zero_target_calls=True)


def main():
    sys.addaudithook(audit)
    manifest_pin=syspin(D/"delivery_manifest.json")
    assert manifest_pin["sha256"]==EXPECTED_MANIFEST
    manifest=control(manifest_pin)
    public_pins=list(manifest["members"].values()) if isinstance(manifest["members"],dict) else manifest["members"]
    for ref in public_pins:
        assert syspin(ref["path"])==ref
    s=control(manifest["scope"])
    META[s["calendar"]["path"]]="public_session_calendar_opens"
    META[s["target_axis"]["path"]]="eligibility_mask_opens"
    sys.path.insert(0,str(D))
    import beta,worker,test_public,test_io
    own_temp=lambda **kwargs: TemporaryDirectory(prefix="legacy-fixture-",dir=HERE)
    outputs={}
    for name,mod in (("author_public",test_public),("author_staged_io",test_io)):
        with patch.object(mod,"TemporaryDirectory",side_effect=own_temp),redirect_stdout(io.StringIO()) as stream:
            mod.main()
        outputs[name]=json.loads(stream.getvalue())
    N,C=beta.math_modules(s)
    result=dict(manifest=manifest_pin,manifest_members=len(public_pins),metadata=metadata(s,worker),
                original=outputs,numerical=direct_numerical(beta,N,C),
                worker_counterexamples=worker_control_counterexamples(s,beta,worker,N,C),
                pid=os.getpid(),inputs=AUDIT,real_Beta_runs=0,real_tail_runs=0,
                original_price_opens=0,old_reference_value_opens=0,effects=False)
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=="__main__":
    main()
