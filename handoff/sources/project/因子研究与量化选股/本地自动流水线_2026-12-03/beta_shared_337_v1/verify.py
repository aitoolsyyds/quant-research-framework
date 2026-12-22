"""One owned-output pass validates both roles and all source ledgers without source reopens."""
from collections import Counter, defaultdict
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import doc,pin,read
TOTAL=616949966


def need(ok,why):
    if not ok:
        raise ValueError(why)


def owned(ref):
    p=Path(ref["path"])
    need(p.resolve()==p and p.is_relative_to(HERE) and ref["bytes"]<=128<<20,"owned prepared read only")
    with p.open("rb") as f:
        x=f.read(ref["bytes"]+1)
    need(len(x)==ref["bytes"] and sha256(x).hexdigest()==ref["sha256"],"immutable produced proof")
    return x


def ledger_audit(plan,receipt):
    lines=[json.loads(x) for x in owned(receipt["read_ledger"]).splitlines()]
    b=receipt["bucket"]
    if b!=8:
        g={(t["rg"],lo,hi-lo) for t in plan["groups"] for lo,hi in t["chunks"].values()}
        e=[(r["group"],r["offset"],r["bytes"]) for r in lines if r["phase"]=="pages"]
        meta={(x["offset"],x["bytes"]) for x in lines if x["phase"]=="footer"}
        f=plan["footer"]
        source=plan["pin"]
        need(set(e)==g and len(e)==len(g) and sum(x[2] for x in e)==plan["body_bytes"],"exact no duplicate page transfers")
        need(meta=={(0,4),(source["bytes"]-8,8),(f["start"],f["bytes"])}, "exact 3 metadata transfers")
        need([x["path"] for x in lines if x["phase"]=="open"]==[source["path"]],"typed source single handle")
    else:
        need(len(lines)==13 and len({r["path"] for r in lines})==13 and
             all(x["phase"]=="frozen_cache_single_buffer" for x in lines),"08 existing cache only")
    out=Counter()
    for event in lines:
        out[event["phase"]]+=event["bytes"]
    return out,sum(e["phase"] in ("open","frozen_cache_single_buffer") for e in lines)


def month_digest(n):
    return sha256(np.asarray(sorted(n),dtype="<i8").tobytes()).hexdigest()


def verify():
    ready=doc(pin(HERE/"INPUT_READY.json"))
    need((HERE/"remaining_exit.txt").read_text().strip()=="0" and (HERE/"trial_exit.txt").read_text().strip()=="0",
         "actual native exit records")
    plan=doc(ready["plan"])
    all_months=plan["new_spool_months"]
    clocks=doc(pin(HERE.with_name("beta_bucket08_complement_v1")/"NEW_MONTH_CLOCKS.json"))["new_months"]
    targets=json.loads(owned(ready["target_scope"]))
    with np.load(io.BytesIO(read(targets["axis"])),allow_pickle=False) as axis:
        periods=axis["periods"].tolist()
        declared={}
        native=axis["ids"]
        for m in all_months:
            i=periods.index(m.replace("-",""))
            flags=np.unpackbits(axis["next_session_eligible"][i],count=len(native),bitorder="little")
            declared[m]={i for i,ok in zip(map(int,native),flags,strict=True) if ok}
        union=set().union(*declared.values())
    staged_market={m:set() for m in all_months}
    staged_market_rows=Counter()
    target_found={m:set() for m in all_months}
    recorded_target_counts={e["month"]:e["eligible"] for e in targets["rows"]}
    io_count=Counter();parts=0;owned_bytes=0;target_spooled_month_rows=0;handles=0
    processed=[];sum_quality=Counter();sum_seam=Counter()
    for receipt in ready["buckets"]:
        b=json.loads(owned(receipt))
        i=b["bucket"]
        input_ledger,opens=ledger_audit(plan["buckets"][i],b)
        io_count.update(input_ledger)
        handles+=opens
        rec=json.loads(owned(b["parts"]))
        need(rec["bucket"]==i and rec["month_axis"]==all_months and rec["tail_values"]==rec["formula_calls"]==0,
             "same per-bucket delivery envelope")
        count=Counter()
        for name,p in rec["input_parts"].items():
            payload=owned(p);owned_bytes+=len(payload);parts+=1
            pf=pq.ParquetFile(pa.BufferReader(payload))
            need(pf.metadata.num_rows==p["rows"],"owned file typed row-count")
            if name=="unresolved_class_or_date.parquet":
                need(p["rows"]==0 and b["role_scope"]["unresolved_rows"]==0,"no dropped unresolved parts")
                continue
            columns=["native","day","month","prior_day","actual_available_at","actual_published_at"]
            data=pf.read(columns=columns,use_threads=False)
            need(data["actual_available_at"].null_count==data["actual_published_at"].null_count==len(data),
                 "all true clocks unknown")
            before=pc.less(data["prior_day"],data["day"])
            need(pc.all(pc.fill_null(before,True)).as_py(),"predecessor cannot come from future")
            natives=data["native"].to_pylist()
            need(all(type(n) is int and n>0 and n%64==i for n in natives),"exact class namespace from native IDs")
            if name.startswith("market_"):
                m=name.removeprefix("market_").removesuffix(".parquet")
                need(m in all_months and pc.all(pc.equal(data["month"],m)).as_py(),"exact month partition")
                need(pc.all(pc.equal(pc.strftime(data["day"],format="%Y-%m"),m)).as_py(),"observation date in own month")
                ns=set(natives)
                need(not staged_market[m]&ns,"no duplicate native in two physical buckets")
                staged_market[m]|=ns
                staged_market_rows[m]+=len(data)
                count["market"]+=len(data)
                continue
            need(name=="target_observed_months.parquet","known physical role")
            d=self_pair(natives,data)
            need(len(d)==len(data) and set(natives)<=union,"target history only adopted eventual target class; per-month mask separate")
            for n,m in d:
                if n in declared[m]:
                    target_found[m].add(n)
            count["target"]+=len(data)
        need(count["market"]==b["role_scope"]["market_dated_rows"] and count["target"]==b["role_scope"]["formal_target_history_rows"],
             "independent two-role totals equal receipt")
        target_spooled_month_rows+=count["target"]
        for flag,a in b["quality"].items():
            if type(a) is int:
                sum_quality[flag]+=a
        sum_seam.update(b["seam"])
        processed.append(i)
    need(processed==list(range(64)) and sum(io_count.values())==TOTAL,"all64 and exact cumulative source budget")
    need(sum(map(len,declared.values()))==targets["target_keys"] and all(staged_market_rows.values()),"full native reference times and target scope")
    detail={}
    for m in all_months:
        expect=declared[m]
        need(recorded_target_counts[m]==len(expect),"same month target mask count")
        missing=expect-target_found[m]
        detail[m]=dict(market_security_days=staged_market_rows[m],market_native_classes=len(staged_market[m]),
             eligible_output_targets=len(expect),eligible_with_observed_month_input=len(target_found[m]),
             eligible_without_observed_month_input=len(missing),eligible_without_observation_key_sha256=month_digest(missing),
             cause_of_absence="Source/carrier absence unresolved at output level; no source-null value inferred.",
             reference_clock=clocks[m]["reference_month_complete_at"],target_clock=clocks[m]["Nasdaq_target_signal_at"])
    old=plan["old_tail"]["months"]
    old_parts=plan["old_tail"]["prepared_artifacts"]
    need(len(old)==277 and len(old+all_months)==337 and len(set(old+all_months))==337 and
         old[-1]=="2020-12" and all_months[0]=="2021-01","337 exact seam")
    need(len(old_parts)==24 and all(Path(x["values"]["path"]).stat().st_size==x["values"]["bytes"] for x in old_parts),
         "old accepted components still present by stat, no old values opened")
    return dict(status="INDEPENDENT_LOCAL_INPUT_READBACK_PASS",pid=os.getpid(),buckets=64,months_old_bound=277,
        months_new_input=60,source_ledger_actual_bytes=dict(io_count),source_open_calls=handles,owned_parts_checked=parts,
        owned_output_bytes=owned_bytes,market_new_security_days=sum(staged_market_rows.values()),
        target_history_observed_rows=target_spooled_month_rows,sum_input_quality=dict(sum_quality),
        audited_January_seam=dict(sum_seam),month_details=detail,source_reopens=0,old_values_opened=0,
        formula_calls=0,tail_statistics=0,effects=False)


def self_pair(natives,data):
    months=data["month"].to_pylist()
    days=data["day"].to_pylist()
    need(all(d is not None and d.isoformat()[:7]==m for d,m in zip(days,months,strict=True)),"actual observed last quote date")
    return set(zip(natives,months,strict=True))


if __name__=="__main__":
    result=verify()
    with (HERE/"verification.json").open("x") as f:
        json.dump(result,f,ensure_ascii=False,sort_keys=True,indent=2);f.write("\n")
    print(json.dumps({k:v for k,v in result.items() if k!="month_details"},ensure_ascii=False))
