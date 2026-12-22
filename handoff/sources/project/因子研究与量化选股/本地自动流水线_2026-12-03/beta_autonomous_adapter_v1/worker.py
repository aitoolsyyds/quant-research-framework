"""Scheduler worker for staged inputs. Current frozen activation is preview only."""
from collections import defaultdict
import argparse
import csv
from datetime import date,datetime
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import resource
import shutil

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from beta import (HERE,need,when,math_modules,input_row,market_result,beta_point,diff_beta,diff_tail)
from common import doc,pin,read

LIMIT=1<<30
PART_CAP=64<<20
RESERVE=8<<30


def packed(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False,default=str).encode()+b"\n"


def memory():
    x=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if os.uname().sysname!="Darwin":
        x*=1024
    need(x<LIMIT,"Beta adapter RSS over 1 GiB")
    return x


class Budget:
    """Prepared data sources, once per task, hash the same buffer Arrow consumes."""
    def __init__(self,refs):
        refs=list(refs)
        self.refs={r["path"]:r for r in refs}
        need(len(self.refs)==len(refs),"no duplicate or omitted prepared members")
        self.opened={}
        self.total=0
        self.cap=sum(r["bytes"] for r in refs)
    def read(self,r):
        p=Path(r["path"])
        need(p.resolve()==p and self.refs.get(str(p))==r and str(p) not in self.opened and
            not any(k.startswith("dependency_windows") for k in p.parts),"exact protected prepared member only")
        before=p.stat()
        need(before.st_size==r["bytes"] and self.total+before.st_size<=self.cap,"exact input bytes/cap")
        with p.open("rb") as f:
            z=f.read(r["bytes"]+1)
        after=p.stat()
        need(len(z)==r["bytes"] and sha256(z).hexdigest()==r["sha256"] and
          (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
          (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns),"one buffer stat & hash")
        self.opened[str(p)]=r["bytes"];self.total+=r["bytes"]
        return z
    def complete(self):
        need(set(self.opened)==self.refs.keys() and self.total==self.cap,"all prepared member opens accounted once")
        return dict(prepared_body_bytes=self.total,opens=len(self.opened),by_path=self.opened,original_quote_reads=0)


def arrow(buffer,columns):
    pf=pq.ParquetFile(pa.BufferReader(buffer),pre_buffer=False)
    for b in pf.iter_batches(columns=columns,batch_size=4096,use_threads=False):
        memory()
        yield from b.to_pylist()


PAIR_COLUMNS=["native","day","month","closeadj","issue_mask","model_at","carrier_ordinal","prior_day",
 "prior_closeadj","prior_issue_mask","prior_model_at","prior_carrier_ordinal",
 "actual_available_at","actual_published_at"]
V16COLS=["permaticker","month","source_observed_month_row","monthly_price_index_return_last_observed",
 "monthly_return_status","endpoint_field_issue_mask","assumed_available_at","endpoint_typed_bucket_physical_ordinal"]


def control(scope):
    raw=read(scope["calendar"])
    c=list(csv.DictReader(io.StringIO(gzip.decompress(raw).decode())))
    days=[date.fromisoformat(r["session_date"]) for r in c]
    closes=[when(r["close"]) for r in c]
    indexes={d:i for i,d in enumerate(days)}
    next_model={d:t for d,t in zip(days[:-1],closes[1:],strict=True)}
    next_month={d.isoformat()[:7]:closes[i+1] for i,d in enumerate(days[:-1]) if days[i+1].month!=d.month}
    plan=doc(scope["new_clocks"])["new_months"]
    need(all(next_month[m]==when(r["reference_month_complete_at"]) for m,r in plan.items()),"own market clock exact")
    decision={r["period"][:4]+"-"+r["period"][-2:]:when(r["decision_at"]) for r in doc(scope["target_schedule"])["months"]}
    return indexes,next_model,next_month,decision


def market(scope,control_data,native,ind,month,independent):
    g=scope["market_inputs"][month]
    rows=0
    ids=set()
    seen=set()
    pos,clock,months,_=control_data
    meter=Budget(r["ref"] for r in g["parts"])
    def items():
        nonlocal rows
        for p in g["parts"]:
            b=p["bucket"]
            for row in arrow(meter.read(p["ref"]),[*PAIR_COLUMNS,"adjacent_XNAS_sessions"]):
                k=row["native"],row["day"]
                need(row["month"]==month and row["native"]%64==b and k not in seen,
                     "full native market unique class/day and exact month")
                seen.add(k);ids.add(k[0]);rows+=1
                yield input_row(row,b,months[month],pos,clock,daily=True)
    z=market_result(native,ind,items(),months[month],reference=independent)
    need(rows==g["expected_rows"],"exact all-bucket completed quote census")
    return dict(z,month=month,population_classes=len(ids),reference_assumed_at=months[month].isoformat(),
                definition_version=scope["project_version"]),meter.complete()


def legacy(scope,control_data):
    _,_,clock,_=control_data
    meter=Budget(r["values"] for r in scope["old_tail"])
    z={}
    for b in scope["old_tail"]:
        data=json.loads(meter.read(b["values"]))
        need(set(data)==set(b["months"]) and not z.keys()&data.keys(),"legacy nonoverlap mounted months")
        for m,r in data.items():
            need(r["actual_available_at"] is r["actual_published_at"] is None and
                 when(r["reference_assumed_at"])==clock[m] and r["definition_version"]==scope["project_version"],
                 "old per-month reference unchanged")
            z[m]={k:r[k] for k in ("status","value","reference_assumed_at","definition_version")}
    need(sorted(z)==scope["market_old_months"] and len(z)==277,"legacy pinned complete set")
    return z,meter.complete()


def keys(scope,bucket,months):
    with np.load(io.BytesIO(read(scope["target_axis"])),allow_pickle=False) as a:
        ids=a["ids"];p=a["periods"].tolist()
        rows={}
        by_bucket=(ids%64==bucket)
        for m in months:
            i=p.index(m.replace("-",""))
            active=np.unpackbits(a["next_session_eligible"][i],count=len(ids),bitorder="little").astype(bool)
            rows[m]=sorted(map(int,ids[active&by_bucket]))
            need(len(rows[m])==scope["target_counts"][str(bucket)][m],"exact target-only eligible axis")
    return rows


def target(scope,control_data,native,ind,bucket,months,tails,independent=False,sample=None):
    old=scope["older_monthly"][str(bucket)];new=scope["new_monthly"][str(bucket)]
    meter=Budget((old,new))
    pos,clocks,ref,decision=control_data
    approved=keys(scope,bucket,months)
    securities={n for a in approved.values() for n in a}
    by=defaultdict(list)
    for r in arrow(meter.read(old),V16COLS):
        n=r["permaticker"]
        need(r["source_observed_month_row"] is True and r["month"]<="2020-12" and n%64==bucket,
             "legacy observed monthly source-role boundary")
        if n in securities:
            by[n].append(dict(month=r["month"],monthly_price_index_return_last_observed=r["monthly_price_index_return_last_observed"],
                monthly_return_status=r["monthly_return_status"],endpoint_field_issue_mask=r["endpoint_field_issue_mask"],
                assumed_available_at=r["assumed_available_at"],v16_bucket=bucket,
                v16_file_ordinal=r["endpoint_typed_bucket_physical_ordinal"],locator_lane="V16_OWNED_MONTHLY"))
    for r in arrow(meter.read(new),[*PAIR_COLUMNS,"adjacent_observed_calendar_months"]):
        n,mo=r["native"],r["month"]
        need(n%64==bucket and mo in scope["market_new_months"],"only observed new monthly rows")
        if n in securities and mo<=max(months):
            by[n].append(input_row(r,bucket,ref[mo],pos,clocks,daily=False))
    for rows in by.values():
        rows.sort(key=lambda x:x["month"])
        need(len({r["month"] for r in rows})==len(rows),"no legacy/new duplication in target history")
    result=[]
    explicit_gaps={(x["month"],x["native"]) for x in doc(scope["gaps"])["keys"] if x["native"]%64==bucket}
    for m in months:
        for n in approved[m]:
            if sample is not None and (m,n) not in sample:
                continue
            value=beta_point(native,ind,by[n],tails,ref,(m,n,decision[m]),reference=independent)
            if (m,n) in explicit_gaps:
                need(value["status"]=="HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER" and value["value"] is None,
                     "preserved predeclared target gap")
            result.append(value)
        memory()
    return result,meter.complete()


def commit(out,identity,filename,data,ledger):
    """An incomplete output directory is inspectable and never overwritten."""
    if out.exists():
        rp=out/"manifest.json"
        need(rp.is_file(),"partial attempt, preserve and inspect")
        prev=doc(pin(rp))
        need(prev["identity"]==identity and pin(out/filename)==prev["result"],"same immutable commit only")
        return
    need(shutil.disk_usage(out.parent).free>RESERVE+PART_CAP,"output reserve")
    payload=packed(data)
    need(len(payload)<PART_CAP,"durable task output cap")
    out.mkdir()
    def once(name,raw):
        with (out/name).open("xb") as f:
            f.write(raw);f.flush();os.fsync(f.fileno())
    once(filename,payload)
    once("source_read_ledger.json",packed(ledger))
    temp=out/".submit"
    once(temp.name,packed(dict(schema_version=1,identity=identity,result=pin(out/filename),
      ledger=pin(out/"source_read_ledger.json"),active_peak_rss=memory(),stage="calculation_correctness_only",efficacy_authorized=False)))
    os.replace(temp,out/"manifest.json")


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("phase",choices=("plan","compute","check"))
    parser.add_argument("activation",type=Path)
    parser.add_argument("name")
    parser.add_argument("out",type=Path)
    a=parser.parse_args()
    activation=doc(pin(a.activation))
    if a.phase=="plan":
        print(packed(dict(real_enabled=activation["real_enabled"],task=a.name,body_opens=0)).decode(),end="")
        return
    # One deployment contract for the whole schedule, never a per-bucket model ticket.
    need(activation.get("real_enabled") is True and activation.get("efficacy_authorized") is False,
         "candidate deployment is disabled")
    scope=doc(activation["scope"])
    task=activation["tasks"][a.name]
    need(a.out.resolve()==a.out and str(a.out)==task["output"],"one declared output path")
    c=control(scope);native,ind=math_modules(scope)
    kind=task["kind"]
    identity=sha256(packed(dict(scope=activation["scope"],task=task,code=activation["code"]))).hexdigest()
    filename="values.json"
    if a.phase=="compute" and a.out.exists():
        m=doc(pin(a.out/"manifest.json"))
        need(m["identity"]==identity and pin(a.out/filename)==m["result"] and
             pin(a.out/"source_read_ledger.json")==m["ledger"],"same complete result and source ledger identity only")
        return
    if a.phase=="compute":
        a.out.parent.mkdir(exist_ok=True)
        need(shutil.disk_usage(a.out.parent).free>RESERVE+PART_CAP,"disk reserve before numeric input opens")
    if kind=="tail":
        result,ledger=market(scope,c,native,ind,task["month"],a.phase=="check")
    elif kind=="legacy":
        result,ledger=legacy(scope,c)
    elif kind=="beta":
        tails={}
        for f in task["references"]:
            r=doc(pin(Path(f)/"values.json"))
            if "month" in r:
                r={r["month"]:r}
            need(not tails.keys()&r.keys(),"disjoint shared market references")
            tails.update(r)
        sample=None if a.phase=="compute" or task["representative"] else {
            (m,n) for b,m,n in scope["comparison"]["sample_keys"] if b==task["bucket"] and m in task["months"]}
        result,ledger=target(scope,c,native,ind,task["bucket"],task["months"],tails,a.phase=="check",sample)
    else:
        raise ValueError("task kind outside beta calculator")
    if a.phase=="compute":
        commit(a.out,identity,filename,result,ledger)
        return
    manifest_path=a.out/"manifest.json"
    m=doc(pin(manifest_path))
    need(m["identity"]==identity and m["ledger"]==pin(a.out/"source_read_ledger.json"),"same complete checked task")
    need(m["result"]==pin(a.out/filename),"owned exact result binding")
    actual=doc(m["result"])
    if kind=="tail":
        bad=diff_tail(result,actual)
        count=structure=1
        need(result["population_classes"]==actual["population_classes"] and result["reference_assumed_at"]==actual["reference_assumed_at"],
             "both all-market shape and clock")
    elif kind=="legacy":
        bad=[] if result==actual else ["frozen legacy rows"]
        count=structure=277
    else:
        lookup={(r["month"],r["permaticker"]):r for r in actual}
        exp=keys(scope,task["bucket"],task["months"])
        need(len(lookup)==len(actual) and set(lookup)=={(m,n) for m,l in exp.items() for n in l},"all target keys")
        for row in actual:
            finite=row["status"]=="FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT"
            need(row["definition_version"]==scope["project_version"] and
                 row["actual_available_at"] is row["actual_published_at"] is None and
                 (row["value"] is not None)==finite and 0<=row["window_observed_rows"]<=120 and
                 (not finite or row["pairs"]>=72),"all target rows typed, timed and normalized")
        bad=[(x["permaticker"],x["month"]) for x in result if diff_beta(x,lookup[x["month"],x["permaticker"]])]
        count=len(result);structure=len(actual)
    need(not bad and count>0 and structure>0,"independent numerical/state checks")
    receipt=os.environ["PIPELINE_RECEIPT"]
    check_pin=pin(manifest_path)
    record=dict(schema_version=1,task_id=os.environ["PIPELINE_TASK_ID"],task_identity=os.environ["PIPELINE_TASK_IDENTITY"],
       attempt=int(os.environ["PIPELINE_ATTEMPT"]),run_mode=os.environ["PIPELINE_RUN_MODE"],status="passed",complete=True,
       scope=dict(stage="calculation_correctness_only",family="BETA1",efficacy_authorized=False),observed=dict(versions={"native":scope["project_version"]},pins=[check_pin],counts={
       "structure":dict(mode="full",checked=structure,expected=structure,differences=0),
       "numeric":dict(mode="prespecified_sample",checked=count,expected=count,differences=0)}),
       comparison=dict(mode="tolerance" if kind=="tail" else "exact",passed=True,tail_decimal_tolerance="1e-70*(1+abs(expected))",Beta="exact Fraction and binary64"),
       limitations=["fixed snapshot and modeled times; efficacy not part of task"],artifacts=[check_pin])
    dest=Path(receipt)
    temp=dest.with_name(dest.name+".pending")
    with temp.open("xb") as f:
        f.write(packed(record));f.flush();os.fsync(f.fileno())
    os.replace(temp,dest)


if __name__=="__main__":
    main()
