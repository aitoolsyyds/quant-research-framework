"""Prepare only raw 08 market complement, ordinal and own predecessor evidence."""
from collections import Counter, defaultdict
from datetime import date, datetime
from hashlib import sha256
import argparse
import bisect
import gzip
import io
import json
import math
import os
from pathlib import Path
import shutil
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from narrow_quote import read_quote,need

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import NUM,doc,load,pin,read,save

HISTORY=HERE.with_name("history2_shared_201001_v1")
INDEX=HISTORY/"beta_metadata_readset/BUCKET08_TYPED_COMPLEMENT.json"
PLAN_SHA="1e7084884fdee83c19803f04cb9f7e9b6b51d40176a5fd47ad4d1744443b3e2e"
OLD_SHA="8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29"
COLUMNS=("permaticker","date","closeadj","field_issue_mask","available_at","source_row_id")
START=date(1997,12,31)
END=date(2025,12,31)
NEW=date(2021,1,1)
SEAM=date(2020,12,1)
CAP=dict(rss=1<<30,threads=2,output=128<<20,reserve=8<<30,body=10023053,footer=24506)


def context():
    planpin=pin(INDEX)
    need(planpin["sha256"]==PLAN_SHA,"exact 08 control")
    plan=doc(planpin)
    need(len(plan["groups"])==13 and plan["pin"]["bucket"]==8 and plan["projected_rows"]==814741 and
         plan["selected_chunk_bytes"]==CAP["body"] and plan["metadata_probe_budget"]==CAP["footer"] and
         len(plan["source_native_retained_elsewhere"])==354,"hard exact 08 scope")
    folder=NUM/"A_首完整桶年共享输入与薄接入_v73"
    priorpin=pin(folder/"INPUT_DATA_MANIFEST.json")
    need(priorpin["sha256"]==OLD_SHA,"previously accepted source receipt")
    files={Path(p["path"]).name:p for p in doc(priorpin)["files"]}
    prev=doc(files["source_read_ledger.json"])
    idx=doc(files["native_index.json"])
    need(prev["source"]["path"]==plan["pin"]["path"] and
         len(prev["source"]["stat_after"])==4 and idx["run_id"]==prev["run_id"],"frozen A73 geometry")
    t=Path(plan["pin"]["path"]).stat()
    need([t.st_dev,t.st_ino,t.st_size,t.st_mtime_ns]==prev["source"]["stat_after"],"08 physical source stat")
    old={(x["offset"],x["bytes"]):x["sha256"] for x in prev["source"]["events"]}
    need(len(old)==len(prev["source"]["events"]),"old one-open footer and chunk census")
    h=NUM/"D_历史69节点真实供给接入_v79/provider_plan.json"
    code=next(v for k,v in doc(pin(h))["public_code"].items() if k.endswith("materialize.py"))
    need(code["sha256"]=="f6fac6d4d92129e6c04b89969397e92f48151f667a7435bec8d7730927143515",
         "exact reused narrow read class")
    core=load(code,"_frozen_d57_beta_narrow")
    days,times=core.calendar(read(files["XNAS_alias_schedule_1971_2026.csv.gz"]))
    need(days[bisect.bisect_right(days,END)]==date(2026,1,2),"through terminal XNAS next session")
    return planpin,plan,core,old,idx,prev,days,times


def quality(price,mask,day,model_at,dates,closes):
    if mask is None:
        flag="UNKNOWN_MASK"
    elif mask&800:
        flag="CLOSEADJ_QUALITY"
    elif price is None:
        flag="EXPLICIT_PRICE_NULL"
    elif not math.isfinite(price) or price<=0:
        flag="NONPOSITIVE_OR_NONFINITE"
    else:
        flag="VALID_CLOSEADJ"
    i=bisect.bisect_left(dates,day) if day is not None else len(dates)
    if day is None:
        clock="UNKNOWN_DATE"
    elif i>=len(dates) or dates[i]!=day:
        clock="NOT_XNAS_SESSION"
    elif i+1==len(dates) or model_at is None:
        clock="UNKNOWN_MODEL_CLOCK"
    elif model_at!=closes[i+1]:
        clock="CLOCK_MISMATCH"
    else:
        clock="EXACT_NEXT_XNAS_CLOSE"
    return flag,clock,None if i>=len(dates) or dates[i]!=day else i


def grouped_geometry(natives,days,canonical):
    out={}
    for n,d in zip(natives,days,strict=True):
        if n not in canonical or d is None or not START<=d<=END:
            continue
        old=out.get(n)
        out[n]=(1,d,d) if old is None else (old[0]+1,min(old[1],d),max(old[2],d))
    return out


def attach_prior(rows):
    counts=Counter()
    by_month=defaultdict(Counter)
    by_class=defaultdict(list)
    for row in rows:
        if row["scope"]=="PROVIDER_ONLY_IN_HISTORICAL_RANGE":
            by_class[row["permaticker"]].append(row)
    previous_rows=[]
    main=[]
    for native, raw in sorted(by_class.items()):
        raw.sort(key=lambda r:(r["date"],r["carrier_ordinal"]))
        duplicates=Counter(r["date"] for r in raw)
        first_seen=next((r for r in raw if r["date"]>=NEW),None)
        prior=next((r for r in reversed(raw) if r["date"]<NEW),None)
        klass=dict(native=native,observations=len(raw),first=raw[0]["date"].isoformat(),
           last=raw[-1]["date"].isoformat(),extension_rows=sum(r["date"]>=NEW for r in raw),
           prior_date=prior["date"].isoformat() if prior and first_seen else None,
           prior_ordinal=prior["carrier_ordinal"] if prior and first_seen else None,
           first_extension_date=first_seen["date"].isoformat() if first_seen else None,
           first_extension_ordinal=first_seen["carrier_ordinal"] if first_seen else None)
        prior_product=None
        for r in raw:
            if duplicates[r["date"]]>1:
                r["endpoint_state"]="UNRESOLVED_DUPLICATE_NATIVE_DATE"
            r["prior_ordinal"]=prior_product["carrier_ordinal"] if prior_product else None
            r["prior_date"]=prior_product["date"] if prior_product else None
            r["prior_is_adjacent_session"]=bool(prior_product and prior_product["session_ordinal"] is not None and
              r["session_ordinal"] is not None and prior_product["session_ordinal"]+1==r["session_ordinal"])
            prior_product=r
            if r["date"]>=NEW:
                counts[r["endpoint_state"]]+=1
                m=r["date"].strftime("%Y-%m")
                by_month[m][r["endpoint_state"]]+=1
        if first_seen:
            if prior:
                counts["EXTENSION_CLASS_WITH_OWN_PRE_2021"]+=1
            else:
                counts["EXTENSION_CLASS_FIRST_OBSERVED_2021PLUS"]+=1
        previous_rows.extend(raw)
        main.append(klass)
    return previous_rows,main,dict(counts),dict(by_month)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("phase",choices=("stat","prepare"))
    a=ap.parse_args()
    planpin,plan,core,prior,idx,prev,calendar,closes=context()
    need(shutil.disk_usage(HERE).free>=CAP["reserve"]+CAP["output"],"free disk and output room")
    if a.phase=="stat":
        print(json.dumps(dict(pid=os.getpid(),source_io=0,readset=planpin,groups=13,caps=CAP)))
        return
    out=HERE/"prepared"
    out.mkdir()
    print(json.dumps(dict(pid=os.getpid(),stage="bucket08_narrow_preparation_only",caps=CAP)),flush=True)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    expected=defaultdict(dict)
    for n,v in idx["observations"].items():
        for w in v["windows"]:
            rg=w["source_group"]
            need(int(n) not in expected[rg],"unique A73 geometric ref")
            expected[rg][int(n)]=(w["rows"],date.fromisoformat(w["day_start"]),date.fromisoformat(w["day_end"]))
    canonical=set(plan["source_native_retained_elsewhere"])
    rows=[]
    geom=Counter()
    state=Counter()
    raw_native_range=defaultdict(Counter)
    chunks=[]
    with (out/"read_ledger.jsonl").open("x",encoding="utf-8") as ledger:
        def event(x):
            chunks.append(x)
            ledger.write(json.dumps(x,separators=(",",":"))+"\n");ledger.flush()
        for g,raw in read_quote(core,plan["pin"],plan["footer_span"],plan["groups"],COLUMNS,CAP["body"],event,prior):
            rg=g["rg"]
            cols={c:raw[c].to_pylist() for c in COLUMNS}
            pid=cols["permaticker"];dt=cols["date"]
            over=grouped_geometry(pid,dt,canonical)
            need(over==expected[rg],"independent A73 group/native/date count differs")
            geom.update(groups=1,overlap_rows=sum(x[0] for x in over.values()),native_frames=len(over))
            for i,(n,d) in enumerate(zip(pid,dt,strict=True)):
                if type(n) is not int or n<=0 or n%64!=8:
                    lane="UNRESOLVED_NATIVE_OR_BUCKET"
                elif d is None:
                    lane="UNRESOLVED_SOURCE_DATE"
                elif d<START:
                    lane="PRE_RANGE"
                elif d>END:
                    lane="AFTER_2025"
                elif n in canonical:
                    state["A73_CANONICAL_RECONCILED"]+=1
                    continue
                else:
                    lane="PROVIDER_ONLY_IN_HISTORICAL_RANGE"
                state[lane]+=1
                if type(n) is int and n>0:
                    raw_native_range[n][lane]+=1
                if lane in ("PRE_RANGE","AFTER_2025"):
                    continue
                flag,clock,si=quality(cols["closeadj"][i],cols["field_issue_mask"][i],d,cols["available_at"][i],calendar,closes)
                if lane!="PROVIDER_ONLY_IN_HISTORICAL_RANGE":
                    final="HELD_SCOPE_UNRESOLVED"
                elif flag=="VALID_CLOSEADJ" and clock=="EXACT_NEXT_XNAS_CLOSE":
                    final="USABLE_CLOSEADJ_ENDPOINT"
                elif flag=="UNKNOWN_MASK" or clock in ("UNKNOWN_DATE","UNKNOWN_MODEL_CLOCK","CLOCK_MISMATCH"):
                    final="HELD_FIELD_OR_CLOCK_UNRESOLVED"
                else:
                    final="KNOWN_EXCLUDED_PRICE_ENDPOINT"
                rows.append(dict(permaticker=n,date=d,closeadj=cols["closeadj"][i],
                    field_issue_mask=cols["field_issue_mask"][i],assumed_available_at=cols["available_at"][i],
                    source_row_id=cols["source_row_id"][i],carrier_ordinal=g["file_row_start"]+i,source_rg=rg,
                    row_offset=i,scope=lane,field_quality=flag,clock_quality=clock,session_ordinal=si,endpoint_state=final))
            need(core.rss()<=CAP["rss"],"RSS measured after group")
            print(json.dumps(dict(group=rg,complete=True,rows=len(raw),peak_RSS=core.rss())),flush=True)
    need(sum(state.values())==814741 and geom["overlap_rows"]==state["A73_CANONICAL_RECONCILED"]==790079,
         "full independent primary partition")
    need(sum(r["bytes"] for r in chunks if r["phase"]=="pages")==CAP["body"] and sum(r["bytes"] for r in chunks if r["phase"]=="footer")==CAP["footer"]
         and sum(r["phase"]=="open" for r in chunks)==1,"exact terminal source read domains")
    ordered,classes,ext,months=attach_prior(rows)
    unknown=[x for x in rows if x["scope"]!="PROVIDER_ONLY_IN_HISTORICAL_RANGE"]
    prior_keys={"prior_ordinal":None,"prior_date":None,"prior_is_adjacent_session":False}
    ready_rows=[dict(r,actual_available_at=None,actual_published_at=None) for r in ordered]
    ready_rows.extend(dict(r,**prior_keys,actual_available_at=None,actual_published_at=None) for r in unknown)
    schema=pa.schema([("permaticker",pa.int64()),("date",pa.date32()),("closeadj",pa.float64()),
      ("field_issue_mask",pa.uint16()),("assumed_available_at",pa.timestamp("ns",tz="UTC")),
      ("source_row_id",pa.int64()),("carrier_ordinal",pa.int64()),("source_rg",pa.int16()),("row_offset",pa.int32()),
      ("scope",pa.string()),("field_quality",pa.string()),("clock_quality",pa.string()),("session_ordinal",pa.int32()),
      ("endpoint_state",pa.string()),("prior_ordinal",pa.int64()),("prior_date",pa.date32()),("prior_is_adjacent_session",pa.bool_()),
      ("actual_available_at",pa.timestamp("ns",tz="UTC")),("actual_published_at",pa.timestamp("ns",tz="UTC"))])
    result=pa.Table.from_pylist(ready_rows,schema=schema)
    pq.write_table(result,out/"complement.parquet",compression="zstd")
    owned=pq.read_table(out/"complement.parquet",use_threads=False)
    need(owned["actual_available_at"].null_count==len(owned)==owned["actual_published_at"].null_count
         and owned.equals(result),"owned prepared typed endpoint readback")
    by_native=save(out/"class_census.json",dict(in_scope=classes,primary_scope_counts=dict(state),extension_counts=ext,
        month_census=months,prior_source_role="Actual last observed row before 2021 per resolved native class; no return computed.",
        unretained_2021plus_is_exact_within_pinned_typed08=True,formula_calls=0,effects=False))
    outpins={x.name:pin(x) for x in sorted(out.iterdir())}
    need(sum(x["bytes"] for x in outpins.values())<=CAP["output"] and core.rss()<=CAP["rss"] and
         shutil.disk_usage(HERE).free>=CAP["reserve"],"bounded prepared output and resource readback")
    ready=save(out/"READY.json",dict(status="BETA08_NARROW_OVERLAP_AND_COMPLEMENT_INPUT_READY",
        pins=outpins,once_readset=planpin,observed=dict(state),known_overlap_geometry=dict(geom),
        known_overlap_source_column_hashes=78,independently_matched_header_footer_transfers=3,
        actual_source_open_count=1,actual_body_bytes=CAP["body"],actual_footer_bytes=CAP["footer"],pid=os.getpid(),
        rss_bytes=core.rss(),arrow_threads=[pa.cpu_count(),pa.io_thread_count()],truth_clock_unknown=True,
        complement_classes=len(classes),complement_rows=len(ordered),extension_classes=sum(bool(x["extension_rows"]) for x in classes),
        extension_counts=ext,formula_calls=0,daily_returns=0,market_tail_statistics=0,labels=0,effects=False))
    print(json.dumps(ready,ensure_ascii=False),flush=True)

if __name__=="__main__":
    main()
