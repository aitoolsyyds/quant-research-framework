"""Source-once staging of Beta's post-2020 price inputs. No tail or factor math."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import date,datetime,timezone
from hashlib import sha256
import gzip
import io
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
BASE=HERE.with_name("beta_bucket08_complement_v1")
HISTORY=HERE.with_name("history2_shared_201001_v1")
XREF=HERE.with_name("other39_cross26_reference_v1")
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import CTL, NUM, doc, load, pin, read
sys.path.insert(0,str(BASE))
from monthly_supply import (MEMORY,MIN_DISK,PART_CAP,collect_bucket,commit_months,
                            partition,shared_month_index)
from prepare import quality

EXACT_PLAN="b6cf2447c33ae408c8cb0bc67d416369cbe7d1d00730b742ce2d9f2f2988c4e1"
BASE_READY="96be5e806fca7367567e20254031c66351b9fd0fddb19900137a2b30b92b762f"
TOTAL=616949966
TRIAL=0
START=date(1997,12,31)
NEW=date(2021,1,1)
END=date(2025,12,31)
ACT=pa.timestamp("ns",tz="UTC")


def need(ok,why):
    if not ok:
        raise ValueError(why)


def obj(raw):
    return json.loads(raw)


def write(path,x):
    data=json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()+b"\n"
    with path.open("xb") as f:
        f.write(data)
    return pin(path,data)


def setup():
    prior=pin(BASE/"READY.json")
    need(prior["sha256"]==BASE_READY,"frozen prior control")
    m=doc(doc(prior)["manifest"])["members"]
    for f in ("monthly_supply.py","narrow_quote.py","prepare.py"):
        need(pin(BASE/f)==m[f],"frozen runtime code")
    planpin=m["FULL_337_MONTH_INPUT_PLAN.json"]
    need(planpin["sha256"]==EXACT_PLAN,"frozen production readset")
    plan=doc(planpin)
    cap=sum(x.get("cache_one_read_upper_bytes",x.get("body_bytes",0)+x.get("footer_bytes",0))
            for x in plan["buckets"])
    need(cap==TOTAL and [r["bucket"] for r in plan["buckets"]]==list(range(64)),"full exact source bound")
    months=doc(m["NEW_MONTH_CLOCKS.json"])
    need(months["input_plan"]==planpin and sorted(months["new_months"])==plan["new_spool_months"],
        "frozen market month model times")
    c=list(csv.DictReader(io.StringIO(gzip.decompress(read(months["calendar"])).decode())))
    days=[date.fromisoformat(r["session_date"]) for r in c]
    times=[datetime.fromisoformat(r["close"]) for r in c]
    need(days==sorted(set(days)) and times[-1].utcoffset() is not None,"accepted XNAS calendar")
    root=doc(pin(CTL/"财报162全历史资格轴与首月事前样本中控冻结_v1.json"))
    with np.load(io.BytesIO(read(root["axis"])),allow_pickle=False) as a:
        p=a["periods"]
        i=np.flatnonzero(p>="202101")
        expected=[s.replace("-","") for s in plan["new_spool_months"]]
        need(p[i].tolist()==expected,"same approved 60 target decision months")
        ids=a["ids"]
        masks={name:np.unpackbits(a[name][i],axis=1,count=len(ids),bitorder="little").astype(bool)
               for name in ("next_session_eligible","next_session_unknown")}
    e,u=masks.values()
    need(not (e&u).any(),"target eligible and unknown disjoint")
    union=set(map(int,ids[e.any(axis=0)]))
    mask_rows=[dict(month=x,eligible=int(e[j].sum()),unknown=int(u[j].sum()),
               signal=months["new_months"][x]["Nasdaq_target_signal_at"],
               actual_available_at=None,actual_published_at=None) for j,x in enumerate(plan["new_spool_months"])]
    target=dict(rows=mask_rows,axis=root["axis"],unique_target_natives=len(union),
                target_keys=int(e.sum()),actual_available_at=None,actual_published_at=None)
    oldmeta=doc(pin(XREF/"first_bucket44_readset_v1/READSET_READY.json"))
    known=[{k:v for k,v in x.items() if k!="actual_bytes"}|{"bytes":x["actual_bytes"]} for x in oldmeta["metadata_reads"]]
    d79=doc(pin(NUM/"D_历史69节点真实供给接入_v79/provider_plan.json"))
    needle=next(v for k,v in d79["public_code"].items() if k.endswith("materialize.py"))
    need(needle["sha256"]=="f6fac6d4d92129e6c04b89969397e92f48151f667a7435bec8d7730927143515","exact reused original range reader")
    core=load(needle,"_beta_shared_range")
    return planpin,plan,core,known,days,times,(target,union)


def tally(events):
    return dict((f,sum(e["bytes"] for e in events if e["phase"]==f))
                for f in ("pages","footer","frozen_cache_single_buffer"))


def prior_context(b,known,spec):
    idxref,complete_ref=known[2*b:2*b+2]
    idx,complete=doc(idxref),doc(complete_ref)
    need(idx["run_id"]==complete["run_id"],"prepared cache metadata scope")
    if b==8:
        return idx,complete,None,[idxref,complete_ref]
    f=Path(idxref["path"]).with_name("source_read_ledger.json")
    oldref=pin(f)
    old=doc(oldref)
    need(old["run_id"]==idx["run_id"] and old["source"]["path"]==spec["pin"]["path"]
         and old["source"]["opens"]==1,"same snapshot and independent producer ledger")
    s=Path(spec["pin"]["path"]).stat()
    need(s.st_size==spec["pin"]["bytes"] and s.st_mtime_ns==spec["pin"]["mtime_ns"],
         "same frozen D62 source stat; actual compressed ranges separately compare old SHA")
    oldpins={(e["offset"],e["bytes"]):e["sha256"] for e in old["source"]["events"]}
    need(len(oldpins)==len(old["source"]["events"]),"prior ledger non-overlap events")
    return idx,complete,oldpins,[idxref,complete_ref,oldref]


def view_quality(raw,days,times):
    cal=np.array(days,dtype="datetime64[D]")
    stamps=np.array([np.datetime64(x.astimezone(timezone.utc).replace(tzinfo=None),"ns")
                     for x in times],dtype="datetime64[ns]")
    day=raw["day"].combine_chunks().to_numpy(zero_copy_only=False)
    curr=raw["model_at"].combine_chunks().to_numpy(zero_copy_only=False)
    pr=raw["closeadj"].combine_chunks().to_numpy(zero_copy_only=False)
    mask=raw["issue_mask"].combine_chunks().to_numpy(zero_copy_only=False)
    i=np.searchsorted(cal,day)
    sx=np.minimum(i,len(cal)-1)
    ix=np.minimum(i+1,len(cal)-1)
    calendar_good=(i<len(cal)-1)&(cal[sx]==day)&~np.isnat(day)
    clock=calendar_good&~np.isnat(curr)&(curr==stamps[ix])
    good_mask=np.isfinite(mask)
    mask_int=np.where(good_mask,mask,0).astype(np.uint16)
    good_price=np.isfinite(pr)&(pr>0)
    q=good_mask&((mask_int&800)==0)&good_price
    return dict(endpoints=len(raw),modeled_next_close=int(clock.sum()),
        usable_closeadj_price_endpoints=int((q&clock).sum()),incomplete_clock_or_date=int((~clock).sum()),
        source_null_quality_masks=int((~good_mask).sum()),non_positive_nonfinite_or_null_closeadj=int((~good_price).sum()),
        closeadj_quality_mask_nonzero=int((good_mask&((mask_int&800)!=0)).sum()),
        actual_published_at=None,actual_available_at=None)


def geometry(raw,spec,idx,complete):
    b=spec["bucket"]
    if b==8:
        # D08's separate source pass proved no complement. Exact cache frame
        # natives/row counts and whole-file SHA are checked in collect_bucket.
        base=doc(spec["complement"])
        need(base["complement_rows"]==0 and base["actual_source_open_count"]==1,"proven 08 closure")
        return dict(prior_geometry="A73 exact candidate source and approved planned cache frames",
                    unresolved_prior_native_count=0)
    parts=spec["groups"]
    ords=raw["carrier_ordinal"].combine_chunks().to_numpy()
    rg=np.array([g["rg"] for g in parts],dtype=np.int16)
    starts=np.array([g["file_row_start"] for g in parts],dtype=np.int64)
    p=np.searchsorted(starts,ords,side="right")-1
    a=raw.select(("native","day")).append_column("source_group",pa.array(rg[p]))
    keep=pc.and_kleene(pc.greater_equal(a["day"],START),pc.less_equal(a["day"],END))
    a=a.filter(pc.fill_null(keep,False))
    primary=a.group_by(["native","source_group"],use_threads=False).aggregate([("day","count"),("day","min"),("day","max")])
    current={(x["native"],x["source_group"]):(x["day_count"],x["day_min"].isoformat(),x["day_max"].isoformat())
             for x in primary.to_pylist() if type(x["native"]) is int and x["native"]>0 and x["native"]%64==b}
    before={}
    for role in ("observations","provider_only_observations"):
        for native,row in idx.get(role,{}).items():
            for w in row["windows"]:
                key=(int(native),w["source_group"])
                need(key not in before,"nonoverlapping prior native geometry")
                before[key]=(w["rows"],w["day_start"],w["day_end"])
    extra=current.keys()-before.keys();loss=before.keys()-current.keys()
    different=[k for k in before.keys()&current.keys() if before[k]!=current[k]]
    need(not extra and not loss and not different,
         ("old cache role geometry differs",len(extra),len(loss),len(different)))
    return dict(prior_geometry="matched independent producer exact RG/native/count/min/max for canonical and provider-only",
                physical_native_group_matches=len(before),in_window_rows=sum(q[0] for q in current.values()),
                provider_only_classes=len(idx.get("provider_only_observations",{})),
                unresolved_prior_native_count=len(idx.get("native_coverage_unresolved",[])),
                old_blocking=bool(idx.get("blocking_input_issues")),
                old_clock_unknown=idx.get("unknown_assumed_clocks",0))


def compare_current(raw,output):
    source=raw.select(["carrier_ordinal","native","day","closeadj","issue_mask","model_at","source_ordinal"])
    carrier=source["carrier_ordinal"].combine_chunks().to_numpy()
    key=output["carrier_ordinal"].combine_chunks().to_numpy()
    order=np.argsort(carrier)
    at=np.searchsorted(carrier[order],key)
    need(len(np.unique(carrier))==len(carrier) and (at<len(carrier)).all(),"exact carrier ordinal identity")
    selected=source.take(pa.array(order[at]))
    cols=list(source.column_names)
    need(selected.combine_chunks().equals(output.select(cols).combine_chunks()),"month or market output raw leaf mismatch")
    return len(key)


def audit_seam(raw,daily,monthly,days,times):
    native_rows=defaultdict(list)
    # Independent parcel reconstruction: only classes appearing in the first
    # extension month need extensional check against the all-history raw tape.
    jan=monthly.filter(pc.equal(monthly["month"],"2021-01"))
    targets={int(x) for x in jan["native"].to_pylist()}
    tiny=raw.filter(pc.is_in(raw["native"],value_set=pa.array(sorted(targets),type=pa.int64())))
    tiny=tiny.filter(pc.less_equal(tiny["day"],date(2021,1,31)))
    for r in tiny.select(["native","day","carrier_ordinal","closeadj","issue_mask","model_at"]).to_pylist():
        if r["day"] is not None and START<=r["day"]:
            native_rows[r["native"]].append(r)
    for ns in native_rows.values():
        ns.sort(key=lambda x:x["day"])
    first=daily.filter(pc.equal(daily["month"],"2021-01"))
    leading={}
    for r in first.to_pylist():
        leading.setdefault(r["native"],r)
    matched=Counter()
    periods={d:i for i,d in enumerate(days)}
    for r in jan.to_pylist():
        ns=native_rows[r["native"]]
        old=[q for q in ns if q["day"]<NEW]
        first_r=leading[r["native"]]
        now=[q for q in ns if q["day"]>=NEW]
        need(now[-1]["carrier_ordinal"]==r["carrier_ordinal"] and first_r["carrier_ordinal"]==now[0]["carrier_ordinal"],
             "January independent last and first quote")
        p=old[-1] if old else None
        need(r["prior_carrier_ordinal"]==(p["carrier_ordinal"] if p else None)
             and first_r["prior_carrier_ordinal"]==r["prior_carrier_ordinal"],"2020/2021 own predecessor identity")
        if p is not None:
            need(r["prior_closeadj"]==p["closeadj"] and r["prior_day"]==p["day"]
                 and r["prior_model_at"]==p["model_at"] and r["prior_issue_mask"]==p["issue_mask"],
                 "2020/2021 predecessor role value, quality or clock")
            prev=periods.get(p["day"]);cur=periods.get(first_r["day"])
            need(first_r["adjacent_XNAS_sessions"]==(prev is not None and cur is not None and cur==prev+1),
                 "XNAS discrete seam relation")
            need(r["adjacent_observed_calendar_months"]==(p["day"].year==2020 and p["day"].month==12),
                 "observed calendar-month seam relation")
            matched["has_predecessor"]+=1
            matched["exact_December_model_prev"]+=quality(p["closeadj"],p["issue_mask"],p["day"],p["model_at"],days,times)[1]=="EXACT_NEXT_XNAS_CLOSE" and p["day"].month==12 and p["day"].year==2020
        else:
            matched["no_earlier_observed_row"]+=1
        matched["first_and_final_January_observation"]+=1
    return dict(matched)


def actual_null(table):
    return table.append_column("actual_published_at",pa.nulls(len(table),type=ACT)).append_column(
        "actual_available_at",pa.nulls(len(table),type=ACT))


def execute(setup_values,b):
    planpin,plan,core,known,days,times,(target,ids)=setup_values
    parent=HERE/"buckets"
    parent.mkdir(exist_ok=True)
    folder=parent/f"b{b:02d}"
    need(shutil.disk_usage(parent).free>=MIN_DISK+PART_CAP,"free disk before reading")
    folder.mkdir()
    write(folder/"STARTED.json",dict(bucket=b,pid=os.getpid(),plan=planpin,status="REAL_PREPARATION_ONLY"))
    spec=plan["buckets"][b]
    idx,complete,old,pins=prior_context(b,known,spec)
    entries=[]
    with (folder/"read_ledger.jsonl").open("x",encoding="utf-8") as log:
        def event(e):
            entries.append(e)
            log.write(json.dumps(e,separators=(",",":"))+"\n");log.flush()
            if old is not None and e["phase"] in ("pages","footer"):
                need(old.get((e["offset"],e["bytes"]))==e["sha256"],"prior independent A73/D74 compressed byte hash mismatch")
        raw=collect_bucket(core,spec,event)
    stats=tally(entries)
    if b==8:
        need(stats==dict(pages=0,footer=0,frozen_cache_single_buffer=spec["cache_one_read_upper_bytes"]) and
             len(entries)==13 and len({e["path"] for e in entries})==13,"08 owns cache only, one open per member")
    else:
        need(stats==dict(pages=spec["body_bytes"],footer=spec["footer_bytes"],frozen_cache_single_buffer=0)
             and sum(x["phase"]=="open" for x in entries)==1
             and sum(x["phase"]=="pages" for x in entries)==6*len(spec["groups"]),
             "exact frozen single-open source six columns")
    q0=geometry(raw,spec,idx,complete)
    d,m,u=partition(raw,b,days)
    pred=audit_seam(raw,d,m,days,times)
    need(q0["unresolved_prior_native_count"]==0 and not q0.get("old_blocking",False),
         "prepared market identity/cutoff domain unresolved")
    need(len(u)==0,"new unresolved native/date or physical locator rows")
    q= view_quality(d,days,times)
    need(q["incomplete_clock_or_date"]==0 and q["source_null_quality_masks"]==0,
         "new unresolved market time or field-role masks")
    market=compare_current(raw,d)
    monthly=compare_current(raw,m)
    limited=m.filter(pc.is_in(m["native"],value_set=pa.array(sorted(n for n in ids if n%64==b),type=pa.int64())))
    # Physical market denominator keeps all native classes; the observed target
    # history is narrowed only by the entire 60-month authorized target union.
    scopes=dict(market_dated_rows=market,market_classes=len(pc.unique(d["native"])),
          native_observed_month_rows=monthly, formal_target_history_rows=len(limited),
          formal_target_history_classes=len(pc.unique(limited["native"])),unresolved_rows=len(u))
    del raw,m
    outputs=commit_months(actual_null(d),actual_null(limited),actual_null(u),folder/"parts",bucket=b)
    for file in outputs.values():
        meta=pq.read_metadata(file["path"])
        need(meta.num_rows==file["rows"] and "actual_available_at" in meta.schema.names
             and "actual_published_at" in meta.schema.names,"new spool output footer/readback")
    peak=core.rss()
    need(peak<=MEMORY and sum(x["bytes"] for x in outputs.values())<=PART_CAP
         and shutil.disk_usage(folder).free>MIN_DISK,"terminal memory/disk/output limits")
    return write(folder/"READY.json",dict(status="BUCKET_STAGED_INPUT_COMMITTED",bucket=b,plan=planpin,
        pins=pins,read_ledger=pin(folder/"read_ledger.jsonl"),parts=pin(folder/"parts/READY.json"),
        source=stats,outputs_bytes=sum(x["bytes"] for x in outputs.values()),rss_peak_bytes=peak,
        io_cpu_threads=[pa.io_thread_count(),pa.cpu_count()],geometry=q0,known_source_hash_matches=len(entries)-1 if b!=8 else len(entries),
        role_scope=scopes,quality=q,seam=pred,actual_available_at=None,actual_published_at=None,
        old_month_value_reads=0,tail_calls=0,labels=0,effects=False))


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("phase",choices=("stat","trial","remaining"))
    a=ap.parse_args()
    s=setup()
    if a.phase=="stat":
        prior_context(TRIAL,s[3],s[1]["buckets"][TRIAL])
        print(json.dumps(dict(total=TOTAL,trial=TRIAL,readset=s[0],typed_ready_control_only=True,
                             free=shutil.disk_usage(HERE).free,actual_market_pages=0),ensure_ascii=False))
        return
    if a.phase=="trial":
        r=execute(s,TRIAL)
        print(json.dumps(r,ensure_ascii=False),flush=True)
        return
    # Any interrupted started bucket is retained and never automatically retried.
    root=HERE/"buckets"
    trial=root/"b00/READY.json"
    exit_p=HERE/"trial_exit.txt"
    need(exit_p.read_text().strip()=="0","native representative success required")
    r=doc(pin(trial))
    need(r["status"]=="BUCKET_STAGED_INPUT_COMMITTED" and r["plan"]==s[0] and r["bucket"]==TRIAL
         and r["seam"]["first_and_final_January_observation"]>0 and r["rss_peak_bytes"]<=MEMORY,
         "representative outputs and exact budget/roles/seam")
    failures=[]
    for b in range(1,64):
        folder=root/f"b{b:02d}"
        if folder.exists():
            try:
                end=doc(pin(folder/"READY.json"))
                need(end["plan"]==s[0] and end["bucket"]==b and end["status"]=="BUCKET_STAGED_INPUT_COMMITTED","prior safe receipt")
            except Exception as exc:
                failures.append(dict(bucket=b,pending_unverified=True,failure=str(exc)))
            continue
        try:
            result=execute(s,b)
            j=doc(result)
            print(json.dumps(dict(bucket=b,source_bytes=sum(j["source"].values()),outputs_bytes=j["outputs_bytes"],peak=j["rss_peak_bytes"]),ensure_ascii=False),flush=True)
        except Exception as exc:
            failures.append(dict(bucket=b,failure=str(exc),trace=traceback.format_exc()))
            if folder.exists():
                write(folder/"FAILED.json",failures[-1])
            print(json.dumps(dict(bucket=b,failed=str(exc)),ensure_ascii=False),flush=True)
            if core_memory(s)>MEMORY or shutil.disk_usage(HERE).free<MIN_DISK+PART_CAP:
                break
    results={}
    for path in sorted(root.glob("b*/READY.json")):
        x=doc(pin(path));results[x["bucket"]]=x
    if failures or len(results)!=64:
        write(HERE/"PARTIAL.json",dict(completed=sorted(results),failures=failures,
            already_read_source_bytes=sum(sum(z["source"].values()) for z in results.values()),
            no_auto_retry_failed_partial=True,effects=False))
        raise SystemExit(1)
    actual=sum(sum(q["source"].values()) for q in results.values())
    need(actual==TOTAL,"total committed authorized logical source bytes")
    combined=shared_month_index({b:doc(r["parts"]) for b,r in results.items()},s[1])
    need(len(combined["months"])==60 and all(combined["months"].values()),"nonempty new market months")
    index=write(HERE/"MONTH_INPUT_INDEX.json",combined)
    target=write(HERE/"TARGET_SCOPE.json",s[-1][0])
    terminal=write(HERE/"INPUT_READY.json",dict(status="BETA_SHARED_337_MONTH_INPUTS_PREPARED",
       plan=s[0],index=index,target_scope=target,buckets=[pin(root/f"b{i:02d}/READY.json") for i in range(64)],
       market_months_legacy_reused=277,market_months_new_prepared=60,
       source_bytes=actual,old_tail_bodies_opened=0,source_prepare_full_snapshot_scope=True,formula_calls=0,
       tail_statistics=0,labels=0,effects=False))
    print(json.dumps(terminal,ensure_ascii=False),flush=True)


def core_memory(s):
    return s[2].rss()


if __name__=="__main__":
    main()
