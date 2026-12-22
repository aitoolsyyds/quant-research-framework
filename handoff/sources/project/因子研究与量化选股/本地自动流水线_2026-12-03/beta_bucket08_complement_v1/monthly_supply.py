"""Shared month-partitioned raw operands for the native V2 market and target histories.

A separate authorized scheduler can call collect_bucket and commit_months. This
module exposes a library interface only. It has no tail or OLS call.

"""
from datetime import date
from hashlib import sha256
import gzip
import json
from pathlib import Path
import shutil

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from narrow_quote import need,read_quote

START=date(1997,12,31)
NEW=date(2021,1,1)
END=date(2025,12,31)
SOURCE_COLS=("permaticker","date","closeadj","field_issue_mask","available_at","source_row_id")
ATOM_NAMES=("native","day","closeadj","issue_mask","model_at","source_ordinal","carrier_ordinal")
ATOM_SCHEMA=pa.schema([("native",pa.int64()),("day",pa.date32()),("closeadj",pa.float64()),
    ("issue_mask",pa.uint16()),("model_at",pa.timestamp("ns",tz="UTC")),
    ("source_ordinal",pa.int64()),("carrier_ordinal",pa.int64())])
CACHE_COLS=("native_security_id","date","closeadj","field_issue_mask","assumed_available_at",
            "source_row_id","carrier_physical_ordinal")
EXACT08="37f67c6a311b76d31c14d18520bdd5a5d608f0426d6e3e67f90a56ce29c26dd1"
PART_CAP=128<<20
MIN_DISK=8<<30
MEMORY=1<<30


def whole(ref,bytes_cap):
    path=Path(ref["path"])
    before=path.stat()
    need(path==path.resolve() and before.st_size==ref["bytes"] and 0<before.st_size<=bytes_cap,"exact local cache input")
    with path.open("rb") as f:
        raw=f.read(before.st_size+1)
    after=path.stat()
    need((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
         (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns) and
         len(raw)==ref["bytes"] and sha256(raw).hexdigest()==ref["sha256"],"exact once cache input SHA/stat")
    return raw


def atomize(table,start=None):
    if start is not None:
        columns=[*table.select(SOURCE_COLS).columns,pa.array(np.arange(start,start+len(table),dtype=np.int64))]
    else:
        columns=list(table.select(CACHE_COLS).columns)
    need(len(columns)==len(ATOM_NAMES),"complete operand roles")
    return pa.Table.from_arrays(columns,schema=ATOM_SCHEMA)


def collect_bucket(core, spec, event):
    """Bounded source-once projection. The caller supplies an explicitly adopted plan row."""
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    selected=[]
    if spec["route"]=="D62_LOCAL_TYPED_SIX_COLS_ONCE":
        need(spec["bucket"]!=8,"08 original already complete; cannot reread")
        for group,table in read_quote(core,spec["pin"],spec["footer"],spec["groups"],SOURCE_COLS,spec["body_bytes"],event):
            selected.append(atomize(table,group["file_row_start"]))
            need(core.rss()<=MEMORY,"measured memory after typed group")
    elif spec["route"]=="A73_OWNED_CACHE_FULL_FILES_ONCE_08":
        need(spec["bucket"]==8 and spec["complement"]["sha256"]==EXACT08
            and spec["complement_class_count"]==0,"exact complement and adopted cache")
        closure=json.loads(gzip.decompress(whole(spec["cache08_plan"],4<<20)))
        members=closure["parts"]
        need(closure["bucket"]==8 and len(members)==13 and len({p["pin"]["path"] for p in members})==13,
             "known cache files and one-open whitelist")
        remaining=spec["cache_one_read_upper_bytes"]
        for part in members:
            raw=whole(part["pin"],remaining)
            remaining-=len(raw)
            event(dict(phase="frozen_cache_single_buffer",path=part["pin"]["path"],bytes=len(raw),
                       sha256=part["pin"]["sha256"]))
            reader=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False)
            for g in part["groups"]:
                table=reader.read_row_group(g["rg"],columns=list(CACHE_COLS),use_threads=False)
                need(len(table)==g["expected_rows"] and set(table["native_security_id"].to_pylist())=={g["native"]},
                     "selected frozen A73 group native and length")
                selected.append(atomize(table))
            need(core.rss()<=MEMORY,"measured memory after owned cache part")
        need(remaining==0,"exact A73 existing cache one-buffer IO")
    else:
        raise ValueError("unrecognized future route")
    need(selected and sum(x.nbytes for x in selected)<128<<20,"bounded Arrow input carrier")
    return pa.concat_tables(selected)


def partition(raw,bucket,dates):
    """By native/date, retain current and previous raw observations.

    Output daily groups begin in Jan 2021. Old price rows are consulted only as
    actual predecessors. Monthly rows use last observed close, never a made-up
    calendar-end value or an earlier substitute for a bad final observation.
    """
    keys=raw["native"].combine_chunks().to_numpy(zero_copy_only=False)
    days=raw["day"].combine_chunks().to_numpy(zero_copy_only=False)
    ords=raw["carrier_ordinal"].combine_chunks().to_numpy(zero_copy_only=False)
    native_ok=np.isfinite(keys)&(keys>0)&(np.mod(np.where(np.isfinite(keys),keys,0),64)==bucket)
    unknown=raw.filter(pa.array(~native_ok|np.isnat(days)|~np.isfinite(ords)|(ords<0)))
    inrange=native_ok & ~np.isnat(days) & np.isfinite(ords)&(ords>=0)&(days>=np.datetime64(START))&(days<=np.datetime64(END))
    part=raw.filter(pa.array(inrange)).sort_by([("native","ascending"),("day","ascending"),("carrier_ordinal","ascending")]).combine_chunks()
    pos=part["native"].to_numpy()
    dateaxis=part["day"].to_numpy()
    n=len(part)
    same=np.r_[False,pos[1:]==pos[:-1]] if n else np.empty(0,dtype=bool)
    dups=bool(np.any((dateaxis[1:]==dateaxis[:-1])&same[1:]))
    need(not dups,"duplicate native-date; retain bucket as unresolved and inspect source")
    extension=dateaxis>=np.datetime64(NEW)
    months=dateaxis.astype("datetime64[M]")
    daily=part.filter(pa.array(extension))
    previous=np.maximum(np.arange(n)-1,0)
    pidx=pa.array(previous, mask=~same)
    prev=part.take(pidx)
    pdate=prev["day"].to_numpy()
    xs=np.array(dates,dtype="datetime64[D]")
    indexes=np.searchsorted(xs,dateaxis)
    pindexes=np.searchsorted(xs,pdate)
    candidate=np.isin(dateaxis,xs)&np.isin(pdate,xs)&same
    adjacent=candidate&(indexes==pindexes+1)
    daily_prev=prev.filter(pa.array(extension))
    for f in ("day","closeadj","issue_mask","model_at","source_ordinal","carrier_ordinal"):
        daily=daily.append_column("prior_"+f,daily_prev[f])
    daily=daily.append_column("adjacent_XNAS_sessions",pa.array(adjacent[extension]))
    daily=daily.append_column("month",pa.array(months[extension].astype(str).tolist(),pa.string()))
    # Never truncate observed rows based on field readiness or current output eligibility.
    end=np.r_[~same[1:]|(months[1:]!=months[:-1]),True] if n else np.empty(0,dtype=bool)
    endpoints=part.filter(pa.array(end))
    epmonth=months[end]
    epnative=pos[end]
    epsame=np.r_[False,epnative[1:]==epnative[:-1]] if len(epnative) else np.empty(0,dtype=bool)
    old=endpoints.take(pa.array(np.maximum(np.arange(len(endpoints))-1,0),mask=~epsame))
    monthly=endpoints
    for f in ("day","closeadj","issue_mask","model_at","source_ordinal","carrier_ordinal"):
        monthly=monthly.append_column("prior_"+f,old[f])
    adjacent_month=epsame & (epmonth==np.roll(epmonth,1)+np.timedelta64(1,"M"))
    monthly=monthly.append_column("adjacent_observed_calendar_months",pa.array(adjacent_month))
    monthly=monthly.append_column("month",pa.array(epmonth.astype(str).tolist(),pa.string()))
    monthly=monthly.filter(pa.array(epmonth>=np.datetime64("2021-01")))
    return daily,monthly,unknown


def commit_months(daily,monthly,unknown,dest,*,bucket):
    """Write final immutable input-part commits from one bucket, then publish READY."""
    need(type(bucket) is int and 0<=bucket<64 and not dest.exists() and
         shutil.disk_usage(dest.parent).free>=MIN_DISK+PART_CAP,"fresh bounded output and bucket")
    dest.mkdir()
    bins={}
    used=0
    def write(name,t):
        nonlocal used
        file=dest/name
        pq.write_table(t,file,compression="zstd")
        size=file.stat().st_size
        need(used+size<=PART_CAP and shutil.disk_usage(dest).free>=MIN_DISK,"prepared month output cap")
        used+=size
        bins[name]={"path":str(file),"bytes":size,"rows":len(t),"sha256":sha256(file.read_bytes()).hexdigest()}
    allmonths=[f"{y}-{m:02}" for y in range(2021,2026) for m in range(1,13)]
    have=set(daily["month"].to_pylist())|set(monthly["month"].to_pylist())
    need(have<=set(allmonths),"no pre-2021 outputs from this path")
    for m in allmonths:
        chunk=daily.filter(pc.equal(daily["month"],m))
        if len(chunk):
            write(f"market_{m}.parquet",chunk)
    write("target_observed_months.parquet",monthly)
    write("unresolved_class_or_date.parquet",unknown)
    raw=json.dumps(dict(bucket=bucket,input_parts=bins,month_axis=allmonths,formula_calls=0,tail_values=0,effects=False),
                    sort_keys=True).encode()
    with (dest/"READY.json").open("xb") as f:
        f.write(raw)
    return bins


def shared_month_index(receipts, plan, expected_buckets=tuple(range(64))):
    """Make a completeness-checked dispatch index without reading price bodies.

    Any subset is an artificial/diagnostic check. The full native market is
    available for a later run only after all 64 bucket receipts are bound.
    """
    planned=plan["new_spool_months"]
    old=plan["old_tail"]["months"]
    need(len(old)==277 and len(planned)==60 and len(set(old+planned))==337 and
         old[-1]=="2020-12" and planned[0]=="2021-01","stable ordered old/new split")
    need(set(receipts)==set(expected_buckets) and
         len(receipts)==len(expected_buckets),"complete declared bucket set")
    out=dict(months={m:[] for m in planned}, observed_target_buckets=[], unresolved_buckets=[],
             reused_months=old, market_domains_complete=False,
             full64_bucket_receipts=tuple(expected_buckets)==tuple(range(64)),
             tail_computed=False,effects=False)
    for bucket in sorted(receipts):
        r=receipts[bucket]
        need(r["bucket"]==bucket and r["month_axis"]==planned and r["formula_calls"]==0 and
             r["tail_values"]==0,"same shared-input scope and time axis")
        members=r["input_parts"]
        out["observed_target_buckets"].append(dict(bucket=bucket,state="OBSERVED_MONTHS",
                                                    ref=members["target_observed_months.parquet"]))
        out["unresolved_buckets"].append(dict(bucket=bucket,ref=members["unresolved_class_or_date.parquet"]))
        for name,p in members.items():
            if name.startswith("market_"):
                month=name.removeprefix("market_").removesuffix(".parquet")
                need(month in out["months"] and p["rows"]>0,"new market data only")
                out["months"][month].append(dict(bucket=bucket,ref=p))
    return out
