"""Bounded Parquet physical scope for 201001. Footer pass has no data reads."""
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import struct
import sys
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent
sys.path.insert(0, str(PREVIOUS))
from common import MIB, doc, frozen_module, publish, read, require, wire  # noqa: E402

PLAN_SOURCE = PREVIOUS / "first_month_readset.json"
WORK = PREVIOUS.parent.parent / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
MODEL_SCOPE = HERE / "scope.json"
ARCHIVE = HERE / "footers.zip"
BUDGET = HERE / "exact_read_budget.json"


def receive():
    scope_pin, scope = doc(MODEL_SCOPE)
    caps = scope["ceilings"]
    pa.set_cpu_count(caps["threads"])
    pa.set_io_thread_count(caps["threads"])
    prev_ready, _ = doc(PREVIOUS/"MONTHLY_OTHER_READY.json")
    prior, first = doc(PLAN_SOURCE, 8*MIB)
    require((prior["sha256"],prev_ready["sha256"]) ==
            (scope["first_month_readset_sha256"],scope["prior_ready_sha256"]), "ORIGINAL_FROZEN_PLAN_DRIFT")
    local = WORK / "A_正式月度61网格与列式原型_v66/local_io.py"
    pin, _ = read(local, MIB)
    require(pin["sha256"] == scope["local_io_sha256"], "FROZEN_IO_DRIFT")
    io = frozen_module("_mom2_v16_d74_scoped_io",pin)
    return scope_pin, scope, first, io


def resource(caps, io):
    require(io.rss() <= caps["rss_bytes"], "RSS_CAP")
    used = sum(p.stat().st_size for p in HERE.rglob("*") if p.is_file())
    require(used <= caps["derived_output_bytes"], "DERIVED_OUTPUT_CAP")
    require(shutil.disk_usage(HERE).free >= caps["disk_reserve_bytes"], "DISK_RESERVE")


def open_saved(path, stat, io):
    path = Path(path)
    require(path.resolve()==path and tuple(stat)==io.identity(path), "INPUT_STAT_DRIFT")
    handle = path.open("rb", buffering=0)
    info = os.fstat(handle.fileno())
    opened = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
    if opened != tuple(stat):
        handle.close()
        raise ValueError("INPUT_STAT_DRIFT_AT_OPEN")
    return handle


def exact(h, n):
    b = h.read(n)
    require(len(b)==n, "PARQUET_SHORT_READ")
    return b


def footer_only(handle, size, cap):
    require(exact(handle,4)==b"PAR1", "PARQUET_HEADER")
    handle.seek(-8,2)
    tail=exact(handle,8)
    require(tail[-4:]==b"PAR1", "PARQUET_TRAILER")
    count=struct.unpack("<I",tail[:4])[0]
    start=size-8-count
    require(start>=4 and count+12<=cap, "PARQUET_FOOTER_CAP")
    handle.seek(start)
    return b"PAR1"+exact(handle,count)+tail, start


def selection(first):
    volume = first["volume_window"]
    volume_columns = volume["columns"]+["volume_purpose_quality_ready","volume_domain_ready"]
    for item in volume["parts"]:
        frame_rows = {f["row_group"]:f["rows_preclip"] for f in item["frames"]}
        require(len(frame_rows)==len(item["frames"]), "VOLUME_FRAME_DUPLICATE")
        yield "volume", item["pin"], sorted(frame_rows), volume_columns, frame_rows
    prices = first["v16_window"]
    for pin in prices["parts"]:
        yield "v16", pin, None, prices["columns"]+["vendor_history_origin"], None


def chunks(md, groups, columns, row_counts, body_end, io):
    names=md.schema.names
    require(len(set(columns))==len(columns) and set(columns)<=set(names), "PROJECTED_COLUMNS_EXACT_MODELED_ROLES")
    if groups is None:
        # The V16 file contains one native-bucket row group. Date/key filtering
        # happens after narrow input projection with its signed physical group.
        groups=list(range(md.num_row_groups))
    indices=[names.index(c) for c in columns]
    totals=defaultdict(int)
    spans=[]
    rows=0
    for g in groups:
        require(0<=g<md.num_row_groups, "ROW_GROUP_OUTSIDE_FOOTER")
        rg=md.row_group(g)
        require(row_counts is None or row_counts[g]==rg.num_rows, "GEOMETRY_FOOTER_ROW_COUNT_DIFF")
        rows+=rg.num_rows
        for c,index in zip(columns,indices,strict=True):
            a,b,_=io.chunk(rg,c,index,body_end)
            spans.append((a,b))
            totals[c]+=b-a
    count=sum(totals.values())
    require(sum(b-a for a,b in io.merge(spans))==count, "COLUMN_CHUNKS_OVERLAP")
    return spans, count, dict(totals), rows


def main():
    scope_pin, scope, first, io = receive()
    caps=scope["ceilings"]
    base_rows = []
    count_by_role=defaultdict(int)
    all_footer=0
    resource(caps,io)
    with zipfile.ZipFile(ARCHIVE, "x", zipfile.ZIP_DEFLATED, compresslevel=5, allowZip64=False) as out:
        for i,(role,pin,groups,fields,rows) in enumerate(selection(first)):
            path=Path(pin["path"])
            s=io.identity(path)
            require(s[2]==pin["bytes"], "FROZEN_PUBLISHER_SIZE_DIFF")
            with open_saved(path,s,io) as f:
                buffer, end=footer_only(f,s[2],min(caps["single_footer_bytes"],caps["input_footer_bytes"]-all_footer))
            require(s==io.identity(path), "FOOTER_INPUT_DRIFT")
            all_footer+=len(buffer)
            m=pq.read_metadata(pa.BufferReader(buffer))
            _, projected, totals, n=chunks(m,groups,fields,rows,end,io)
            count_by_role[role]+=projected
            require(sum(count_by_role.values())<=caps["input_parquet_column_bytes"], "PLANNED_DATA_CAP")
            key=f"{i:04d}.parquet-footer"
            out.writestr(key,buffer)
            require(ARCHIVE.stat().st_size <= caps["footer_archive_bytes"], "FOOTER_ARCHIVE_DISK_CAP")
            base_rows.append(dict(role=role,parent=pin,stat=list(s),footer_key=key,footer_sha256=sha256(buffer).hexdigest(),
                                  footer_source_bytes=len(buffer),body_end=end,fields=fields,narrow_page_bytes=projected,
                                  per_column_bytes=totals,arrow_preclip_rows=n,row_groups=(len(groups) if groups is not None else m.num_row_groups)))
            if i%32==0:
                resource(caps,io)
    resource(caps,io)
    archive_sha=sha256()
    with ARCHIVE.open("rb") as f:
        for block in iter(lambda:f.read(1*MIB),b""):
            archive_sha.update(block)
    budget=publish(BUDGET,dict(scope=scope_pin,parent_readset_sha256=scope["first_month_readset_sha256"],
                               cutoff=scope["qualification_and_rank_model_at"],files=base_rows,
                               source_read_ledger=dict(parquet_source_footer_bytes=all_footer,parquet_source_column_bytes=0,
                                                        parquet_parts_opened=len(base_rows),original_large_table_opens=0),
                               columns_by_role=dict(count_by_role),exact_narrow_column_bytes=sum(count_by_role.values()),
                               footer_archive=dict(path=str(ARCHIVE),bytes=ARCHIVE.stat().st_size,sha256=archive_sha.hexdigest()),
                               peak_rss=io.rss(),pid=os.getpid(),no_factor_math=True))
    print(json.dumps(dict(budget=budget,checks={"files":len(base_rows),"footer_bytes":all_footer,
          "archive_bytes":ARCHIVE.stat().st_size,"column_bytes":dict(count_by_role),"pid":os.getpid(),"rss":io.rss()})))


if __name__=="__main__":
    main()
