"""Materialize the frozen first-month shared packet. This entry does not evaluate factors."""
from collections import Counter, defaultdict
from datetime import date
import csv
import gzip
from hashlib import sha256
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from parquet_scope import (
    ARCHIVE, BUDGET, HERE, MIB, chunks, doc, open_saved, publish, read, receive,
    require, resource, selection, wire,
)
from project import d74_volume, v16_terminal
from supply import clock, frozen_operators

BUDGET_SHA = "a030130866bcb7b049c29310aaa488251607b2c4d7cc5d60cb0282f8e899519c"
OWNED = HERE / "owned_chunks"
GROUP_SIZE = 4
CARRIER_ROLES = ("volume", "v16")


def mdigest(path):
    h=sha256()
    with path.open("rb") as handle:
        for block in iter(lambda:handle.read(1*MIB),b""):
            h.update(block)
    return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())


def ids_key(a):
    return sha256(wire(a)).hexdigest()


def build_control(first):
    axis_pin=first["output"]["locator"]
    actual,data=read(axis_pin["path"],MIB)
    require(actual==axis_pin, "FIRST_TARGET_AXIS_PIN")
    with np.load(BytesIO(data),allow_pickle=False) as npz:
        idx=npz["periods"].tolist().index("201001")
        ids=npz["ids"]
        bits=np.unpackbits(npz["next_session_eligible"][idx],bitorder="little")[:len(ids)].astype(bool)
        targets=ids[bits].tolist()
    require(len(targets)==2595 and ids_key(targets)==first["output"]["native_ids_sha256"]
            ==first["reference"]["native_ids_sha256"] and first["reference"]["equal_to_output_for_this_month_only"],
            "OWN_MONTH_SEPARATE_REFERENCE_AND_TARGET_BINDINGS")
    cal_pin=first["calendar"]["pin"]
    actual,data=read(cal_pin["path"],MIB)
    require(actual==cal_pin,"PUBLIC_CALENDAR_PIN")
    sessions=list(csv.DictReader(StringIO(gzip.decompress(data).decode())))
    names=[row["session_date"] for row in sessions]
    close={row["session_date"]:clock(row["close"]).isoformat(timespec="seconds") for row in sessions}
    next_at={a:close[b] for a,b in zip(names,names[1:])}
    calendar=[]
    for month in first["calendar"]["months"]:
        d=[x for x in names if x[:7].replace("-","")==month]
        calendar.append(dict(month=month,sessions=d,close_at=close[d[-1]],input_ready_at=next_at[d[-1]],
                             calendar_locator=f"{cal_pin['sha256']}:XNAS:{d[-1]}"))
    require(calendar[-1]["sessions"][-1]=="2010-01-29"
            and calendar[-1]["input_ready_at"]==first["clocks"]["strict_session_price_ready"],"FIRST_TERMINAL_CLOCK")
    idx_pin=first["v16_window"]["upper_first_observation_candidate"]
    actual,data=read(idx_pin["path"],2*MIB)
    require(actual==idx_pin,"SOURCE_ORIGIN_INDEX_PIN")
    earliest={}
    for row in csv.DictReader(StringIO(data.decode())):
        n=int(row["permaticker"])
        require(n not in earliest,"UNIQUE_SOURCE_ORIGIN")
        earliest[n]=row["source_min_date"]
    return dict(targets=targets, calendar=calendar, earliest={str(n):earliest.get(n) for n in targets},
                volume_day_next_at={x:next_at[x] for xs in first["calendar"]["volume_sessions"].values() for x in xs},
                control_source_bytes=axis_pin["bytes"]+cal_pin["bytes"]+idx_pin["bytes"])


def bucket(role,path):
    p=Path(path)
    if role=="v16":
        return int(p.stem.split("_")[-1])
    if "bucket08_input_v1" in p.parts:
        return 8
    return int(p.parents[1].name.split("_")[1])


def physical(bucket_numbers, first, budget, caps, io, control):
    require(not any((OWNED/f"bucket_{b:02d}.json.gz").exists() for b in bucket_numbers),"DO_NOT_RERUN_MATERIALIZED_BUCKET")
    budgets={p["parent"]["path"]:p for p in budget["files"]}
    scopes=defaultdict(list)
    for role,pin,groups,fields,rows in selection(first):
        key=pin["path"]
        b=bucket(role,key)
        if b in bucket_numbers:
            scopes[b].append((role,pin,groups,fields,rows,budgets[key]))
    target_set=set(control["targets"])
    targets_by_b={b:{n for n in target_set if n%64==b} for b in bucket_numbers}
    ready={x["month"]:x for x in control["calendar"]}
    period=first["period"]
    price_nodes=set(first["calendar"]["price_terminal_sessions"])
    volume_nodes=set(first["calendar"]["volume_sessions"])
    cut=first["clocks"]["score"]
    start=date.fromisoformat(min(first["calendar"]["volume_sessions"].values())[0])
    stop=date.fromisoformat(ready[period]["sessions"][-1])
    _,_,c86=frozen_operators()
    with zipfile.ZipFile(ARCHIVE,"r") as archive:
        for b in bucket_numbers:
            ids=targets_by_b[b]
            ids_array=pa.array(sorted(ids),pa.int64())
            daily=defaultdict(list)
            monthly={}
            lower={}
            read_ledger=[]
            try:
                for role,pin,groups,fields,counts,chosen in scopes[b]:
                    parent=Path(pin["path"])
                    footer=archive.read(chosen["footer_key"])
                    require(len(footer)==chosen["footer_source_bytes"] and sha256(footer).hexdigest()==chosen["footer_sha256"],
                            "REUSED_OWNED_FOOTER_PIN")
                    md=pq.read_metadata(pa.BufferReader(footer))
                    ranges,limit,by_field,n=chunks(md,groups,fields,counts,chosen["body_end"],io)
                    require((fields,limit,by_field,n)==(chosen["fields"],chosen["narrow_page_bytes"],chosen["per_column_bytes"],
                                                     chosen["arrow_preclip_rows"]), "PHYSICAL_PLAN_CHANGED")
                    with open_saved(parent,chosen["stat"],io) as file:
                        meter=io.RangeFile(file,pin["bytes"],0,limit)
                        meter.enable_body(ranges)
                        source=pq.ParquetFile(pa.PythonFile(meter,mode="r"),metadata=md,pre_buffer=False)
                        try:
                            frame_ids=groups if groups is not None else list(range(md.num_row_groups))
                            preclip=0
                            for k in range(0,len(frame_ids),24):
                                table=source.read_row_groups(frame_ids[k:k+24],columns=fields,use_threads=False)
                                preclip+=len(table)
                                if role=="volume":
                                    dates=table["date"]
                                    mask=pc.and_(pc.is_in(table["native_security_id"],value_set=ids_array),
                                                 pc.and_(pc.greater_equal(dates,pa.scalar(start)),pc.less_equal(dates,pa.scalar(stop))))
                                else:
                                    mask=pc.and_(pc.is_in(table["permaticker"],value_set=ids_array),
                                                 pc.less_equal(table["month"],"2010-01"))
                                for row in table.filter(mask).to_pylist():
                                    if role=="volume":
                                        name=row["date"].isoformat()
                                        daily[row["native_security_id"],name[:7].replace("-","")].append(dict(row,part_sha256=pin["sha256"]))
                                    else:
                                        n_id=row["permaticker"];month=row["month"].replace("-","")
                                        row["part_sha256"]=pin["sha256"]
                                        key=n_id,month
                                        if month in price_nodes:
                                            require(key not in monthly,"DUPLICATE_V16_NATIVE_MONTH")
                                            monthly[key]=row
                                        t=row["assumed_available_at"]; count=row["vendor_observed_month_count"]
                                        origin=row["vendor_history_origin"]; censor=row["vendor_left_censored"]
                                        if (t is not None and t<=clock(cut) and type(count) is int and count>0
                                                and type(origin) is date and type(censor) is bool
                                                and (origin==date(1997,12,31))==censor):
                                            old=lower.get(n_id)
                                            if old is None or count>old["vendor_observed_month_count"]:
                                                lower[n_id]=row
                            require(preclip==chosen["arrow_preclip_rows"],"DECODE_COUNTS_FROM_FOOTER")
                        finally:
                            source.close()
                        got=meter.counts["body"]
                        spans=[(a,a+n) for phase,a,n in meter.events if phase=="body" and n]
                        require(got<=limit and sum(z-a for a,z in io.merge(spans))==got,"READ_RANGE_DUPLICATE_OR_OVERAGE")
                    require(io.identity(parent)==tuple(chosen["stat"]), "SOURCE_CHANGED_IN_PROJECTION")
                    read_ledger.append(dict(path=str(parent),role=role,parent_file_sha256=pin["sha256"],
                                            opened_page_bytes=got,budget_page_bytes=limit,
                                            footer_source_bytes_this_phase=0,footer_owned_inflated_bytes=len(footer),
                                            events=len(spans),page_span_sha256=ids_key(spans),
                                            rows_preclip=preclip))
                    if len(read_ledger)%4==0:
                        resource(caps,io)
                    del md
                available=first["volume_window"]["provider"][b]
                require(available["bucket"]==b and available["unproven_native_count"]==0,
                        "UNPROVED_FULL_REFERENCE_VOLUME_CENSUS")
                cells=[];counts=[]
                for n in sorted(ids):
                    native=f"SHARADAR:{n}"
                    for month in sorted(price_nodes):
                        raw=monthly.get((n,month))
                        v16_pin=next(p for p in scopes[b] if p[0]=="v16")[1]["sha256"]
                        cover=f"{v16_pin}:observed-month-census:{n}:{month}"
                        cell=v16_terminal(native,ready[month],raw,complete=True,coverage_locator=cover,
                                          part_sha256=v16_pin)
                        if cell["state"] in {"VALID","KNOWN_DOMAIN_INVALID"} and (
                                cell["model_at"] is None or clock(cell["model_at"])!=clock(ready[month]["input_ready_at"])):
                            cell.update(state="HELD",reason="V16_TERMINAL_MODEL_CLOCK_NOT_EXACT",value=None)
                        cells.append(cell)
                    for month in sorted(volume_nodes):
                        raw=sorted(daily[n,month],key=lambda r:r["date"])
                        close=ready[month]
                        cover=f"{available['geometry']['sha256']}:native-month:{n}:{month}"
                        bad_null_flag=False
                        for r in raw:
                            mask=r["field_issue_mask"]
                            known_issue=type(mask) is int and bool(mask&784)
                            flags_typed=type(r["volume_purpose_quality_ready"]) is bool and type(r["volume_domain_ready"]) is bool
                            if not flags_typed or (not r["volume_purpose_quality_ready"] and not known_issue) or (
                                    r["volume_domain_ready"] and (r["volume"] is None or r["volume"]<0)):
                                bad_null_flag=True
                            at=control["volume_day_next_at"].get(r["date"].isoformat())
                            if at is None or r["assumed_available_at"] is None or clock(at)!=r["assumed_available_at"]:
                                r["assumed_available_at"]=None
                        cell=d74_volume(c86.strict_volume,native,close,raw,complete=True,
                                        coverage_locator=cover,cutoff=cut)
                        if bad_null_flag:
                            cell.update(value=None,state="HELD",reason="D74_VOLUME_QUALITY_UNKNOWN_OR_CONTRADICTION")
                        cells.append(cell)
                    first_seen=control["earliest"][str(n)]
                    earliest_month=date.fromisoformat(first_seen) if first_seen else None
                    high=max(0,(2010-earliest_month.year)*12 + 1-earliest_month.month + 1) if earliest_month else None
                    fact=lower.get(n)
                    lower_n=fact["vendor_observed_month_count"] if fact else 0
                    require(high is None or lower_n<=high,"OBSERVED_MONTH_BOUNDS_CONTRADICTION")
                    locator=f"{first['v16_window']['upper_first_observation_candidate']['sha256']}:native:{n}"
                    if fact:
                        locator+=f"|{fact['part_sha256']}:original-row:{fact['endpoint_source_row_id']}"
                    counts.append(dict(native=native,month=period,lower=lower_n,upper=high,
                                       model_at=fact["assumed_available_at"].isoformat(timespec="seconds") if fact else cut,
                                       locator=locator))
                resource(caps,io)
                result=dict(bucket=b,pid=os.getpid(),cells=cells,counts=counts,read_ledger=read_ledger,
                            states=dict(Counter((f"{x['field']}:{x['state']}") for x in cells)),peak_rss=io.rss())
                temp=OWNED/f"bucket_{b:02d}.tmp"
                with temp.open("xb") as out:
                    out.write(gzip.compress(wire(result),compresslevel=5,mtime=0))
                    out.flush();os.fsync(out.fileno())
                os.link(temp,OWNED/f"bucket_{b:02d}.json.gz");temp.unlink()
                resource(caps,io)
                print(json.dumps(dict(bucket=b,keys=len(ids),cells=len(cells),source_data_bytes=sum(
                    x["opened_page_bytes"] for x in read_ledger),rss=io.rss())),flush=True)
            except BaseException as err:
                publish(OWNED/f"bucket_{b:02d}.incomplete.json",dict(pid=os.getpid(),bucket=b,reason=repr(err),
                    fully_recorded_files=read_ledger,partial_current_file_may_already_have_read=True,
                    partial_current_file_meter_bytes=meter.counts["body"] if "meter" in locals() else None,
                    original_uncommitted_output_not_adopted=True))
                raise


def finish(first,budget,control,caps,io,worker):
    targets=[f"SHARADAR:{n}" for n in control["targets"]]
    at=first["clocks"]["score"]
    meta=dict(version="OWN_MONTH_STRICT_SPLIT_PRICE_VOLUME_PREPARED_V1",origin="REAL_PREPARED",
              snapshot_id="SHARADAR_STAGE6_ACCEPTED_V16_D74_A73_201001",calendar_id="SHARADAR_XNAS_FORMAL_CALENDAR",
              calendar=control["calendar"],
              schedule=dict(month="201001",signal_model_at=at,output_ids=targets,eligibility_model_at=at,
                            output_pool_locator=first["output"]["locator"]["sha256"]+":next_session_eligible:201001"),
              reference=dict(month="201001",members=targets,expected_members=targets,unknown_candidates=[],known_at=at,
                             complete=True,locator=first["reference"]["locator"]["sha256"]+":DELAYED:201001"))
    ports=[OWNED/f"bucket_{b:02d}.json.gz" for b in range(64)]
    seen=set(); states=Counter(); io_rows=[]; counts=[]; pins=[]; row_count=0; peak=0
    tmp=HERE/"packet.incomplete"
    final=HERE/"monthly_201001_prepared.json"
    written=0
    raw_bytes=0
    hasher=sha256()
    with tmp.open("xb") as target:
        def append(raw):
            nonlocal written
            written+=len(raw)
            require(written<=96*MIB, "PACKET_CAP")
            target.write(raw);hasher.update(raw)
        append(wire(meta).rstrip()[:-1]+b',"cells":[')
        for og in ports:
            p,b=read(og,8*MIB)
            j=json.loads(gzip.decompress(b))
            pins.append(p)
            states.update(j["states"])
            io_rows.extend(j["read_ledger"])
            counts.extend(j["counts"])
            peak=max(peak,j["peak_rss"])
            for row in j["cells"]:
                key=(row["native"],row["month"],row["field"])
                require(key not in seen,"DUPLICATE_PACKET_CELL")
                seen.add(key)
                if row_count:
                    append(b",")
                append(wire(row).rstrip())
                row_count+=1
            resource(caps,io)
        append(b'],"counts":'+wire(counts).rstrip()+b'}\n')
        target.flush();os.fsync(target.fileno())
    expected=len(targets)*(len(first["calendar"]["price_terminal_sessions"])+len(first["calendar"]["volume_sessions"]))
    require(len(counts)==len({x["native"] for x in counts})==2595 and row_count==expected==sum(states.values()),
            "FULL_PREPARED_CELL_AXIS")
    require(len(io_rows)==len({x["path"] for x in io_rows})==795, "EXACT_NARROW_SOURCE_PATHSET")
    grouped=Counter()
    for row in io_rows:
        grouped[row["role"]]+=row["opened_page_bytes"]
    require(all(grouped[role]<=budget["columns_by_role"][role] for role in CARRIER_ROLES) and
            sum(grouped.values())<=caps["input_parquet_column_bytes"],"GLOBAL_PROJECTED_READ_CAP")
    os.link(tmp,final);tmp.unlink()
    output=dict(path=str(final),bytes=written,sha256=hasher.hexdigest())
    ledger=publish(HERE/"native_read_ledger.json",dict(
        native_workers=worker,files=io_rows,control_source_bytes=control["control_source_bytes"],
        source_numeric_io=dict(grouped),source_numeric_io_total=sum(grouped.values()),
        source_footer_io_this_phase=0,original_table_opens=0,old_numeric_result_opens=0,
        completed_worker_peak_rss=peak,composing_process_peak_rss=io.rss(),
        actual_publication_or_availability_claims=0))
    resource(caps,io)
    summary=publish(HERE/"PREPARED_INPUT_READY.json",dict(
        status="COMPLETE_MONTHLY_MOM2_SHARED_INPUT_201001",origin="REAL_PREPARED",
        period="201001",future_computation_started=False,independent_numeric_expectation_not_yet_frozen=True,
        exact_read_budget_sha256=BUDGET_SHA,prepared_input=output,ledger=ledger,owned_bucket_inputs=pins,
        score_model_at=at,actual_publication_at=None,source_cell_status=dict(states),
        months=len(control["calendar"]),outputs=2595,reference=2595,unknown_qualification_excluded=210,
        requested_factor_output_keys=5190,prepared_cells=row_count,observed_count_rows=len(counts),
        real_factor_calls=0,efficacy_started=False))
    print(json.dumps(dict(prepared=output,ready=summary,actual_source_bytes=dict(grouped),states=dict(states),
                          peak_worker_rss=peak,pid=os.getpid())),flush=True)


def main():
    _,scope,first,io=receive()
    caps=scope["ceilings"]
    pin,budget=doc(BUDGET,2*MIB)
    require(pin["sha256"]==BUDGET_SHA and budget["exact_narrow_column_bytes"]<=caps["input_parquet_column_bytes"],
            "FROZEN_EXACT_PROJECTION_BUDGET")
    control_file=HERE/"selected_month_controls.json"
    if len(sys.argv)==3 and sys.argv[1]=="--worker":
        start=int(sys.argv[2])
        require(start in range(0,64,GROUP_SIZE),"WORKER_BUCKET_WAVE")
        _,control=doc(control_file,2*MIB)
        physical(range(start,start+GROUP_SIZE),first,budget,caps,io,control)
        return
    require(len(sys.argv)==1, "ONLY_201001_PREPARATION")
    resource(caps,io)
    require(mdigest(ARCHIVE)==budget["footer_archive"],"OWNED_FOOTER_ARCHIVE_PIN")
    OWNED.mkdir()
    control=build_control(first)
    publish(control_file,control)
    worker=[]
    for start in range(0,64,GROUP_SIZE):
        p=subprocess.Popen([sys.executable,"-B",str(Path(__file__).resolve()),"--worker",str(start)])
        code=p.wait()
        worker.append(dict(through_bucket=start+GROUP_SIZE-1,start_bucket=start,pid=p.pid,native_exit=code))
        publish(OWNED/f"worker_{start:02d}.json",worker[-1])
        require(code==0,"BUCKET_PREPARATION_WORKER_FAILED")
    finish(first,budget,control,caps,io,worker)


if __name__=="__main__":
    main()
