"""Build a bounded, lossless History2 supply carrier, without either predictor."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import gzip
import io
import json
import os
from pathlib import Path
import shutil
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
CANDIDATE=HERE.with_name("cross26_qualification_shortcircuit_candidate")
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import NUM, doc, load, pin, read

PLAN_SHA="d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11"
CAPS=dict(prepared_bytes=39140529, control_bytes=16<<20, rss_bytes=1<<30,
          output_bytes=256<<20, disk_reserve_bytes=8<<30, threads=2)
FIELDS=("revenue","revenueusd","rnd")
ORD="parquet_physical_ordinal"
ROLES=("facts","quality","keys")
EXPECTED=535


def need(ok,why):
    if not ok:
        raise ValueError(why)


def compact(x):
    return json.dumps(x,ensure_ascii=False,separators=(",",":"),sort_keys=True,allow_nan=False).encode()


def checks():
    ref=pin(CANDIDATE/"HISTORY2_FIRST_READSET.json")
    need(ref["sha256"]==PLAN_SHA,"frozen first-month scope")
    first=doc(ref)
    pilot=doc(first["provider_pilot"])
    d83=doc(pin(NUM/"D_History2四锚点生产接入_v83/history2_plan.json"))
    need(d83["prepared_readset"]==first["provider_pilot"],"same historical source plan")
    files=[pilot["roster"],*pilot["references"],
           *(p for r in pilot["ordered_tape_parts"].values() for p in r["tapes"].values())]
    need(files==first["files_once"] and len({p["path"] for p in files})==EXPECTED and
         sum(p["bytes"] for p in files)==CAPS["prepared_bytes"],"exact prepared input scope")
    for r in files:
        path=Path(r["path"])
        need(path==path.resolve() and not any(x.startswith("dependency_windows") for x in path.parts),
             "frozen authorized prepared path")
        st=path.stat()
        need(st.st_size==r["bytes"] and ("stat" not in r or r["stat"]==[st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns])
             and ("mtime_ns" not in r or st.st_mtime_ns==r["mtime_ns"]),"prepared path stat drift")
    need(2*len(first["output_ids"])==5190 and len(first["reference_nodes"])==18
         and first["period"]=="201001" and first["effects"] is False,"first-month scope")
    storage=shutil.disk_usage(HERE)
    need(storage.free>=CAPS["disk_reserve_bytes"]+CAPS["output_bytes"],"disk free reserve")
    h=load(d83["code"]["provider"],"history_provider")
    service=load(d83["code"]["prepared"],"_shared_201001_loader")
    return ref, first, pilot, service, h, storage.free


class Output:
    def __init__(self,dest):
        self.dest=dest
        self.bytes=0
        self.members={}

    def save(self,key,data):
        path=self.dest/key
        need(path.is_relative_to(self.dest) and key not in self.members and
             self.bytes+len(data)<=CAPS["output_bytes"],"owned output and cap")
        need(shutil.disk_usage(self.dest).free>=CAPS["disk_reserve_bytes"]+len(data),"disk reserve")
        with path.open("xb") as stream:
            stream.write(data)
        expect=pin(path,data)
        need(pin(path)==expect,"raw output hash readback")
        self.members[key]=expect
        self.bytes+=len(data)
        return expect

    def json(self,key,x):
        return self.save(key,compact(x)+b"\n")

    def zipped(self,key,x):
        packed=compact(x)
        result=self.save(key,gzip.compress(packed,compresslevel=4,mtime=0))
        need(gzip.decompress(Path(result["path"]).read_bytes())==packed,"lossless gzip readback")
        return result


def aligned(arrays, part):
    need(all(t.schema.field(ORD).type == pa.int64() for t in arrays),"Arrow int64 ordinal")
    axes=[t[ORD].to_pylist() for t in arrays]
    lo,hi=part["ordinal_range"]
    need(axes[0]==axes[1]==axes[2] and len(axes[0])==part["rows"] and axes[0]==sorted(set(axes[0]))
         and all(type(v) is int and lo<=v<=hi for v in axes[0]),"aligned original three-lane ordinals")
    need(all(arrays[0][field].type==pa.decimal256(76,18) and field in arrays[1].column_names
              and "domain__"+field in arrays[1].column_names for field in FIELDS),
         "same three Decimal256 fields with separate parse/domain")
    return axes[0]


def iso(x):
    return None if x is None else x.isoformat()


def candidate_fields(core, version):
    if version["state"] != core.d60.BOUND:
        return {f:"HELD_UNKNOWN" for f in FIELDS}
    unit=dict(normalized_unit="currency", consumer_scale_power10=0,
              currency_basis=core.d60.DECIMAL_BASIS)
    return {field:core.d60.validity(version["fact"],version["quality"],field,unit)[0]
            for field in FIELDS}


def sidecar(core,part_id,table,sessions,master,routes,notices):
    bound,diagnostics,locators=core.h.identity_and_clocks(pa,core.d57,core.d60,table,
                                    sessions,master,routes,notices,origin="REAL")
    result=[]
    identified=set()
    for (sid,dim,rp), rows in bound.items():
        for version in rows:
            o=version["ordinal"]
            identity=(o,sid,rp)
            need(dim=="ARY" and identity not in identified,"unique report candidate locator")
            identified.add(identity)
            need(version["decoded_native_id"] in (None,sid),"cross-native values never bind")
            result.append(dict(ordinal=o,native=sid,report=rp.isoformat(),filing=iso(version["filing"]),
                model_available_at=iso(version["clock"]),binding=version["state"],
                decoded_native=version["decoded_native_id"],currency=version["currency"],
                fields_before_vintage_selection=candidate_fields(core,version)))
    unbound=[]
    by_ord=defaultdict(set)
    for o,sid,_ in identified:
        by_ord[o].add(sid)
    for r in diagnostics:
        if r["target"] in by_ord[r["ordinal"]]:
            continue
        unbound.append(dict(ordinal=r["ordinal"],candidate_native=r["target"],decoded_native=r["decoded_native_id"],
           filing=iso(r["filing"]),model_available_at=iso(r["clock"]),binding=r["state"],
           usable_value=False,input_report=iso(r["rp"])))
    evidence=[dict(ordinal=e[ORD],decoded_native=e["decoded_native_id"],
        assumed_available_at=e["research_assumed_available_at"],status=e["availability_model_status"],
        source_key_context_equal=e["source_key_context_equal"],candidates=e["candidate_native_states"])
        for e in locators]
    return dict(part=part_id,candidates=result,diagnostic_only_or_unscoped=unbound,
               physical_evidence=evidence, actual_available_at=None, actual_published_at=None)


def roster_subset(roster,axes,index,first):
    order=[n["node"]["date_key"] for n in first["reference_nodes"].values()] + [first["delayed"]]
    need(len(set(order))==19,"18 own nodes and separate delayed output")
    pos=[roster.days[d] for d in order]
    picked={k:axes[k][pos] for k in ("state","reason","life_line","exchange_line","sic_line")}
    picked.update(native=axes["native"],date=np.asarray(order),master_line=axes["master_line"])
    expected={f"SHARADAR:{int(n)}" for n in axes["native"][picked["state"][-1]==1]}
    need(expected==set(first["output_ids"]),"exact A66-versus-D66 target set")
    perday={r["date"]:r for r in index["dates"]}
    nodeinfo={}
    for key,n in first["reference_nodes"].items():
        day=n["node"]["date_key"]
        observed=perday[day]["counts"]
        need(observed==roster.nodes[key]["counts"],"reference census reproduction")
        nodeinfo[key]=dict(**n,census=observed,matrix_row=order.index(day))
    buff=io.BytesIO()
    np.savez_compressed(buff,**picked)
    packed=buff.getvalue()
    with np.load(io.BytesIO(packed),allow_pickle=False) as reread:
        need(all(np.array_equal(reread[k],v) for k,v in picked.items()),"full roster roundtrip")
    metadata=dict(nodes=nodeinfo,delayed=dict(date=first["delayed"],signal=first["clock"],
        matrix_row=18,census=perday[first["delayed"]]["counts"]),sources=first["source_ids"],
        output_ids=first["output_ids"],state_codes=index["state_codes"],reason_codes=index["reason_codes"],
        actual_available_at=None,actual_published_at=None)
    return packed,metadata


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",choices=("stat","prepare"))
    a=ap.parse_args()
    ref,first,pilot,service,h,disk=checks()
    if a.action=="stat":
        print(json.dumps(dict(pid=os.getpid(),files=EXPECTED,payload=CAPS["prepared_bytes"],body_open=0,
              caps=CAPS,free=disk,plan=ref),ensure_ascii=False))
        return
    dest=HERE/"shared"
    dest.mkdir()
    out=Output(dest)
    (dest/"tapes").mkdir()
    print(json.dumps(dict(pid=os.getpid(),phase="preparing_only",source_body_caps=CAPS),ensure_ascii=False),flush=True)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    part_index={}
    total=0
    all_ord=np.zeros(3240442,dtype=np.bool_)
    def memory():
        need(service.rss()<=CAPS["rss_bytes"],"history shared preparation RSS exceeded")
    with (dest/"source_read_ledger.jsonl").open("x",encoding="utf-8") as ledger:
        reader=service.BoundReader(CAPS,ledger)
        service.check_adopted_dependencies(pilot,reader)
        c=h.components(pilot,reader.read)
        source_index=json.loads(reader.read(pilot["D66_index"]))
        refs={Path(p["path"]).name:p for p in pilot["references"]}
        calendar=reader.read(refs["XNAS_alias_schedule_1971_2026.csv.gz"],True)
        sessions=c.d57.calendar(calendar)
        with np.load(io.BytesIO(reader.read(pilot["roster"],True)),allow_pickle=False) as data:
            axes={k:data[k] for k in ("native","master_line","date","state","reason","exchange_line","sic_line","life_line")}
        roster=h.NodeRoster(pilot["nodes"],axes,source_index,sessions,"REAL")
        picked,metadata=roster_subset(roster,axes,source_index,first)
        del axes
        out.save("nodes.npz",picked)
        out.json("node_index.json",metadata)
        out.save("session_calendar.csv.gz",calendar)
        routes,master=c.d55.identity(reader.read(refs["security_master_native.csv"],True),set(roster.positions))
        by_alias=defaultdict(set)
        for sid,r in routes.items():
            for ticker in r["tickers"]:
                by_alias[ticker].add(sid)
        notices=c.d55.notice_candidates(reader.read(refs["financial_nonreliance_notices.csv"],True),
                                        set(roster.positions),by_alias)["selected"]
        conflicts=0
        for sid,i in roster.positions.items():
            line=int(roster.master[i])
            direct=master[sid]["master_rows"]
            if line>0 and direct and not any(r["csv_record_number"]==line for r in direct):
                master[sid]=dict(master[sid],master_rows=[])
                conflicts+=1
        memory()
        out.zipped("reference_evidence.json.gz",dict(master=master,routes=routes,
                    notices=notices,master_census_line_conflicts=conflicts,no_certified_absence={}))
        counts=Counter()
        for part_id,part in pilot["ordered_tape_parts"].items():
            place=f"tapes/{part_id}"
            (dest/place).mkdir()
            original={k:reader.read(part["tapes"][k],True) for k in ROLES}
            arrays=tuple(pq.read_table(pa.BufferReader(original[role]),use_threads=False) for role in ROLES)
            ordinals=aligned(arrays,part)
            need(not all_ord[ordinals].any(),"duplicate cross-part physical ordinal")
            all_ord[ordinals]=True
            handoff={role:out.save(f"{place}/{role}.parquet",original[role]) for role in ROLES}
            evidence=sidecar(c,part_id,arrays,sessions,master,routes,notices)
            need([x["ordinal"] for x in evidence["physical_evidence"]]==ordinals,
                 "sidecar preserves entire physical axis")
            handoff["binding"]=out.zipped(f"{place}/binding.json.gz",evidence)
            part_index[part_id]=dict(files=handoff,source_files=part["tapes"],
                number=len(ordinals),ordinal_range=part["ordinal_range"],
                per_part_ordinal_sha256=sha256(np.array(ordinals,dtype="<i8").tobytes()).hexdigest())
            counts.update(x["binding"] for x in evidence["candidates"])
            counts.update(x["binding"] for x in evidence["diagnostic_only_or_unscoped"])
            total+=len(ordinals)
            memory()
            if len(part_index)%20==0:
                print(json.dumps(dict(parts=len(part_index),rows=total,bytes=reader.total,peak=service.rss())),flush=True)
        need(total==180986 and all_ord.sum()==total and len(part_index)==177 and reader.total==39140529
             and reader.seen=={Path(p["path"]) for p in first["files_once"]},"complete unique inputs and ordinals")
    log_pin=pin(dest/"source_read_ledger.jsonl")
    source_events=[r for r in map(json.loads,(dest/"source_read_ledger.jsonl").read_text().splitlines())]
    opened=[r for r in source_events if r["status"]=="READ_STARTED" and r["role"]=="prepared"]
    paths={r["path"]:r for r in first["files_once"]}
    returned=[r for r in source_events if r["status"]=="READ_RETURNED" and r["path"] in paths]
    need(len(opened)==len(returned)==len(paths) and {r["path"] for r in opened}==set(paths)
         and {r["path"] for r in returned}==set(paths)
         and all(paths[r["path"]]["bytes"]==r["actual_bytes"] and paths[r["path"]]["sha256"]==r["sha256"]
                 for r in returned),"audited exact once list and byte/hash")
    out.bytes+=log_pin["bytes"]
    out.members["source_read_ledger.jsonl"]=log_pin
    out.json("part_index.json",dict(parts=part_index,field_basis=dict(revenue="NATIVE",revenueusd="OFFICIAL_USD",rnd="NATIVE"),
        no_candidate_means="UNPROVED_ARY_HISTORY_NOT_SOURCE_NULL",stage="SHARED_INPUT_ONLY_NO_FORMULA"))
    memory()
    man=out.json("manifest.json",dict(members=dict(out.members),scope=ref,counts=dict(counts),
                retained_rows=total,qualification_nodes=18,output_target_count=2595,
                all_field_selections_finalized=False,factor_values=0,effects=False))
    ready=out.json("READY.json",dict(status="HISTORY2_FIRST_MONTH_SHARED_INPUT_READY_FOR_INDEPENDENT_SAMPLE",
           manifest=man,part_index=out.members["part_index.json"],node_index=out.members["node_index.json"],
           prepared_opens=len(opened),source_prepared_bytes=reader.total,control_bytes=reader.control,
           rss_peak_bytes=service.rss(),threads={"arrow_cpu":pa.cpu_count(),"arrow_io":pa.io_thread_count()},
           written_bytes_before_ready=out.bytes,retained_rows=total,parts=len(part_index),node_count=18,
           remaining_full_period_nodes=195,origin="REAL",pid=os.getpid(),factor_calls=0,effects=False,
           paid_data_egress=0,raw_financial_reads=0))
    print(json.dumps(ready,ensure_ascii=False),flush=True)


if __name__=="__main__":
    main()
