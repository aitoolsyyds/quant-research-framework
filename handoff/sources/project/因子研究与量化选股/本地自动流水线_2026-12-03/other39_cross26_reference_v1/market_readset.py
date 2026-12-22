"""Select exact cache row groups using the real dated membership union. No cache bodies."""
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
import argparse
import gzip
import io
import json
import os
import sys

import numpy as np

HERE=Path(__file__).resolve().parent
CROSS=HERE.with_name("other39_cross26")
sys.path.insert(0,str(CROSS))
from common import FIELDS,PREFIX,STAGE,doc,need,pin,read,save,wire


def npz(ref):
    with np.load(io.BytesIO(read(ref)),allow_pickle=False) as handle:
        return {k:handle[k] for k in handle.files}


def supplies(ref,output,cal,bucket):
    dates=[r["period_id"] for r in cal]
    pos={d:i for i,d in enumerate(dates)}
    first=ref["state"]
    last=output["state"]
    native=ref["native"]
    need(np.array_equal(native,output["native"]) and len(native)==21052 and
         first.shape==(261,21052) and last.shape==(252,21052),"complete_joinable_reference_and_output_shape")
    refs=set(map(int,native[(first==1).any(axis=0)]))
    out=set(map(int,native[(native%64==bucket)&(last==1).any(axis=0)]))
    book={}
    def push(i,row_id,day):
        n=int(native[i])
        t=pos[day]
        if n not in book:
            book[n]=[n,t,t,0,0]
        r=book[n]
        r[1]=min(t,r[1]);r[2]=max(t,r[2]);r[row_id]+=1
    for row,d in zip(first,ref["dates"].tolist(),strict=True):
        for i in np.flatnonzero(row==1):push(i,3,d)
    for row,d in zip(last,output["observations"].tolist(),strict=True):
        for i in np.flatnonzero((row==1)&(native%64==bucket)):push(i,4,d)
    need(set(book)==refs|out,"source_membership_union")
    return {
       n:dict(native=n,first_dependency_day=dates[max(0,r[1]-PREFIX)],last_dependency_day=dates[r[2]],
         reference_eligible_dates=r[3],output_eligible_dates=r[4])
       for n,r in sorted(book.items())
    },refs,out


def build(bundle, dest):
    index=doc(pin(bundle/"INPUT_READY.json"))
    need(index["scope"]==dict(first="2009-12-18",last="2010-01-04",unique_nodes=10,native_axis=21052,
                     reference_overlap_nodes=251,output_rows=252),"exact_qualified_output")
    plan=doc(index["plan"])
    ref=npz(index["files"]["reference"])
    output=npz(index["files"]["output"])
    cal=doc(index["files"]["calendar"])["calendar"]
    uses,refs,out=supplies(ref,output,cal,plan["scope"]["bucket"])
    dest.mkdir()
    use_ref=save(dest/"membership_union.json",dict(fully_certified_roster=False,used=list(uses.values()),
            reference_eligible=len(refs), output_eligible=len(out), both=len(refs&out), total=len(uses),
            reference_eligible_slots=sum(x["reference_eligible_dates"] for x in uses.values()),
            target_eligible_slots=sum(x["output_eligible_dates"] for x in uses.values()),
            unknown_reference_positions=int((ref["state"]==2).sum()), stage=STAGE,effects=False))
    pins=[]
    details=[]
    read_rows=[]
    present=set()
    unobserved=set()
    unresolved=set()
    totals=Counter()
    seen=set()
    for bucket in plan["inputs"]["per_bucket"]:
        b=bucket["bucket"]
        metadata_refs={k:bucket[k] for k in ("native_index","input_complete")}
        ledger=[]
        def once(name):
            ref=metadata_refs[name]
            data=read(ref)
            ledger.append(dict(role=name,path=ref["path"],sha256=ref["sha256"],actual_bytes=len(data)))
            return json.loads(data)
        native=once("native_index")
        complete=once("input_complete")
        available=native["observations"]
        absent=set(complete.get("natives_without_observations",native.get("natives_without_observations",[])))
        need(native.get("blocking_input_issues") is not True and
             not native.get("native_coverage_unresolved") and not native.get("duplicate_native_date_rows",0)
             and native["accepted_range"]==["1997-12-31","2025-12-31"],"accepted_cache_window_and_quality_census")
        need(bucket["native_index"] in complete["controls"] and complete["run_id"]==native["run_id"],
             "complete_native_index_identity")
        owned={p["path"]:p for p in bucket["parts"]}
        want=defaultdict(list)
        reasons=dict(qualified_with_frames=[],qualified_with_no_frame_in_required_window=[],
                     provider_no_observations=[],unresolved_native_coverage=[])
        for n,range_ in uses.items():
            if n%64!=b:continue
            present.add(n)
            item=available.get(str(n))
            if item is None:
                if n in absent:
                    reasons["provider_no_observations"].append(n);unobserved.add(n)
                else:
                    reasons["unresolved_native_coverage"].append(n);unresolved.add(n)
                continue
            need(n not in absent,"observed_and_absent_overlap")
            lo,hi=[range_[k] for k in ("first_dependency_day","last_dependency_day")]
            rows=[w for w in item["windows"] if lo<=w["day_end"] and w["day_start"]<=hi]
            if not rows:
                reasons["qualified_with_no_frame_in_required_window"].append(n);unobserved.add(n)
                continue
            reasons["qualified_with_frames"].append(n)
            for w in rows:
                k=(w["path"],w["cache_row_group"])
                need(k not in seen and w["part_sha256"]==owned[w["path"]]["sha256"] and
                     str(n) in available and lo<=w["day_end"] and w["day_start"]<=hi,
                     "exact_unique_physical_cache_frame")
                seen.add(k)
                want[w["path"]].append(dict(native=n,cache_row_group=k[1],stored_rows=w["rows"],
                    stored_day_start=w["day_start"],stored_day_end=w["day_end"],required_from=lo,required_through=hi,
                    frame_sha256=w["hash"]))
        markets=[]
        for path, frames in sorted(want.items()):
            record=owned[path]
            stat=Path(path).stat()
            need(stat.st_size==record["bytes"],"prepared_container_stat_drift")
            markets.append(dict(pin=record,mtime_ns=stat.st_mtime_ns,
                                frames=sorted(frames,key=lambda r:r["cache_row_group"])))
        local=dict(bucket=b,market_inputs=markets,role=bucket["evidence"],metadata=ledger,counts={k:len(v) for k,v in reasons.items()},
                   coverage=reasons)
        body=wire(local)+b"\n"
        p=dest/f"bucket_{b:02}.json.gz"
        with p.open("xb") as f:f.write(gzip.compress(body,mtime=0))
        refp=pin(p)
        frames=sum(len(v) for v in want.values())
        total_rows=sum(w["stored_rows"] for v in want.values() for w in v)
        files=len(want)
        whole=sum(owned[path_]["bytes"] for path_ in want)
        totals.update(frames=frames,frame_rows=total_rows,containers=files,container_equivalent_bytes=whole)
        details.append(dict(bucket=b,plan=refp,frames=frames,candidate_frame_rows=total_rows,containers=files,
                            planned_whole_encoded_container_bytes=whole,**{k:len(v) for k,v in reasons.items()}))
        read_rows.extend(ledger)
    need(present==set(uses) and len(seen)==totals["frames"],"all_64_buckets_and_complete_union_assignment")
    fields=list(plan["inputs"]["body_logical_fields"])+[f+"_purpose_quality_ready" for f in FIELDS]
    planned=save(dest/"READSET_READY.json",dict(status="EXACT_MEMBERSHIP_FILTERED_QUOTE_FRAMES_PROPOSAL_ONLY",
        stage=STAGE,efficacy_authorized=False,origin="REAL_QUALIFICATION_METADATA_ONLY",
        source_plan=index["plan"],reference_commit=pin(bundle/"INPUT_READY.json"),universe=use_ref,
        totals=dict(totals),betweens=details,logical_consumer_columns=fields,
        max_per_bucket_encoded=max(x["planned_whole_encoded_container_bytes"] for x in details),
        provider_no_observations_or_no_intersecting_frame=len(unobserved),unresolved_native_coverage=sorted(unresolved),
        metadata_reads=read_rows,actual_market_body_opens=0,actual_market_footer_opens=0,numeric_effects=False,
        economics="C47_D67_USE_ADOPTED_FULL_FRAME_HASH; all fields read for any selected frame when a whole-frame hash is required",
        limitations=["Exact row groups for all known qualified IDs over the conservative fixed quote window.",
          "Whole-container caps are file sizes, not projected Parquet column page byte counts.",
          "Sixty prior physical-cache lanes still need consumer acceptance. No proof of all relevant provider observations."]))
    print(json.dumps(dict(readset=planned,totals=dict(totals),used=len(uses),ref=len(refs),out=len(out),
         unresolved=len(unresolved)),ensure_ascii=False))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("input",type=Path);p.add_argument("out",type=Path)
    a=p.parse_args()
    need(all(q.parent==HERE and q.resolve()==q for q in (a.input,a.out)) and not a.out.exists(),
         "owned_reference_and_new_plan")
    build(a.input,a.out)
