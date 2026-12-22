"""Prepare a shared, bounded market capsule. Each selected carrier is consumed once."""
from collections import Counter
from contextlib import ExitStack
from datetime import timedelta
import io
import json
from pathlib import Path
import resource
import shutil
import sys

import numpy as np

from common import (CAPS,CODES,FIELDS,HERE,PREFIX,RANK_PREFIX,at,doc,header,load,need,pin,read,save)


def peak():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=="darwin" else 1024)


def geometry(r,calendar,ref,outmask):
    scope=r["scope"]
    dates=[x["period_id"] for x in calendar]
    need(dates==sorted(set(dates)),"calendar_complete_and_ordered")
    date_to_index={p:i for i,p in enumerate(dates)}
    need(all(at(v["close_at"])<at(v["input_ready_at"]) and
             (i==len(dates)-1 or at(v["input_ready_at"])==at(calendar[i+1]["close_at"]))
             for i,v in enumerate(calendar)),"contiguous_own_session_ready_axis")
    axis=np.asarray(ref["native"])
    refstate=np.asarray(ref["state"])
    rdates=ref["dates"].tolist()
    outaxis=np.asarray(outmask["native"])
    outstate=np.asarray(outmask["state"])
    outs=outmask["observations"].tolist()
    decisions=outmask["date"].tolist()
    need(axis.dtype.kind in "iu" and all(n>0 for n in axis) and len(set(axis.tolist()))==len(axis)
         and len(axis)==(21052 if r["mode"]=="prepared_real" else scope["candidates"])
         and np.array_equal(axis,outaxis),"complete_reference_namespace_not_output_bucket")
    need(rdates==sorted(set(rdates)) and outs==sorted(set(outs)) and set(rdates+outs)<=set(dates)
         and len(outs)==scope["output_sessions"] and
         all(d.startswith(scope["year"]+"-") for d in outs) and
         min(outs)==scope["first"] and max(outs)==scope["last"],"output_and_reference_axes")
    need(refstate.dtype.kind in "iu" and outstate.dtype.kind in "iu" and
         refstate.shape==(len(rdates),len(axis)) and outstate.shape==(len(outs),len(axis)) and
         np.isin(refstate,[0,1,2]).all() and np.isin(outstate,[0,1,2]).all(),"three_state_census")
    first,last=date_to_index[outs[0]],date_to_index[outs[-1]]
    needed=dates[first-RANK_PREFIX:last+1]
    need(first>=PREFIX and rdates==needed,"exact_reference_dates_including_pre_output_nodes")
    for i,ob in enumerate(outs):
        arr=date_to_index[ob]
        need(arr+1<len(dates) and decisions[i]==dates[arr+1],"approved_output_next_session")
    wanted=(refstate==1).any(axis=0)|((outstate==1)&(axis%64==scope["bucket"])).any(axis=0)
    return axis,refstate,outstate,np.flatnonzero(wanted),date_to_index


def npz(ref):
    with np.load(io.BytesIO(read(ref,64*2**20)),allow_pickle=False) as z:
        return {k:z[k] for k in z.files}


def prepare(r,out,request,*,permit_real=False):
    header(r)
    origin="ARTIFICIAL" if r["mode"]=="synthetic" else "REAL"
    need((origin=="ARTIFICIAL" and r["real_enabled"] is False) or permit_real,
         "real_shared_preparation_not_adopted")
    data=r["input"]
    calendar=doc(data["calendar"])["calendar"]
    roster=npz(data["reference_mask"])
    output=npz(data["output_mask"])
    axis,refstates,outstates,columns,di=geometry(r,calendar,roster,output)
    proof=doc(data["node_proofs"])
    need(proof["origin"]==origin and len(proof["nodes"])==len(roster["dates"]) and
         [d["period"] for d in proof["nodes"]]==roster["dates"].tolist() and
         proof["actual_published_at"] is proof["actual_available_at"] is None,"dated_reference_proofs")
    model=r["input"]
    core=load(r["code"]["supply"],"_cross_d67_supply")
    frames=load(r["code"]["carrier"],"_cross_shared_carrier")
    hasher=load(r["code"]["frame"],"_cross_verified_frame")
    part_by_bucket={int(b["bucket"]):b for b in model["quote_buckets"]}
    selected={int(axis[i]):j for j,i in enumerate(columns)}
    need(set(n%64 for n in selected)<=set(part_by_bucket) and len(part_by_bucket)==len(model["quote_buckets"]),
         "no_rank_pool_member_missing_from_shared_carrier")
    physical=[p["path"] for bucket in part_by_bucket.values() for p in bucket["parts"]]
    need(len(set(physical))==len(physical),"shared_market_open_once")
    shape=(len(selected),len(calendar),len(FIELDS)); n,t,f=shape
    control_bytes=2*len(axis)*len(calendar)+64*2**20
    need(n*t*(9*f+8)+control_bytes<=CAPS["derived_bytes"],"shared_tape_resource")
    need(not out.exists() and shutil.disk_usage(out.parent).free>=CAPS["disk_floor"]+CAPS["derived_bytes"],
         "exclusive_and_bounded_shared_tape")
    out.mkdir()
    def array(name,dtype,shape,fill):
        a=np.lib.format.open_memmap(out/(name+".npy"),mode="w+",dtype=dtype,shape=shape)
        a[:]=fill
        return a
    values=array("values","<f8",shape,0)
    states=array("states","u1",shape,0)
    ordinals=array("source_ordinals","<i8",(n,t),-1)
    recorded=[]; count=Counter()
    for b,body in sorted(part_by_bucket.items()):
        ids={p for p in selected if p%64==b}
        if not ids:continue
        index=doc(body["native_index"])
        need(index["blocking_input_issues"] is False and not index["native_coverage_unresolved"] and
             not index["duplicate_native_date_rows"],"unresolved_prepared_observation_coverage")
        known=set(index["natives_without_observations"])
        require_observed=index["observations"]
        need(all((str(p) in require_observed) != (p in known) for p in ids),"each_native_prepared_or_known_absent")
        files={r["path"]:r for r in body["parts"]}
        upper=r["scope"]["last"]; lower=calendar[0]["period_id"]
        clipped={str(p):dict(info,windows=[w for w in info["windows"] if w["day_end"]>=lower and w["day_start"]<=upper])
                 for p in ids if (info:=require_observed.get(str(p))) is not None}
        opened=sorted({w["path"] for x in clipped.values() for w in x["windows"]})
        projected=[files[p] for p in opened]
        with ExitStack() as stack:
            f=frames.Frames(dict(parts=projected,prepared_encoded_cap=CAPS["bucket_buffer_bytes"]),
                {"observations":clipped},stack,hasher,CAPS["active_arrow_bytes"])
            for p in sorted(ids):
                for raw in f.native(p,upper):
                    session=raw["date"].isoformat()
                    if session<lower:continue
                    need(session in di and raw["source_namespace_id"]==1 and
                         raw["published_at"] is raw["available_at"] is None and
                         (raw.get("origin",origin)==origin),"exact_market_date_origin_and_namespace")
                    i,j=selected[p],di[session]
                    oid=raw["source_row_id"]
                    need(ordinals[i,j]==-1 and type(oid) is int and oid>=0,"market_ordinal_or_duplicate")
                    ordinals[i,j]=oid
                    q=dict(raw,date=session)
                    close=calendar[j]["input_ready_at"]
                    for k,field in enumerate(FIELDS):
                        need(type(q["field_issue_mask"]) is int and
                             q[field+"_purpose_quality_ready"]==((q["field_issue_mask"]&core.PRICE_MASKS[field])==0),
                             "frozen_field_mask")
                        v=core.quote_leaf(q,field,session,close,close)
                        status=v["state"] if v["state"]!="HELD" else v["reason"]
                        states[i,j,k]=CODES[status]
                        if status=="VALID":values[i,j,k]=v["value"]
                        count[status]+=1
            recorded.extend(f.reads)
        need(peak()<=CAPS["rss_bytes"],"projected_preparation_peak")
    need(len({p["path"] for p in recorded})==len(recorded),"no_second_market_open")
    for a in (values,states,ordinals):a.flush()
    refs=[pin(out/(name+".npy")) for name in ("values","states","source_ordinals")]
    capsule=save(out/"INPUT_READY.json",dict(request=request,origin=origin,files=refs,model=model,
              native_columns=columns.tolist(),shape=list(shape),read_ledger=recorded,quote_states=count,
              actual_published_at=None,actual_available_at=None,source_archive_opens=0,effects=False))
    return capsule
