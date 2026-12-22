"""Run the pinned C47 formulas over one shared ranked-reference market capsule."""
from collections import Counter
from datetime import timedelta
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import argparse
import gzip
import json
import os
import sys

import numpy as np
import pyarrow as pa

from common import (CAPS,C47,CODES,FIELDS,HERE,RANK_PREFIX,SCOPE,at,doc,header,load,need,pin,result_key,
                    save,wire)
from prepare import geometry,npz,peak,prepare

class Market:
    """After readback, memory-map one shared 5-field cache for every operator."""
    def __init__(self,directory,capsule,native):
        pins={Path(r["path"]).stem:r for r in capsule["files"]}
        opened={}
        for name in ("values","states","source_ordinals"):
            r=pins[name]
            p=directory/(name+".npy")
            need(p==Path(r["path"]) and p.stat().st_size==r["bytes"],"whole_shared_carrier_member")
            need(pin(p)==r,"shared_tape_content_drift")
            opened[name]=np.load(p,allow_pickle=False,mmap_mode="r")
        self.values,self.states,self.ordinals=(opened[k] for k in ("values","states","source_ordinals"))
        self.row={f"SHARADAR:{int(native[c])}":i for i,c in enumerate(capsule["native_columns"])}
        self.code={v:k for k,v in CODES.items()}
    def for_dates(self,calendar):
        def leaf(p,j,f):
            a=self.row[p];k=FIELDS.index(f)
            status=self.code[int(self.states[a,j,k])]
            clock=calendar[j]["input_ready_at"]
            locator=int(self.ordinals[a,j])
            # Known absence has the same session clock as the complete tape.
            if status=="NO_OBSERVATION":
                need(locator<0,"known_market_absence_locator")
                return None,"SOURCE_NULL",clock,["COVERED_NO_OBSERVATION",p,calendar[j]["period_id"],f]
            need(locator>=0,"real_market_locator")
            return (float(self.values[a,j,k]) if status=="VALID" else None,status,clock,locator)
        return leaf


def reference_pools(r,core,cal,axis,states,rr,locations):
    """D67 validates complete owned reference rosters. Unknowns remain unknown."""
    origin="ARTIFICIAL" if r["mode"]=="synthetic" else "REAL"
    native=tuple(map(int,axis))
    nodes={}
    known={}
    for i,item in enumerate(locations["nodes"]):
        day=rr[i]
        c=cal[day]
        need(item["period"]==day and item["asof_at"]==c["close_at"] and bool(item["locator"]),"own_node_date_and_locator")
        stamp=item["known_at"]
        if stamp is None or at(stamp)>at(c["close_at"]) or item["complete"] is not True:
            continue
        node=dict(is_XNAS_roster=True,date_key=day,known_at_model=stamp,asof_at=c["close_at"],
                 actual_published_at=None,actual_available_at=None)
        nodes[day]=node
        known[day]=(i,item)
    def build(node):
        i,item=known[node["date_key"]]
        state=states[i]
        groups=[frozenset(map(int,axis[state==n])) for n in (1,0,2)]
        return core.Roster(node["date_key"],origin,native,*groups,item["known_at"],item["locator"])
    pools=core.Pools(nodes,build,origin)
    # Return a lazily materialized array entry. The large excluded sets are used
    # once to prove the partition, then released; only ranks need the eligible IDs.
    out=[]
    for slot in cal.values():
        date=slot["period_id"]
        if date not in nodes:
            out.append(dict(members=[],expected_members=[],known_at=slot["close_at"],bound=False,
                            source_binding="REFERENCE_PROOF_UNAVAILABLE_AT_OWN_CLOSE"))
        else:
            p=pools.get(date)
            eligible=[f"SHARADAR:{n}" for n in sorted(p.eligible)]
            out.append(dict(members=eligible,expected_members=eligible,
                            known_at=p.model_at,bound=p.preparation_complete,
                            unknown_candidates=bool(p.unknown),unknown_count=len(p.unknown),
                            source_binding=dict(locator=p.source_locator,own_asof=nodes[date]["asof_at"],
                                 eligible=len(p.eligible),excluded=len(p.excluded),unknown=len(p.unknown))))
            pools.memo.pop(date)
    return out


def compute(r,ref,shared,out):
    header(r)
    cp=doc(pin(shared/"INPUT_READY.json"))
    need(cp["request"]==ref and not out.exists(),"shared_capsule_same_scope_and_fresh_output")
    cal=doc(r["input"]["calendar"])["calendar"]
    roster=npz(r["input"]["reference_mask"]); mask=npz(r["input"]["output_mask"])
    axis,rs,oset,_,di=geometry(r,cal,roster,mask)
    proof=doc(r["input"]["node_proofs"])
    supply=load(r["code"]["supply"],"_cross_rank_d67")
    nodes=reference_pools(r,supply,{x["period_id"]:x for x in cal},axis,rs,roster["dates"].tolist(),proof)
    mm=Market(shared,cp,axis)
    runtime=load(r["code"]["runtime"],"runtime")
    overlay=load(r["code"]["overlay"],"_cross_033_native")
    rt=overlay.NativeRuntime()
    output=[]
    for i,d in enumerate(mask["observations"].tolist()):
        p=di[d]
        names=sorted(int(n) for n in axis[(axis%64==r["scope"]["bucket"])&(oset[i]==1)])
        if names:
            gate=cal[p]["input_ready_at"]
            sig=(at(gate)+timedelta(seconds=1)).isoformat()
            output.append(dict(period_id=d,asof_index=p,output_ids=[f"SHARADAR:{n}" for n in names],
                               eligibility_known_at=gate,signal_available_at=sig))
    names=set(mm.row)
    need(output and all(set(s["output_ids"])<=names for s in output),"selected_output_key_binding")
    core=runtime.RealContext(sorted(names),cal,nodes,output[0],"daily",test_only=cp["origin"]=="ARTIFICIAL")
    core.dto["origin"]=cp["origin"]
    core.leaf_provider=mm.for_dates(cal)
    core.schedules={x["period_id"]:x for x in output}
    chunk=r["endpoint_block"]
    need(type(chunk) is int and 1<=chunk<=CAPS["endpoint_block"],"bounded_rank_cache_window")
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    out.mkdir()
    digest=sha256()
    members=[]
    counts=Counter()
    total_bytes=0
    sources=sorted(r["sources"],key=lambda s:s["source_id"])
    need(len(sources)==26 and {s["source_id"] for s in sources}==
         {f"FORMULAIC101:{s}" for s in SCOPE},"exact_cross26_request_sources")
    for i in range(0,len(output),chunk):
        block=output[i:i+chunk]
        records=[]
        traces={}
        for spec in sources:
            sid=spec["source_id"]
            actual=rt.c.request(sid)
            need(all(actual[k]==spec[k] for k in ("source_version","project_version","parameters","variant_key")),
                 "exact_registered_formula")
            core.trace_nodes={}
            core.current_source_id=sid
            core.runtime=rt
            op,short=rt.c.daily(core,sid,block[0]["asof_index"])
            # A node may read only its own period (or an earlier nested node).
            # Keep one original C47 rank cache per source and endpoint block.
            original=op.ranked
            stack=[]
            def ranked(label,t,fn,ranker=None):
                top=core.schedule["asof_index"]
                need(max(0,top-RANK_PREFIX)<=t<=top and (not stack or t<=stack[-1]),
                     ("undeclared_or_future_reference_node",sid,label,t))
                stack.append(t)
                try:return original(label,t,fn,ranker)
                finally:stack.pop()
            op.ranked=ranked
            for schedule in block:
                day=schedule["period_id"]; t=schedule["asof_index"]
                core.reset(day)
                for who in schedule["output_ids"]:
                    core.refs={};core.unknown=[];core.max_clock=None;core.known_nulls=set()
                    try:
                        raw=op.value(short,who,t)
                    except ValueError as e:
                        if str(e)!="UNPROVEN_DISTINCT_ROOT_ORDER":raise
                        core.mark(str(e));raw=None
                    held=sorted(set(core.unknown))
                    state="HELD" if held else "SOURCE_NULL" if raw is None else "FINITE"
                    payload=dict(period=day,native=int(who.split(":")[1]),source_id=sid,component="raw",
                        source_version=spec["source_version"],project_version=spec["project_version"],parameters=spec["parameters"],
                        variant_key=spec["variant_key"],unit=spec["unit"],state=state,
                        raw=float(raw) if state=="FINITE" else None,exact=str(raw) if state=="FINITE" and isinstance(raw,Fraction) else None,
                        signal_at=schedule["signal_available_at"],qualification_model_at=schedule["eligibility_known_at"],
                        latest_input_at=core.max_clock.isoformat() if core.max_clock is not None else None,
                        origin=cp["origin"],actual_available_at=None,actual_published_at=None,
                        trace=runtime.trace_root(core.refs),reasons=held or sorted(core.known_nulls) if state!="FINITE" else [],
                        effects=False)
                    records.append(payload)
            traces.update(core.trace_nodes)
        records.sort(key=result_key)
        need(len({tuple(result_key(r)) for r in records})==len(records),"duplicate_output_keys")
        for row in records:
            digest.update(wire(result_key(row))+b"\n")
            counts[row["state"]]+=1
        for name,payload in ((f"part{i:03d}.jsonl.gz",b"".join(wire(r)+b"\n" for r in records)),
                             (f"ranks{i:03d}.json.gz",wire(traces))):
            raw=gzip.compress(payload,mtime=0)
            need(total_bytes+len(raw)<CAPS["output_bytes"] and peak()<=CAPS["rss_bytes"],
                 "production_resource_cap")
            p=out/name
            with p.open("xb") as f:f.write(raw)
            total_bytes+=len(raw)
            members.append(pin(p,raw))
    need(sum(counts.values())==sum(len(x["output_ids"]) for x in output)*len(sources),"complete_registered_keys")
    return save(out/"RESULT_READY.json",dict(request=ref,shared_manifest=pin(shared/"INPUT_READY.json"),origin=cp["origin"],
                output_scope=r["scope"],states=counts,keys=sum(counts.values()),key_sha256=digest.hexdigest(),
                files=members,native_pid=os.getpid(),peak_rss_bytes=peak(),sources=len(sources),
                status="COMPUTED_PENDING_INDEPENDENT_CHECK",effects=False))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase",choices=["prepare","compute"]);p.add_argument("request",type=Path);p.add_argument("sha")
    p.add_argument("shared",type=Path);p.add_argument("output",type=Path)
    a=p.parse_args()
    need(all(b.resolve()==b and b.is_relative_to(HERE) for b in (a.request,a.shared,a.output)),
         "owned_normal_paths")
    ref=pin(a.request);need(a.sha==ref["sha256"],"request_sha")
    r=doc(ref);header(r)
    # This delivery has no real independent oracle/readset adoption.
    need(r["mode"]=="synthetic" and r["real_enabled"] is False,"real_execution_not_adopted")
    path=a.request.parent
    q=r["input"]
    need(all(Path(f["path"]).is_relative_to(path) for f in
             [q["calendar"],q["reference_mask"],q["output_mask"],q["node_proofs"],
              *[x for b in q["quote_buckets"] for x in [b["native_index"],*b["parts"]]]]),
         "owned_artificial_input_only")
    if a.phase=="prepare":
        result=prepare(r,a.shared,ref)
    else:
        result=compute(r,ref,a.shared,a.output)
    print(json.dumps(result,ensure_ascii=False))


if __name__=="__main__":
    main()
