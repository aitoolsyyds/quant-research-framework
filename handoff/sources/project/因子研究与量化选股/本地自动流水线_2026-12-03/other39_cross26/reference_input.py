"""Prepare reference-only bootstrap nodes and align adopted C136 decisions.

The real CLI needs a one-time adopted first-stage request. The alignment itself
can also be exercised with compact artificial axes.
"""
from pathlib import Path
import argparse
import json
import os
import sys

import numpy as np

from common import CTL,HERE,STAGE,at,doc,load,need,pin,read,save
from prepare import npz,peak


def rebase(calendar,needed,ann,annual,seed,seed_proofs):
    native=annual["native"]
    seed_ix={n:i for i,n in enumerate(seed["native"].tolist())}
    need(len(seed_ix)==len(native) and set(seed_ix)==set(native.tolist()),"same_full_candidate_namespace")
    seed_order=[seed_ix[n] for n in native.tolist()]
    decisions=[x["decision_session"] for x in ann["appointments"]]
    observations=[x["observation_session"] for x in ann["appointments"]]
    rows=annual["state"]
    need(decisions==annual["date"].tolist() and len(decisions)==len(set(decisions))
         and rows.shape==(len(decisions),len(native)),"C136_adopted_observation_decision_identity")
    seed_dates=seed["dates"].tolist()
    wanted_seed=[d for d in needed if d not in decisions]
    need(seed_dates==wanted_seed==[x["period"] for x in seed_proofs] and
         seed["state"].shape==(len(seed_dates),len(native)),"exact_reference_only_node_set")
    s=dict(zip(seed_dates,seed["state"],strict=True))
    output=dict(native=native,state=rows,date=np.asarray(decisions),observations=np.asarray(observations))
    cal={v["period_id"]:v for v in calendar}
    r=[];proofs=[]
    pref={x["period"]:x for x in seed_proofs}
    for d in needed:
        model_close=cal[d]["close_at"]
        if d in s:
            proof=pref[d]
            need(proof["asof_at"]==model_close and proof["known_at"]==model_close,"bootstrap_own_rank_cutoff")
            proofs.append(proof)
            r.append(s[d][seed_order])
        else:
            i=decisions.index(d)
            record=ann["appointments"][i]
            need(at(record["qualification_asof_at"])==at(model_close),"overlap_own_decision_clock")
            proofs.append(dict(period=d,asof_at=model_close,known_at=model_close,complete=True,
                               locator=f'C136_DECISION_ROW:{i}'))
            r.append(rows[i])
    return {"native":native,"dates":np.asarray(needed),"state":np.stack(r)},output,proofs


def run(plan,planref,out):
    boot=plan["bootstrap_reference_only"]
    source=doc(boot["source"])
    need(boot["physical_inputs"]=={k:v for k,v in source["physical_input_pins"].items()
         if k!="independent_monthly_anchor_bits"},"exact_frozen_seed_input_set")
    d65=Path(boot["qualification"]["path"]).parent
    material=pin(d65/"materialize.py")
    rules=load(boot["qualification"],"qualification")
    loader=load(material,"_cross_reuse_d65_intervals")
    calmod=load(plan["code"]["calendar"],"_cross_own_calendar")
    ledger=[]
    raw={role:loader.file_once(ref,"qualification_inputs",ledger) for role,ref in boot["physical_inputs"].items()}
    inflate=loader.inflate_prepared(raw["compressed_prepared_intervals"],37947763,cap=boot["inflated_cap"])
    locations={Path(x["path"]).name:x for x in boot["source_files_lineage_only"]}
    canonical=boot["physical_inputs"]["canonical_v2_1"]
    state=rules.bind_engine(raw["engine"],raw["predicate"],canonical["path"],json.loads(raw["canonical_v2_1"]),
                            json.loads(inflate),raw["calendar"],locations)
    del raw["compressed_prepared_intervals"],inflate
    allrows=calmod.as_sessions(raw["calendar"])
    annual=doc(plan["output_first_year_index"])
    last_decision=annual["appointments"][-1]["decision_session"]
    calendar=[dict(period_id=x["date"],close_at=x["close_at"],input_ready_at=x["ready_at"])
              for x in allrows if plan["quote_dates"][0]<=x["date"]<=plan["quote_dates"][-1] or
                     x["date"]==last_decision]
    indexed={v["period_id"]:v for v in calendar}
    nodes=[dict(key=f"DAY:{day}",date_key=day,domain=rules.XNAS_DOMAIN,policy=rules.DAY_POLICY,
          observation=day,asof_at=indexed[day]["close_at"],known_at_model=indexed[day]["close_at"],
          actual_published_at=None,actual_available_at=None,is_XNAS_roster=True) for day in boot["dates"]]
    provider=rules.Qualification(state,origin="REAL",source_pins=locations,trusted_nodes=nodes)
    need(len(provider.native_axis)==21052,"full_c136_reference_candidate_axis")
    states=[];proofs=[]
    for n in nodes:
        q=provider.for_node(n)
        need(q["roster_consumable"] and len(q["candidates"])==len(provider.native_axis),"close_ready_complete_node")
        values=[{"EXCLUDED":0,"ELIGIBLE":1,"UNKNOWN":2}[p["state"]] for p in q["candidates"]]
        states.append(values)
        proofs.append(dict(period=n["date_key"],asof_at=n["asof_at"],known_at=n["known_at_model"],complete=True,
                           locator=n["key"]))
        need(peak()<=2**30,"reference_seed_rss")
    seed=dict(native=np.asarray(provider.native_axis),state=np.asarray(states,dtype="uint8"),dates=np.asarray(boot["dates"]))
    del provider,state
    existing=npz(plan["output_and_overlap_reference_mask"])
    refs,outs,proofs=rebase(calendar,plan["reference_dates"],annual,existing,seed,proofs)
    need(not out.exists(),"exclusive_reference_prepared_destination")
    out.mkdir()
    for name,packet in (("reference",refs),("output",outs)):
        np.savez_compressed(out/(name+".npz"),**packet)
    fs=[pin(out/(n+".npz")) for n in ("reference","output")]
    fs += [save(out/"calendar.json",dict(calendar=calendar)),
           save(out/"proofs.json",dict(origin="REAL",nodes=proofs,source_pins=locations,
                actual_available_at=None,actual_published_at=None))]
    return save(out/"INPUT_READY.json",dict(plan=planref,files=fs,bootstrap_dates=boot["dates"],reads=ledger,
                existing_qualification=plan["output_and_overlap_reference_mask"],original_sources_opened=0,
                input_only=True,effects=False))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("plan",type=Path);p.add_argument("adoption",type=Path);p.add_argument("sha");p.add_argument("out",type=Path)
    a=p.parse_args()
    need(a.plan==HERE/"FIRST_REFERENCE_AND_READSET.json" and a.adoption.parent==CTL and
         a.out.parent==HERE and a.out.resolve()==a.out and not a.out.exists(),"exact_reference_only_scope")
    ref=pin(a.plan);plan=doc(ref)
    rr=pin(a.adoption);need(rr["sha256"]==a.sha,"adoption_pin")
    adopted=doc(rr)
    need(adopted["stage"]==STAGE and adopted["efficacy_authorized"] is False and
         adopted["status"]=="ADOPT_CROSS26_REFERENCE_MASK_ONLY" and adopted["plan"]==ref and
         adopted["out"]==str(a.out) and adopted["dates"]==plan["bootstrap_reference_only"]["dates"],
         "reference_only_scope_is_not_adopted")
    print(json.dumps(run(plan,ref,a.out),ensure_ascii=False))


if __name__=="__main__":
    main()
