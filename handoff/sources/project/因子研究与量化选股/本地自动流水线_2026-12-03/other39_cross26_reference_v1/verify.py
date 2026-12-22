"""Reconstruct committed qualification states and selected frame closures independently."""
from collections import Counter
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import sys

import numpy as np

H=Path(__file__).resolve().parent
sys.path.insert(0,str(H.with_name("other39_cross26")))
from common import at,doc,need,pin,read,save


def arrays(ref):
    with np.load(io.BytesIO(read(ref)),allow_pickle=False) as z:
        return {k:z[k] for k in z.files}


def check():
    archive=H/"real_reference_2009_2010_v1"
    ref=pin(archive/"INPUT_READY.json")
    a=doc(ref);files=a["files"];plan=doc(a["plan"])
    ledger=doc(files["read_ledger"])
    source=ledger["source_inputs"]
    need(len(source)==len({x["path"] for x in source})==5 and sum(r["bytes"] for r in source)==1670929
         and all(x["exact_match"] for x in source) and ledger["existing_qualification_metadata"]["read"]<=512*2**10,
         "bounded_actual_source_ledger")
    seed=arrays(files["reference_only"])
    derived=arrays(files["reference"])
    out=arrays(files["output"])
    boot=doc(files["bootstrap_index"])
    year=doc(plan["output_first_year_index"])
    cal={x["period_id"]:x for x in doc(files["calendar"])["calendar"]}
    native=seed["native"].tolist()
    index={x:i for i,x in enumerate(native)}
    order=np.array([index[n] for n in out["native"].tolist()])
    need(len(index)==21052 and np.array_equal(out["native"],derived["native"]) and
         len(order)==len(set(order.tolist()))==21052 and seed["state"].shape==(10,21052),
         "full_axis_and_reorder")
    codes=sorted(boot["reason_codebook"],key=boot["reason_codebook"].get)
    mapping=np.asarray([1 if name=="ELIGIBLE_VENDOR_RECONSTRUCTION" else 2 if name.startswith("UNKNOWN_") else 0
                       for name in codes],dtype=np.uint8)
    dates=[]
    for i,record in enumerate(boot["nodes"]):
        key=seed["dates"][i]
        row=seed["state"][i]
        alt=mapping[seed["reason"][i]]
        tall=dict(Counter(("EXCLUDED","ELIGIBLE","UNKNOWN")[s] for s in alt.tolist()))
        wire=np.asarray([(n,int(s)) for n,s in zip(native,row,strict=True)],dtype="<i8").tobytes()
        need(np.array_equal(alt,row) and sha256(wire).hexdigest()==record["digest"] and tall==record["counts"]
             and at(record["known_at"])==at(record["asof_at"])==at(cal[key]["close_at"])
             and record["period"]==key and key==derived["dates"][i] and np.array_equal(row[order],derived["state"][i]),
             "boot_state_reason_clock_identity")
        need(np.all(seed["master_line"][i]>0) and np.all(seed["life_line"][i]>=0),
             "candidate_source_locator_axes")
        dates.append(dict(period=str(key),counts=tall,sha256=record["digest"]))
    bases={key:i for i,key in enumerate(out["date"].tolist())}
    for j,appointment in enumerate(year["appointments"]):
        day=out["date"][j]
        vals=out["state"][j]
        tally=dict(Counter(("EXCLUDED","ELIGIBLE","UNKNOWN")[s] for s in vals.tolist()))
        need(out["observations"][j]==appointment["observation_session"] and day==appointment["decision_session"] and
             tally==year["dates"][j]["counts"] and at(appointment["qualification_asof_at"])==at(cal[day]["close_at"]),
             "frozen_annual_census_per_decision")
    for i,date in enumerate(derived["dates"][10:],10):
        need(np.array_equal(derived["state"][i],out["state"][bases[date]]),"annual_overlap_reuse_same_decision")
    refset={n for j,n in enumerate(derived["native"].tolist()) if 1 in derived["state"][:,j]}
    oset={n for j,n in enumerate(out["native"].tolist()) if n%64==44 and 1 in out["state"][:,j]}
    market_path=H/"first_bucket44_readset_v1"/"READSET_READY.json"
    rp=pin(market_path)
    m=doc(rp)
    u=doc(m["universe"])
    book={r["native"]:r for r in u["used"]}
    need(set(book)==refset|oset and u["reference_eligible"]==len(refset) and u["output_eligible"]==len(oset)
         and u["target_eligible_slots"]==int((out["state"][:,out["native"]%64==44]==1).sum()),"readset_true_union")
    union=set()
    whole=0; rows=0; objects=0
    matched={}
    for rec,b in zip(m["betweens"],plan["inputs"]["per_bucket"],strict=True):
        # All rows checked against the independent union; four differently
        # certified buckets also rejoin the upstream native index metadata.
        saved=json.loads(gzip.decompress(read(rec["plan"])))
        observed=set()
        for part in saved["market_inputs"]:
            p=part["pin"]
            whole+=p["bytes"];objects+=1
            for fr in part["frames"]:
                k=(p["path"],fr["cache_row_group"],fr["native"],fr["frame_sha256"])
                bounds=book[k[2]]
                need(k[:2] not in union and k[2]%64==rec["bucket"] and fr["required_from"]==bounds["first_dependency_day"]
                     and fr["required_through"]==bounds["last_dependency_day"] and
                     fr["stored_day_end"]>=fr["required_from"] and fr["stored_day_start"]<=fr["required_through"],
                     "complete_membership_and_date_scope")
                union.add(k[:2]);observed.add(k);rows+=fr["stored_rows"]
        if rec["bucket"] in (0,8,35,44):
            upstream=doc(b["native_index"])
            alternate={(w["path"],w["cache_row_group"],int(native),w["hash"])
               for native,item in upstream["observations"].items() if int(native) in book
               for w in item["windows"] if w["day_end"]>=book[int(native)]["first_dependency_day"]
               and w["day_start"]<=book[int(native)]["last_dependency_day"]}
            need(alternate==observed,"representative_rejoin_frozen_native_frame_metadata")
            matched[str(rec["bucket"])]=len(alternate)
    need((len(union),objects,whole,rows)==tuple(m["totals"][k] for k in
         ("frames","containers","container_equivalent_bytes","frame_rows")),"full_market_readset_census")
    return dict(status="PASS_REFERENCE_ROSTER_REASON_CLOCKS_AND_MARKET_METADATA_READSET",
        qualification_nodes=dates,candidate_positions=210520,output_days=252,reference_days=261,
        independently_joined_buckets=matched,verified_all_bucket_plans=64,readset=rp,qualification=ref,
        reference_natives=len(refset),output_natives=len(oset),
        unknown_reference_positions=int((derived["state"]==2).sum()),
        own_reference_days_with_unknown_members=int((derived["state"]==2).any(axis=1).sum()),
        output_target_slots=u["target_eligible_slots"],planned_cross26_keys=u["target_eligible_slots"]*26,
        selected_market_frames=len(union),controlled_source_payload_bytes=1670929,
        existing_mask_metadata_bytes=ledger["existing_qualification_metadata"]["read"],
        actual_qual_provider_source_reopens=0,actual_market_body_reads=0,actual_market_footer_reads=0,
        actual_independent_model_rule_reimplementation=False,
        delimitation="Independent structural state decoding and metadata joins; same adopted eligibility predicate; partial existing C136 ZIP member reads trusted by prior acceptance.",
        single_factor_efficacy_started=False)


if __name__=="__main__":
    result=save(H/"independent_readback.json",check())
    print(json.dumps(result,ensure_ascii=False))
