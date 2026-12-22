"""Derive only the ten frozen own-session reference nodes and reduce the accepted mask."""
import argparse
from collections import Counter
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import resource
import sys
import zipfile

import numpy as np

HERE=Path(__file__).resolve().parent
CROSS=HERE.with_name("other39_cross26")
sys.path.insert(0,str(CROSS))
from common import at, doc, load, need, pin, save

PLAN=CROSS/"FIRST_REFERENCE_AND_READSET.json"
PLAN_SHA="886e950bf471637b8b8ce4a6b927206dbf58db1ef175ea557f8da371d857cfe3"
UPSTREAM_MANIFEST_SHA="a06f25a9bd243390d91b9f14f16d75651f94986d46b3ebd20d4220423895d14c"
KEYS={"ELIGIBLE":1,"EXCLUDED":0,"UNKNOWN":2}
MAX_META_READ=512*2**10


class Meter:
    def __init__(self,stream,size):
        self.stream=stream
        self.size=size
        self.windows=[]
        self.bytes=0
    def seek(self,*args):return self.stream.seek(*args)
    def tell(self):return self.stream.tell()
    def seekable(self):return True
    def read(self,n=-1):
        want=self.size-self.tell() if n<0 else n
        need(0<=want<=MAX_META_READ-self.bytes,"qualification_zip_member_budget")
        at=self.tell()
        r=self.stream.read(n)
        self.windows.append([at,len(r)])
        self.bytes+=len(r)
        return r


def existing_mask(ref,accepted_index):
    p=Path(ref["path"])
    need(p.resolve()==p and p.stat().st_size==ref["bytes"],"existing_mask_stat")
    values={}
    sizes={}
    with p.open("rb") as f:
        before=os.fstat(f.fileno())
        m=Meter(f,before.st_size)
        with zipfile.ZipFile(m) as z:
            for name in ("native","state","date"):
                info=z.getinfo(name+".npy")
                need(info.file_size<=6*2**20 and info.compress_size<=MAX_META_READ,"bounded_qualification_members")
                values[name]=np.load(io.BytesIO(z.read(info)),allow_pickle=False)
                sizes[name]=dict(compressed=info.compress_size,decoded=info.file_size,crc32=f"{info.CRC:08x}")
        after=os.fstat(f.fileno())
        need((before.st_ino,before.st_mtime_ns,before.st_size)==
             (after.st_ino,after.st_mtime_ns,after.st_size),"existing_mask_stat_changed")
    ids=values["native"]
    state=values["state"]
    need(len(ids)==len(set(ids.tolist()))==21052 and state.shape==(252,21052)
         and sha256(ids.tobytes()).hexdigest()==accepted_index["static_axis_hashes"]["native"]
         and values["date"].tolist()==[a["decision_session"] for a in accepted_index["appointments"]]
         and np.isin(state,[0,1,2]).all(),"authenticated_member_schema_and_axes")
    for day,s in zip(accepted_index["dates"],state,strict=True):
        need(Counter(s.tolist())==Counter({KEYS[k]:n for k,n in day["counts"].items() if n}),
             "C136_annual_row_census")
    return values,dict(path=str(p),archive_pin=ref,read= m.bytes,read_ranges=m.windows,
                       members=sizes,full_archive_sha_recomputed=False,previous_acceptance_pinned=True)


def sha_state(ids,state):
    return sha256(np.stack((ids,state.astype(np.int64)),axis=1).astype("<i8").tobytes()).hexdigest()


def derive():
    planref=pin(PLAN)
    manifest=pin(CROSS/"delivery_manifest.json")
    need(planref["sha256"]==PLAN_SHA and manifest["sha256"]==UPSTREAM_MANIFEST_SHA,"frozen_upstream_plan")
    frozen=doc(manifest)["members"]
    for name in ("common.py","prepare.py","reference_input.py"):
        need(pin(CROSS/name)==frozen[name],"frozen_adapter_code")
    plan=doc(planref)
    boot=plan["bootstrap_reference_only"]
    inputs=boot["physical_inputs"]
    need(sum(v["bytes"] for v in inputs.values())==1670929 and
         inputs=={k:v for k,v in doc(boot["source"])["physical_input_pins"].items()
                  if k!="independent_monthly_anchor_bits"},"narrow_approved_qualification_input_set")
    d65=Path(boot["qualification"]["path"]).parent
    d65_manifest=doc(pin(d65/"delivery_manifest.json"))
    declared=d65_manifest["members"]
    qual=load(boot["qualification"],"qualification")
    body=pin(d65/"materialize.py")
    if isinstance(declared,dict):
        need(declared["materialize.py"]==body,"frozen_D65_materializer")
    loader=load(body,"_cross26_bounded_intervals")
    readset=doc(pin(d65.parent/"D_四锚点参考节点与资格供给_v63/scope/prepared_readset.json"))
    need({k:readset["files_once"][k] for k in inputs}==inputs,"D65_accepted_physical_inputs")
    qindex=doc(plan["output_first_year_index"])
    qcommit=doc(plan["output_first_year_commit"])
    need(qcommit["array"]==plan["output_and_overlap_reference_mask"] and qcommit["index"]==plan["output_first_year_index"]
         and qcommit["effects"] is False and qindex["actual_published_at"] is qindex["actual_available_at"] is None,
         "existing_output_epoch_pins")
    ledger=[]
    raw={k:loader.file_once(v,"qualification_only",ledger) for k,v in inputs.items()}
    need(sum(v["bytes"] for v in ledger)==1670929 and len({p["path"] for p in ledger})==5 and
         all(p["exact_match"] for p in ledger),"five_byte_exact_source_returns")
    inflation=doc(pin(d65/"inflate_receipt.json"))
    need(inflation["source_pin"]==inputs["compressed_prepared_intervals"]
         and inflation["status"]=="EXACT_SINGLE_MEMBER_CRC_VERIFIED","accepted_inflation_receipt")
    inflated=loader.inflate_prepared(raw.pop("compressed_prepared_intervals"),inflation["inflated_exact_bytes"],cap=boot["inflated_cap"])
    locations={Path(x["path"]).name:x for x in boot["source_files_lineage_only"]}
    calendar=load(plan["code"]["calendar"],"_reference_calendar_projection").as_sessions(raw["calendar"])
    first,last=plan["quote_dates"]
    last_model=qindex["appointments"][-1]["decision_session"]
    calendar=[dict(period_id=d["date"],close_at=d["close_at"],input_ready_at=d["ready_at"])
              for d in calendar if first<=d["date"]<=last_model]
    cal={v["period_id"]:v for v in calendar}
    nodes=[dict(key=f"DAY:{phase}",date_key=phase,domain=qual.XNAS_DOMAIN,policy=qual.DAY_POLICY,
                observation=phase,asof_at=cal[phase]["close_at"],known_at_model=cal[phase]["close_at"],
                actual_published_at=None,actual_available_at=None,is_XNAS_roster=True) for phase in boot["dates"]]
    backend=qual.bind_engine(raw["engine"],raw["predicate"],inputs["canonical_v2_1"]["path"],
                          json.loads(raw["canonical_v2_1"]),json.loads(inflated),raw["calendar"],locations)
    del inflated
    q=qual.Qualification(backend,origin="REAL",source_pins=locations,trusted_nodes=nodes)
    ids=np.asarray(q.native_axis,dtype=np.int64)
    need(len(ids)==len(np.unique(ids))==21052,"exact_seed_candidate_axis")
    matrices=[]
    raw_locators={"master_line":[],"life_line":[],"exchange_line":[],"sic_line":[],"transition":[],"reason":[]}
    reason_labels={}
    proofs=[]
    for rule in nodes:
        # Independent consumer reconstructs state from the reason domain rather
        # than from the chosen boolean columns, then verifies byte equality.
        d=rule["date_key"]
        frame=q.query_state(d)
        rows=q.for_node(rule,frame=frame)
        candidates=rows["candidates"]
        actual=np.asarray([KEYS[v["state"]] for v in candidates],dtype=np.uint8)
        candidate_ids=np.asarray([v["native_security_id"] for v in candidates],dtype=np.int64)
        alternative=np.fromiter((2 if reason.startswith("UNKNOWN_") else
                           1 if reason=="ELIGIBLE_VENDOR_RECONSTRUCTION" else 0
                           for reason in frame.eligibility_reason.tolist()),dtype=np.uint8,count=len(ids))
        again=np.array([KEYS[key] for key in ("EXCLUDED","ELIGIBLE","UNKNOWN")],dtype=np.uint8)
        counts=Counter(x["state"] for x in candidates)
        label=[reason_labels.setdefault(v["reason"],len(reason_labels)) for v in candidates]
        need(np.array_equal(ids,candidate_ids) and np.array_equal(actual,alternative)
             and rows["roster_consumable"] and rows["policy"]==qual.DAY_POLICY and
             at(rows["modeled_known_at"])==at(cal[d]["close_at"]) and
             rows["actual_published_at"] is rows["actual_available_at"] is None,
             ("independent_reference_structure",d))
        for k in ("master_line","life_line","exchange_line","sic_line"):
            raw_locators[k].append([v["locators"].get(k,0) for v in candidates])
        raw_locators["transition"].append([v["transition_adjacent"] for v in candidates])
        raw_locators["reason"].append(label)
        matrices.append(actual)
        proofs.append(dict(period=d,asof_at=rule["asof_at"],known_at=rule["known_at_model"],
                     complete=True,locator=rule["key"],counts=dict(counts),digest=sha_state(ids,actual),
                     reason_domain_check="21052_MATCH"))
        need(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=2**30,"reference_derivation_RSS")
    del backend,q
    seed=dict(native=ids,state=np.asarray(matrices),dates=np.asarray(boot["dates"]))
    accepted, meta_ledger=existing_mask(plan["output_and_overlap_reference_mask"],qindex)
    align=load(frozen["reference_input.py"],"_frozen_C136_decision_rebase")
    ref,output,all_proofs=align.rebase(calendar,plan["reference_dates"],qindex,accepted,seed,proofs)
    need(ref["state"].shape==(261,21052) and output["state"].shape==(252,21052)
         and np.array_equal(output["state"],accepted["state"]),"reference_output_separate_and_accepted_unchanged")
    extra={
      "reason":np.asarray(raw_locators["reason"],dtype=np.uint8),
      "master_line":np.asarray(raw_locators["master_line"],dtype=np.int32),
      "life_line":np.asarray(raw_locators["life_line"],dtype=np.int32),
      "exchange_line":np.asarray(raw_locators["exchange_line"],dtype=np.int32),
      "sic_line":np.asarray(raw_locators["sic_line"],dtype=np.int32),
      "transition":np.asarray(raw_locators["transition"],dtype=np.bool_)}
    return (planref,plan,seed,proofs,extra,reason_labels,ref,output,all_proofs,calendar,
            locations,ledger,meta_ledger)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("out",type=Path)
    a=p.parse_args()
    out=a.out
    need(out.resolve()==out and out.parent==HERE and not out.exists(),"owned_new_qualification_output")
    out.mkdir()
    (out/"STARTED.json").write_bytes(json.dumps(dict(pid=os.getpid(),plan=PLAN_SHA,declared_inputs=1670929,
      qualification_only=True,market_body_opens=0)).encode()+b"\n")
    (planref,plan,seed,proofs,positions,reason_labels,ref,output,all_proofs,calendar,
     source_pins,ledger,meta_ledger)=derive()
    fs={}
    for name,arrays in (("reference_only",dict(seed,**positions)),("reference",ref),("output",output)):
        path=out/f"{name}.npz"
        with path.open("xb") as target:np.savez_compressed(target,**arrays)
        fs[name]=pin(path)
        with np.load(path,allow_pickle=False) as roundtrip:
            need(set(roundtrip.files)==set(arrays) and all(np.array_equal(roundtrip[k],v) for k,v in arrays.items()),
                 "exact_local_npz_roundtrip")
    fs["bootstrap_index"]=save(out/"reference_only_index.json",dict(origin="REAL",nodes=proofs,
        source_pins=source_pins,reason_codebook=reason_labels,actual_published_at=None,actual_available_at=None,
        model_only=True,policies="Own XNAS close"))
    fs["proofs"]=save(out/"node_proofs.json",dict(origin="REAL",nodes=all_proofs,source_pins=source_pins,
        actual_available_at=None,actual_published_at=None))
    fs["calendar"]=save(out/"calendar.json",dict(calendar=calendar))
    fs["read_ledger"]=save(out/"read_ledger.json",dict(source_inputs=ledger,source_bytes=1670929,
        existing_qualification_metadata=meta_ledger,seven_raw_provider_qualification_objects_opened=0,
        raw_market_or_cache_parquet_reads=0,effects=False))
    stored=save(out/"INPUT_READY.json",dict(status="REFERENCE_ONLY_NODES_AND_OWN_AXIS_ALIGNED",
        scope=dict(first=proofs[0]["period"],last=proofs[-1]["period"],unique_nodes=10,native_axis=21052,
          reference_overlap_nodes=251,output_rows=252),plan=planref,pid=os.getpid(),files=fs,
        observed_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        actual_published_at=None,actual_available_at=None,formula_calls=0,effects=False))
    print(json.dumps(stored,ensure_ascii=False))


if __name__=="__main__":
    main()
