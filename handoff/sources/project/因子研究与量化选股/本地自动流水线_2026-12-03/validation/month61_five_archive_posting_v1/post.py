"""Post only the five adopted archived MONTH61 bucket-years to the shared ledger."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import FunctionType

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]
LEGACY=HERE.with_name("automatic_stage_acceptance_v1")
RECEIPT=PIPE/"controller_checks/month61_five_archive_root_acceptance.json"
RECEIPT_SHA="b065996b6185f238de3cf24234b1f99417d1c122c8268d5919042eafd918afc0"
INVENTORY=PIPE/"month61_autonomous_v1/inventory_v2.json"
INV_SHA="8de96efccad269796f98144439973c65f16ef1ee3d5a4dc5f8b283d3f7c4b6ed"
SLOTS={"12_2010":28060,"12_2011":26413,"13_2010":18178,"13_2011":17873,"13_2012":17263}
OLD=(224,6605934)
NEW=(229,6713721)
TOTAL=(1024,29870297)
AXIS="MONTH61_formal_axis_current"
EVENT="MONTH61_FIVE_ARCHIVED_BUCKETYEARS_ACCEPTED_V1"
CTL=PIPE.parent/"中控/新中控接手_2026-12-01"
WORK=LEGACY/"export_work"


def need(ok, reason):
    if not ok: raise ValueError(reason)


def bounded(path, digest):
    need(path.is_absolute() and path.resolve()==path and path.is_file(), "CANONICAL_CONTROL_FILE")
    with path.open("rb") as f:
        raw=f.read((4<<20)+1)
    need(0<len(raw)<=4<<20 and sha256(raw).hexdigest()==digest, "CONTROL_SHA_DRIFT:"+path.name)
    return raw,dict(path=str(path),bytes=len(raw),sha256=digest)


def doc(path, digest, pin=None):
    raw,got=bounded(path,digest)
    need(pin is None or pin==got,"COMPLETE_CONTROL_PIN")
    return json.loads(raw),got


bounded(LEGACY/"ledger.py","1b8b5f25638270ed2cd94178819e075574339c382cd6d8577f62eb38533b5926")
bounded(LEGACY/"evidence.py","dffc7b06d13579779c435a352a6f170eae6048a1d57e9a8a16375600ac11b8fb")
sys.path.insert(0,str(LEGACY))
try:
    import ledger
finally:
    sys.path.pop(0)


def verify():
    inv,ip=doc(INVENTORY,INV_SHA)
    accepted,rp=doc(RECEIPT,RECEIPT_SHA)
    listed={f"{row['bucket']:02}_{row['year']}":row for row in inv["rows"]}
    old={k:v["keys"] for k,v in listed.items() if v["route"]=="ACCEPTED_EXISTING_NO_RECOMPUTE"}
    candidates={k for k,v in listed.items() if v["route"]=="UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE"}
    need(len(listed)==len(inv["rows"])==TOTAL[0] and sum(x["keys"] for x in listed.values())==TOTAL[1]
         and (len(old),sum(old.values()))==OLD and not set(old)&set(SLOTS) and candidates==set(SLOTS),
         "MONTH61_EXACT_DISJOINT_MEMBERSHIP")
    items={v["bucket_year"]:v for v in accepted["items"]}
    need(accepted["status"]=="ACCEPTED_FIVE_ARCHIVED_BUCKETYEARS_SCOPED"
         and len(items)==len(accepted["items"])==len(SLOTS) and set(items)==set(SLOTS)
         and accepted["new_keys"]==sum(SLOTS.values()) and accepted["prespecified_samples"]==7320
         and accepted["effects"] is False and accepted["reuse_existing_computation"] is True,"ADOPTED_FIVE_ARCHIVES")
    receipts={}
    for k,keys in SLOTS.items():
        slot=listed[k]
        row=items[k]
        archived=slot["unbooked_producer"]
        slug="month61."+k.replace("_",".")
        year=k.split("_")[1]
        base=PIPE/"month61_execution_E_v1"/("archive_"+k)
        path=base/"REPLAY_VERIFIED.json"
        need(row["receipt"]==str(path) and row["formal_keys"]==keys==slot["keys"]
             and row["samples"]==1464==slot["source_expectation_keys"] and not slot["official_receipts"]
             and type(row["native_exit"]) is int and row["native_exit"]==0,"ACCEPTED_ARCHIVE_ITEM_COUNTS")
        r,p=doc(path,row["receipt_sha256"])
        need(r["status"]=="INDEPENDENT_ARCHIVE_COMPARISON_PASSED" and r["scope"]==slug
             and r["formal_keys"]==keys and r["samples"]==1464 and r["differences"]=={"sample":0,"structure":0}
             and r["full_key_sha256"]==slot["full_key_sha256"] and r["real_factor_calculation"] is False
             and r["effects"] is False and type(r["comparison_exit"]) is int and r["comparison_exit"]==0,
             "INDEPENDENT_ARCHIVE_REQUIRED")
        for field,orig in (("original_archive_entry","ready"),("original_native_exit","compute_exit"),("original_ticket","ticket")):
            pin=r[field]
            need(pin==archived[orig],"ORIGINAL_ARCHIVE_PROVENANCE")
            doc(Path(pin["path"]),pin["sha256"],pin)
        controls={}
        for field in ("readset","result"):
            pin=r[field]
            pp=Path(pin["path"])
            need(pp.is_relative_to(base),"OWNED_COMPARISON_CONTROL")
            controls[field],_=doc(pp,pin["sha256"],pin)
        readset,value=controls["readset"],controls["result"]
        need(readset["ticket"]==archived["ticket"] and readset["scope"]==slug
             and readset["real_factor_calculation"] is False and readset["effects"] is False,
             "ARCHIVE_READSET_TICKET_SCOPE")
        y=value["years"][year]
        need(value["status"]=="PASS_A97_SCOPED_ANNUAL_RESULT" and value["labels_or_effects"]==0
             and value["pid"]==r["pid"] and value["readset_sha256"]==archived["ticket"]["sha256"]
             and set(value["years"])=={year} and y["full_keys"]==keys and y["sample_keys"]==1464
             and y["differences"]=={"sample":0,"structure":0} and y["sample_states"]==row["sample_states"]
             and sum(y["sample_states"].values())==1464,"INDEPENDENT_STRUCTURE_SAMPLE_AND_NULL_COUNTS")
        receipts[slug]=dict(formal_keys=keys,independent_samples=1464,receipt=p,result=r["result"],
                            states=y["sample_states"],native_exit=0)
    return dict(inventory=ip,acceptance=rp,slots=receipts,structural_keys=sum(SLOTS.values()),independent_samples=7320,
                reused_existing_values=True,recalculation=False,all_keys_independent_arithmetic=False,effects=False)


def snapshot(ctl):
    raw={n:ledger.read(ctl/n) for n in ledger.NAMES}
    need(all(v is not None for v in raw.values()) and raw[ledger.EVENTS].endswith(b"\n"),"OFFICIAL_FILE_MISSING")
    return {"raw":raw}


def changes(ctl,state,records):
    evidence,=records
    raw=state["raw"]
    progress=json.loads(raw[ledger.PROGRESS])
    log=[json.loads(line) for line in raw[ledger.EVENTS].splitlines()]
    earlier=[e for e in log if e.get("event")==EVENT]
    m=progress[AXIS]
    counters=m["accepted_bucket_years"],m["accepted_keys"]
    need((m["total_bucket_years"],m["total_keys"])==TOTAL,"MONTH61_DENOMINATOR_DRIFT")
    if earlier:
        need(len(earlier)==1 and earlier[0]["evidence"]==evidence and counters==NEW,
             "ALREADY_POSTED_MONTH61_EVIDENCE_CONFLICT")
        return [],{}
    slots=set(evidence["slots"])
    for item in log:
        occupied=set(item.get("slots") or ())
        if isinstance(item.get("task_id"),str):
            occupied.add(item["task_id"])
        if isinstance(item.get("bucket_year"),str):
            occupied.add("month61."+item["bucket_year"].replace("_","."))
        need(not slots & occupied,"MONTH61_SLOT_ALREADY_IN_OFFICIAL_LOG")
    need(counters==OLD and len(slots)==5,"UNEXPECTED_MONTH61_PREDECESSOR_TOTALS")
    m.update(accepted_bucket_years=NEW[0],accepted_keys=NEW[1],percent=100*NEW[1]/TOTAL[1],
             latest_receipt=evidence["acceptance"]["path"])
    event=dict(event=EVENT,at=ledger.now(),stage="calculation_correctness_only",family="MONTH61",
               effects=False,slots=sorted(slots),evidence=evidence,before=list(OLD),after=list(NEW))
    ev=(json.dumps(event,ensure_ascii=False,sort_keys=True)+"\n").encode()
    after=raw | {ledger.EVENTS:raw[ledger.EVENTS]+ev,ledger.PROGRESS:ledger.wire(progress)}
    need(all(len(v)<=16<<20 for v in after.values()),"OFFICIAL_CONTROL_FILE_CAP")
    return sorted(slots),after


commit=FunctionType(ledger.commit.__code__,ledger.commit.__globals__|{"changes":changes},argdefs=ledger.commit.__defaults__)
commit.__kwdefaults__=ledger.commit.__kwdefaults__


def post(ctl,work,proof,*,hook=lambda _:None):
    with ledger.writer(work):
        repaired=ledger.recover(ctl,work)
        original=snapshot(ctl)
        added=commit(ctl,work,original,[proof],before_replace=hook)
        final=snapshot(ctl)
        a,b=(json.loads(x["raw"][ledger.PROGRESS]) for x in (original,final))
        need(original["raw"][ledger.INDEX]==final["raw"][ledger.INDEX]
             and {k:v for k,v in a.items() if k!=AXIS}=={k:v for k,v in b.items() if k!=AXIS},
             "OFFICIAL_NONMONTHLY_BYTES_OR_FIELDS_CHANGED")
        return dict(pid=os.getpid(),added=added,recovered=repaired or [],axis=b[AXIS],evidence=proof,
                    formal_fiscal_index_sha256=sha256(final["raw"][ledger.INDEX]).hexdigest(),effects=False)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=("plan","post"))
    a=p.parse_args()
    try:
        proof=verify()
        if a.command=="plan":
            added,_=changes(CTL,snapshot(CTL),[proof])
            result=dict(pid=os.getpid(),eligible=added,before=OLD,after=NEW,evidence=proof,official_write=False)
        else:
            result=post(CTL,WORK,proof)
        print(json.dumps(result,ensure_ascii=False,sort_keys=True))
        return 0
    except (OSError,TypeError,ValueError,KeyError) as exc:
        print(json.dumps({"status":"REJECTED","reason":str(exc)},ensure_ascii=False))
        return 2


if __name__=="__main__":
    raise SystemExit(main())
