"""Post independently accepted bucket-14 annual receipts with the shared monthly transaction."""
import argparse
from functools import partial
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
from types import FunctionType

HERE=Path(__file__).resolve().parent
EARLIER=HERE.with_name("month61_five_archive_posting_v1")/"post.py"
if sha256(EARLIER.read_bytes()).hexdigest()!="0f0de5245797cce4daf2c5419fa1d4537ae3c48cab37f38f07050a580ed79049":
    raise ValueError("MONTH61_PRIOR_POSTING_CODE_DRIFT")
spec=importlib.util.spec_from_file_location("_month61_archive_transaction",EARLIER)
shared=importlib.util.module_from_spec(spec)
spec.loader.exec_module(shared)
L=shared.ledger
PIPE=shared.PIPE
AWAIT=PIPE/"controller_checks"
EXEC=PIPE/"month61_execution_E_v1/native_state/attempts"
EVENT="MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2"
FIRST="44c72c5a6034d5b3fb26a76ee8d2e2f510f375948da1516da3cd3120a4ed7505"
FIXED_2010={
    "receipt":"e3070b47ff55de2cb2a613d27a896a1afd9e4145cfede0ba0fa26a5c95309b51",
    "compute":"080690e60580ac0c230160fe1eae6cdf124e7098b16494f65a4a4c80f5adaff8",
    "check":"1203523e991f702ef04fd462652c0d2d0df027812a2e3a52fda5594b2f96641f",
}
need=shared.need


def verify(path,digest):
    need(path.parent==AWAIT and path.name.startswith("month61_14_") and path.name.endswith("_root_acceptance.json"),
         "EXACT_MONTH61_ROOT_ACCEPTANCE_PATH")
    approved,ap=shared.doc(path,digest)
    key=approved["scope"]
    year=int(path.name.split("_")[2])
    need(2010<=year<=2025 and key==f"month61.14.{year}"
         and approved["status"]==f"ACCEPTED_MONTH61_14_{year}_SCOPED" and approved["native_exits"]==[0,0],
         "ACTUAL_ANNUAL_ACCEPTANCE_REQUIRED")
    inv,ip=shared.doc(shared.INVENTORY,shared.INV_SHA)
    (axis,)=(r for r in inv["rows"] if (r["bucket"],r["year"])==(14,year))
    n=axis["keys"]
    samples=axis["source_expectation_keys"]
    need(axis["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION" and not axis["official_receipts"]
         and (approved["formal_keys"],approved["samples"])==(n,samples),"EXACT_UNBOOKED_ANNUAL_KEY_SCOPE")
    counts=dict(structure=dict(mode="full",checked=n,expected=n,differences=0),
                numeric=dict(mode="prespecified_sample",checked=samples,expected=samples,differences=0))
    need(approved["counts"]==counts and approved["comparison"]["passed"] is True,"EXACT_ACCEPTED_CHECK_COVERAGE")
    files=FIXED_2010 if year==2010 and digest==FIRST else approved["evidence_sha256"]
    folder=EXEC/key
    result=folder/"check-001/receipt.json"
    need(approved["receipt"]==str(result),"EXACT_INDEPENDENT_RECEIPT_PATH")
    receipt,rp=shared.doc(result,files["receipt"])
    scope=receipt["scope"]
    need(receipt["status"]=="passed" and receipt["complete"] is True and receipt["task_id"]==key
         and scope["family"]=="MONTH61" and scope["year"]==year and scope["bucket"]==14
         and scope["stage"]=="calculation_correctness_only" and scope["efficacy_authorized"] is False
         and scope["full_key_sha256"]==axis["full_key_sha256"]
         and scope["sample_key_sha256"]==axis["source_expectation_keys_sha256"]
         and receipt["observed"]["counts"]==counts and receipt["comparison"]==approved["comparison"],
         "ACTUAL_INDEPENDENT_ANNUAL_RECEIPT_MISMATCH")
    native={}
    for phase in ("compute","check"):
        p=folder/f"{phase}-001/exit.json"
        control,pin=shared.doc(p,files[phase])
        need(control["phase"]==phase and control["attempt"]==1 and control["reason"] is None
             and type(control["native_exit"]) is type(control["supervisor_exit"]) is int
             and control["native_exit"]==control["supervisor_exit"]==0
             and control["sqlite_written"] is control["reconciled_orphan"] is False,"ANNUAL_NATIVE_EXIT_REQUIRED")
        native[phase]=dict(exit=pin,pid=control["pid"],wall_seconds=control["wall_seconds"])
    return dict(scope=key,formal_keys=n,independent_samples=samples,acceptance=ap,inventory=ip,receipt=rp,
                native=native,full_key_sha256=scope["full_key_sha256"],sample_key_sha256=scope["sample_key_sha256"],
                all_keys_independent_arithmetic=False,effects=False)


def changes(_ctl,state,records,*,verify_prior=shared.verify):
    raw=state["raw"]
    progress=json.loads(raw[L.PROGRESS])
    monthly=progress[shared.AXIS]
    entries=[json.loads(s) for s in raw[L.EVENTS].splitlines()]
    five=[e for e in entries if e.get("event")==shared.EVENT]
    need(len(five)==1 and five[0]["evidence"]==verify_prior(),"PRIOR_FIVE_ARCHIVES_NOT_EXACT")
    by_slot={}
    for e in entries:
        if e.get("event")==EVENT:
            record=e["evidence"]
            key=record["scope"]
            need(e["slots"]==[key] and key not in by_slot,"DUPLICATE_ANNUAL_EVENT")
            by_slot[key]=record
    base_count,base_keys=shared.NEW
    n=base_count+len(by_slot)
    k=base_keys+sum(r["formal_keys"] for r in by_slot.values())
    need((monthly["accepted_bucket_years"],monthly["accepted_keys"])==(n,k)
         and (monthly["total_bucket_years"],monthly["total_keys"])==shared.TOTAL,"MONTH61_ROLLUP_DRIFT")
    added=[]
    suffix=b""
    for r in records:
        scope=r["scope"]
        if scope in by_slot:
            need(by_slot[scope]==r,"ANNUAL_PRIOR_EVIDENCE_DRIFT")
            continue
        need(all(scope not in (e.get("slots") or []) and e.get("task_id")!=scope for e in entries),
             "MONTH61_ALREADY_POSTED_BY_OTHER_ENTRY")
        n+=1
        k+=r["formal_keys"]
        monthly.update(accepted_bucket_years=n,accepted_keys=k,percent=100*k/shared.TOTAL[1],
                       latest_receipt=r["acceptance"]["path"])
        event=dict(event=EVENT,at=L.now(),stage="calculation_correctness_only",family="MONTH61",effects=False,
                   slots=[scope],evidence=r)
        suffix+=(json.dumps(event,ensure_ascii=False,sort_keys=True)+"\n").encode()
        added.append(scope)
        by_slot[scope]=r
    if not added:
        return [],{}
    after=raw|{L.EVENTS:raw[L.EVENTS]+suffix,L.PROGRESS:L.wire(progress)}
    need(all(len(v)<=16<<20 for v in after.values()),"OFFICIAL_CONTROL_FILE_CAP")
    return added,after


def publish(ctl,records,*,work=shared.WORK,hook=lambda _:None,verify_prior=shared.verify):
    # Same recovery journal and shared lock. The fiscal index is carried through byte-for-byte.
    tx=FunctionType(L.commit.__code__,L.commit.__globals__|{"changes":partial(changes,verify_prior=verify_prior)})
    with L.writer(work):
        recovered=L.recover(ctl,work)
        old=shared.snapshot(ctl)
        added=tx(ctl,work,old,records,before_replace=hook)
        new=shared.snapshot(ctl)
        a,b=(json.loads(s["raw"][L.PROGRESS]) for s in (old,new))
        need(old["raw"][L.INDEX]==new["raw"][L.INDEX]
             and {k:v for k,v in a.items() if k!=shared.AXIS}=={k:v for k,v in b.items() if k!=shared.AXIS},
             "NONMONTH61_FIELDS_CHANGED")
    return dict(added=added,recovered=recovered or [],progress=b[shared.AXIS],evidence=records,effects=False)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("plan","post"))
    p.add_argument("receipts",nargs="+")
    a=p.parse_args()
    try:
        records=[verify(Path(path),digest) for path,digest in (s.rsplit("=",1) for s in a.receipts)]
        need(len(records)==len({r["scope"] for r in records}),"DUPLICATE_INPUT_SCOPE")
        if a.action=="plan":
            can,_=changes(shared.CTL,shared.snapshot(shared.CTL),records)
            view=dict(pid=os.getpid(),eligible=can,evidence=records,official_write=False)
        else:
            view=publish(shared.CTL,records) | {"pid":os.getpid()}
        print(json.dumps(view,ensure_ascii=False,sort_keys=True))
        return 0
    except (OSError,ValueError,KeyError,TypeError) as err:
        print(json.dumps(dict(status="REJECTED",reason=str(err),effects=False),ensure_ascii=False))
        return 2


if __name__=="__main__":
    raise SystemExit(main())
