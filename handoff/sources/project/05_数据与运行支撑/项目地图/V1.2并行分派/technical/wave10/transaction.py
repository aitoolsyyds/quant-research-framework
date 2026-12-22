"""Separate native-year acceptance through the unchanged shared three-file journal."""
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import sys
from types import FunctionType

from acceptance import *

STAGE="calculation_correctness_only"
EVENT="PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1"
POST_SOURCE=FACTOR/"本地自动流水线_2026-12-03/validation/month61_annual_posting_v2/post.py"
POST_SHA="cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f"
need(pin(POST_SOURCE)["sha256"]==POST_SHA,"ORIGINAL_LEDGER_ENTRY_DRIFT")
spec=spec_from_file_location("_native_year_original_transaction",POST_SOURCE)
source=module_from_spec(spec)
spec.loader.exec_module(source)
L=source.L
WORK=source.shared.WORK


def axis(records):
    return dict(schema_version=1,native_years=len(records),registry_keys=sum(r["keys"] for r in records.values()),
                additional_unique_structure_keys=0,additional_complete_bucket_year_keys=0,
                independently_verified_std5_samples=sum(r["direct_std_samples"] for r in records.values()),
                accepted_security_years=records,efficacy_authorized=False)


def changes(_ctl,snapshot,incoming):
    raw=snapshot["raw"]
    progress=json.loads(raw[L.PROGRESS])
    events=[json.loads(line) for line in raw[L.EVENTS].splitlines()]
    current=progress.get(AXIS)
    records={} if current is None else dict(current["accepted_security_years"])
    indexed=[e for e in events if e.get("event")==EVENT]
    by_key={row["security_year"]:row for row in indexed}
    need(len(by_key)==len(indexed) and set(by_key)==set(records),"NATIVE_YEAR_EVENT_RECONCILIATION")
    need(current is None or current==axis(records),"NATIVE_YEAR_AXIS_DRIFT")
    for key,entry in by_key.items():
        need(entry["record"]==records[key] and entry["structure_keys_delta"]==entry["bucket_year_keys_delta"]==0,
             "NATIVE_YEAR_EVENT_EVIDENCE_DRIFT")
    inputs=[r["security_year"] for r in incoming]
    need(len(inputs)==len(set(inputs)),"DUPLICATE_NATIVE_YEAR_INPUT")
    added=[]
    suffix=b""
    for r in incoming:
        key=r["security_year"]
        need(key==SECKEY and r["version"]==CADENCE and r["keys"]==KEYS and r["scope_id"]==SCOPE
             and r["original_fixed_numeric"]==0 and r["direct_std_samples"]==252 and r["bucket_year_keys_added"]==0,
             "EXACT_ACCEPTED_NATIVE_YEAR_RECORD")
        if key in records:
            need(records[key]==r,"CONFLICTING_NATIVE_YEAR_EDITION")
            continue
        records[key]=r
        added.append(key)
        suffix+=encode(dict(event=EVENT,stage=STAGE,family="PRICE265",security_year=key,record=r,
                            at=L.now(),structure_keys_delta=0,bucket_year_keys_delta=0,effects=False))+b"\n"
    if not added:
        return [],{}
    progress[AXIS]=axis(records)
    after=raw | {L.PROGRESS:L.wire(progress), L.EVENTS:raw[L.EVENTS]+suffix}
    need(after[L.INDEX]==raw[L.INDEX] and all(len(x)<=16<<20 for x in after.values()),"OFFICIAL_CONTROL_FILE_CAP")
    return added,after


def plan_record(ctl,record):
    before=source.shared.snapshot(ctl)
    added,new=changes(ctl,before,[record])
    current=new or before["raw"]
    summary=json.loads(current[L.PROGRESS]).get(AXIS)
    return dict(planned=added,structure_keys_delta=0,complete_bucket_year_keys_delta=0,axis=summary,
                original_axis_unchanged=json.loads(before["raw"][L.PROGRESS]).get(BUCKET_AXIS)==
                json.loads(current[L.PROGRESS]).get(BUCKET_AXIS),read_only=True)


def post(ctl,work,record,*,before_replace=lambda _:None):
    fixture=ctl.is_relative_to(HERE/"fixtures") and work.is_relative_to(HERE/"fixtures")
    need((fixture and record["evidence_kind"]=="CLONED_TEST_ONLY") or
         (ctl==FORMAL and work==WORK and record["evidence_kind"]=="LIVE_COORDINATOR_POSTRUN"),
         "OFFICIAL_AND_TEST_IDENTITIES_MUST_NOT_MIX")
    if not fixture:
        ref=record["intake"]
        need(record==verify(match(ref),ref["sha256"]),"LIVE_VERIFICATION_REQUIRED_BEFORE_SHARED_WRITE")
    tx=FunctionType(L.commit.__code__,L.commit.__globals__|{"changes":changes})
    with L.writer(work):
        fixed=L.recover(ctl,work)
        before=source.shared.snapshot(ctl)
        added=tx(ctl,work,before,[record],before_replace=before_replace)
        after=source.shared.snapshot(ctl)
        a,b=(json.loads(view["raw"][L.PROGRESS]) for view in (before,after))
        need(a.keys()-{AXIS}==b.keys()-{AXIS} and all(a[k]==b[k] for k in a if k!=AXIS)
             and after["raw"][L.INDEX]==before["raw"][L.INDEX]
             and after["raw"][L.EVENTS].startswith(before["raw"][L.EVENTS])
             and changes(ctl,after,[record])==([],{}),"EXACT_ORIGINAL_LEDGER_POST_READBACK")
    return dict(added=added,recovered=fixed or [],axis=b[AXIS],structure_keys_delta=0,
                complete_bucket_year_keys_delta=0,official_write=not fixture and bool(added))


def main():
    role,receipt,sha,*extra=sys.argv[1:]
    path=Path(receipt)
    if role=="verify" or role=="plan":
        need(not extra,"ONE_INTAKE_REQUEST")
        record=verify(path,sha)
        view=record if role=="verify" else plan_record(FORMAL,record)
    elif role=="post-for-controller":
        grant_path,grant_sha=extra
        p=Path(grant_path)
        need(p.resolve()==p and p.is_relative_to(HERE) and pin(p)["sha256"]==grant_sha,"EXACT_CONTROLLER_GRANT")
        grant=read(p)
        need(grant==dict(issuer_chat=MOD_CHAT,decision="POST_02_PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTANCE",
                         intake=pin(path),security_year=SECKEY,ledger=str(FORMAL),lock_scope="shared three-file ledger writer"),
             "POST_GRANT_SCOPE")
        view=post(FORMAL,WORK,verify(path,sha))
    else:
        raise ValueError("COMMAND")
    print(encode(view).decode())


if __name__=="__main__":
    try:
        main()
    except (ValueError,TypeError,KeyError,OSError) as failure:
        print(encode(dict(status="REJECTED",reason=str(failure))).decode(),file=sys.stderr)
        sys.exit(2)
