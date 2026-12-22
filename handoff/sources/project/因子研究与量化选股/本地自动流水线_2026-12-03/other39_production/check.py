"""Check all keys, lineage and clock fields against the supplied qualification axis and oracle."""
import argparse
from collections import Counter
from fractions import Fraction
from hashlib import sha256
import gzip
import io
import json
from math import isclose,isfinite
import os
import re
import sqlite3
from pathlib import Path

import numpy as np

from support import (HERE,PIPELINE,SOURCES,STATE_CODES,VERSION,clock,consume,document,head,key,need,pin,save,wire)


def plans(ref):
    body=document(ref);head(body)
    return body,body["carrier"] if body["mode"]=="synthetic" else document(body["plan"])


def settled_attempt(receipt, pid, require_scheduler):
    scope=os.environ.get("PIPELINE_TASK_ID")
    if scope is None:
        need(not require_scheduler,"real_requires_scheduler_proof")
        return []
    identity=os.environ["PIPELINE_TASK_IDENTITY"]
    attempt=receipt.parent
    root=attempt.parents[2]
    need(os.environ.get("PIPELINE_RECEIPT")==str(receipt) and
         attempt.parent==root/"attempts"/scope and re.fullmatch(r"check-[0-9]{3,}",attempt.name),
         "scheduler_attempt_location")
    db_path=root/"pipeline.sqlite3"
    need(db_path.is_file(),"scheduler_state_required")
    with sqlite3.connect(db_path.as_uri()+"?mode=ro",uri=True) as db:
        row=db.execute("SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts "
                       "FROM tasks WHERE id=?",(scope,)).fetchone()
    need(row is not None and row[:5]==(identity,"checking","check","fresh",1) and
         row[-1]==int(attempt.name.split("-")[1]),"fresh_calculation_exit_required")
    path=attempt.parent/f"compute-{row[-2]:03d}"/"exit.json"
    ref=pin(path)
    terminal=document(ref)
    need(terminal["schema_version"]==2 and terminal["native_exit"]==0 and
         terminal["pid"]==terminal["adapter_pid"]==pid and terminal["supervisor_pid"]!=pid and
         terminal["phase"]=="compute" and terminal["mode"]=="fresh" and terminal["reason"] is None,
         "actual_worker_terminal_identity")
    expected={"worker_launched","adapter_launched","worker_completed"}
    need(set(terminal["proofs"])==expected,"native_terminal_proof_set")
    pins=list(terminal["proofs"].values())
    for each in pins:
        need(Path(each["path"]).parent==path.parent,"attempt_proof_location")
        need(document(each)["claim_token"]==terminal["claim_token"],"settled_attempt_claim_token")
    return [ref,*pins]


def compare(request_ref,oracle_ref,out,result):
    body,plan=plans(request_ref)
    expected=document(oracle_ref)
    need(expected["status"]=="OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY" and
         expected["origin"]==body["origin"] and expected["scope"]==plan["scope"] and
         expected["effects"] is False,"frozen_independent_expectations")
    if body["origin"]=="REAL":
        need(body["independent_ready"]==oracle_ref and expected["plan"]==body["plan"],"independent_real_expected_binding")
    else:
        need(body["independent_ready"]==oracle_ref and expected["method"]=="Independent literal reference",
             "artificial_oracle_binding")
    know={}
    for item in expected["values"]:
        k=tuple(item["key"])
        need(k not in know,"duplicate_oracle_key")
        know[k]=item
    need(set(x[2] for x in know)==set(SOURCES),"oracle_covers_each_definition")
    assert expected["tolerance"]=={"abs":1e-12,"rel":1e-12}
    header=document(plan["qual_index"])
    apps=header["appointments"]
    deps={v["observation_session"]:v for v in apps}
    need(header["state_codes"]==STATE_CODES and len(deps)==len(apps),"independent_roster_metadata")
    with np.load(io.BytesIO(consume(plan["qual_npz"],plan["mask_encoded_cap"])),allow_pickle=False) as mask:
        dates=[r["observation_session"] for r in apps]
        natives=mask["native"].tolist()
        shape=mask["state"]
        need(len(dates)==shape.shape[0] and len(set(natives))==shape.shape[1] and
             [r["decision_session"] for r in apps]==mask["date"].tolist(),"independent_qualification_axes")
        owned={(day,int(n),sid,"raw") for ix,day in enumerate(dates)
               for j,n in enumerate(natives) if int(n)%64==plan["scope"]["bucket"] and shape[ix,j]==1
               for sid in SOURCES}
    ready_ref=pin(out/"RESULT_READY.json")
    ready=document(ready_ref)
    need(ready["request"]==request_ref and ready["origin"]==body["origin"] and ready["version"]==VERSION and
         ready["scope"]==plan["scope"] and ready["effects"] is False and ready["keys"]==len(owned),
         "complete_producer_manifest_identity")
    prior_proof=settled_attempt(result,ready["pid"],body["origin"]=="REAL")
    got=set()
    digest=sha256()
    sample=set()
    counts=Counter()
    terms=Counter()
    binding={r["source_id"]:r for r in plan["sources"]}
    for partition in ready["partitions"]:
        p=Path(partition["pin"]["path"])
        need(p==out/f'native={partition["native"]}.jsonl.gz',"partition_path_scope")
        n=0
        buffer=consume(partition["pin"],plan["caps"]["output_bytes"])
        with gzip.GzipFile(fileobj=io.BytesIO(buffer)) as z:
            for line in z:
                r=json.loads(line)
                k=tuple(key(r))
                need(k in owned and k not in got and r["native_security_id"]==partition["native"],"exact_unique_full_keys")
                got.add(k);n+=1
                digest.update(wire(list(k))+b"\n")
                s=r["state"]
                f=binding[k[2]]
                need(s in {"FINITE","SOURCE_NULL","HELD"} and r["origin"]==body["origin"] and
                     all(r[name]==f[name] for name in ("source_version","project_version","parameters","variant_key"))
                     and r["unit"]=="dimensionless" and r["economic_unit"]==f["unit"]
                     and r["effects"] is False and
                     r["signal_available_at"]==deps[k[0]]["score_at"] and
                     r["qualification_model_at"]==deps[k[0]]["qualification_asof_at"] and
                     r["actual_published_at"] is r["actual_available_at"] is None,
                     "source_version_units_score_or_origin")
                need(clock(r["qualification_model_at"])<=clock(r["latest_required_at"])<=clock(r["signal_available_at"])
                     and (r["latest_input_available_at"] is None or
                          clock(r["latest_input_available_at"])<=clock(r["latest_required_at"])),
                     "factor_dependency_clock")
                refs=r["dependencies"]
                identity={(x["observation"],x["field"]) for x in refs}
                need(len(refs)==len(identity) and
                     all(x["observation"]<=k[0] and x["field"] in f["fields"] for x in refs)
                     and r["input_manifest_sha256"]==plan["native_index"]["sha256"],"actual_dependency_roles")
                if s=="FINITE":
                    need(type(r["raw"]) is float and isfinite(r["raw"]) and
                         (r["exact_fraction"] is None or float(Fraction(r["exact_fraction"]))==r["raw"]),
                         "typed_finite_result")
                else:need(r["raw"] is r["exact_fraction"] is None,"typed_null_or_held")
                counts[s]+=1
                if k in know:
                    target=know[k]
                    need(s==target["state"],("sample_state",k,s,target["state"],r["reasons"]))
                    if s=="FINITE":
                        if "exact" in target:
                            need(r["exact_fraction"]==target["exact"],("sample_fraction",k,r["exact_fraction"],target["exact"]))
                            terms["exact"]+=1
                        else:
                            need(isclose(r["raw"],target["raw"],rel_tol=1e-12,abs_tol=1e-12),
                                 ("sample_tolerance",k,r["raw"],target["raw"]))
                            terms["tolerance"]+=1
                    if "reason" in target:
                        need(any(target["reason"] in x for x in r["reasons"]),("sample_reason",k))
                    sample.add(k)
        need(n==partition["keys"],"declared_partition_count")
    need(got==owned and sample==set(know) and dict(counts)==ready["states"]
         and digest.hexdigest()==ready["canonical_key_sha256"],
         "complete_full_and_independent_sample_axes")
    body=dict(schema_version=1,stage="calculation_correctness_only",efficacy_authorized=False,
              status="passed",complete=True,scope=dict(family="OTHER39-DAILY6",origin=expected["origin"],
              serial=plan["scope"],stage="calculation_correctness_only",efficacy_authorized=False),
              observed=dict(counts=dict(structure=dict(mode="full",checked=len(got),expected=len(owned),differences=0),
                 numeric=dict(mode="prespecified_sample",checked=len(sample),expected=len(know),differences=0)),
                 versions={"producer":VERSION},pins=[ready_ref,request_ref,oracle_ref,plan["qual_npz"],*prior_proof],
                 literal_finite=dict(terms),states=dict(counts)),comparison=dict(mode="tolerance",passed=True,abs=1e-12,rel=1e-12),
              limitations=["Independent arithmetic covers preregistered samples",
                           "Conditional qualification clock; actual vendor publication timestamps remain unknown"],
              artifacts=[{k:ready_ref[k] for k in ("path","sha256")}],effects=False)
    if "PIPELINE_TASK_ID" in os.environ:
        need(os.environ.get("PIPELINE_RECEIPT")==str(result),"owned_scheduler_receipt")
        body["task_id"]=os.environ["PIPELINE_TASK_ID"]
        body["task_identity"]=os.environ["PIPELINE_TASK_IDENTITY"]
    return save(result,body),body


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("request",type=Path);p.add_argument("sha256");p.add_argument("oracle",type=Path)
    p.add_argument("oracle_sha256");p.add_argument("output",type=Path);p.add_argument("receipt")
    a=p.parse_args()
    a.receipt=Path(os.environ["PIPELINE_RECEIPT"]) if a.receipt=="scheduler" else Path(a.receipt)
    need(a.request.is_relative_to(HERE) and (a.oracle.is_relative_to(HERE) or a.oracle.is_relative_to(PIPELINE/"validation")) and
         a.output.parent==HERE/"outputs" and
         (a.receipt.is_relative_to(HERE) or os.environ.get("PIPELINE_RECEIPT")==str(a.receipt))
         and not a.receipt.exists(),"scoped_readback_paths")
    x,y=pin(a.request),pin(a.oracle)
    need(x["sha256"]==a.sha256 and y["sha256"]==a.oracle_sha256,"pinned_check_inputs")
    ref,report=compare(x,y,a.output,a.receipt)
    print(json.dumps(dict(receipt=ref,counts=report["observed"]["counts"],effects=False),ensure_ascii=False))


if __name__=="__main__":
    main()
