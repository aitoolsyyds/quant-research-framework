"""Validate all output keys and the independently stated rank/clock examples."""
import argparse
from collections import Counter
from datetime import timedelta
from fractions import Fraction
from hashlib import sha256
import gzip
import io
import json
from math import isfinite
from pathlib import Path

from common import CAPS,HERE,at,doc,header,need,pin,read,result_key,save,wire
from prepare import npz


def compare(ref, goldref, out, target):
    r=doc(ref);header(r)
    g=doc(goldref)
    need(g["scope"]==r["scope"] and g["effects"] is False,"precommitted_comparison_scope")
    sample={tuple(p["key"]):p for p in g["values"]}
    need(len(sample)==len(g["values"]) and len(sample)>0,"unique_expected_samples")
    result=doc(pin(out/"RESULT_READY.json"))
    need(result["request"]==ref and result["effects"] is False and result["sources"]==26,
         "exact_producer_commit")
    mask=npz(r["input"]["output_mask"])
    sources={q["source_id"]:q for q in r["sources"]}
    dates=mask["observations"].tolist()
    b=r["scope"]["bucket"]
    grid={(date,int(native),sid,"raw") for date,row in zip(dates,mask["state"],strict=True)
          for native,state in zip(mask["native"],row,strict=True) if int(native)%64==b and state==1
          for sid in sources}
    calendar=doc(r["input"]["calendar"])["calendar"]
    slot={q["period_id"]:i for i,q in enumerate(calendar)}
    roster=npz(r["input"]["reference_mask"])
    proofs={x["period"]:x for x in doc(r["input"]["node_proofs"])["nodes"]}
    own_counts={d:Counter(row.tolist()) for d,row in zip(roster["dates"].tolist(),roster["state"],strict=True)}
    seen=set();checked=set();states=Counter();hash_keys=sha256()
    read_trace=0
    evaluated=set()
    def ranges(root):
        result={}
        for f,groups in root["leaf_ranges"].items():
            spans=[q for _,inner in groups for q in inner]
            need(spans and all(a<=b for a,b in spans),"valid_compact_leaf_ranges")
            result[f]=(min(a for a,_ in spans),max(b for _,b in spans))
        return result
    def union(a,b):
        for f,(i,j) in b.items():
            m,n=a.get(f,(i,j))
            a[f]=(min(m,i),max(n,j))
        return a
    for part, trace in zip(result["files"][::2],result["files"][1::2],strict=True):
        need(Path(part["path"]).parent==Path(trace["path"]).parent==out,"owned_partition")
        traces=json.loads(gzip.decompress(read(trace,CAPS["output_bytes"])))
        for name,row in traces.items():
            cal=calendar[row["index"]]
            day=cal["period_id"]
            proof=proofs[day]
            proof_valid=proof["known_at"] is not None and at(proof["known_at"])<=at(cal["close_at"]) and proof["complete"]
            context=row["qualification_source"]
            if proof_valid:
                wanted=own_counts[day]
                need(context==dict(locator=proof["locator"],own_asof=cal["close_at"],
                        eligible=wanted[1],excluded=wanted[0],unknown=wanted[2]) and
                     row["qualified_reference_n"]==wanted[1],"own_date_reference_membership_proof")
                if wanted[2]:
                    need(any("UNRESOLVED_REFERENCE_POOL" in x for x in row["held_reasons"]),"unknown_does_not_impute_membership")
            else:
                need(context=="REFERENCE_PROOF_UNAVAILABLE_AT_OWN_CLOSE" and row["qualified_reference_n"]==0 and
                     any("MISSING_BOUND_REFERENCE_POOL" in x for x in row["held_reasons"]),"future_or_missing_pool_rejected")
            need(row["latest_required_clock"] is None or at(row["latest_required_clock"])<=at(cal["input_ready_at"]),
                 "node_consumption_clock")
            for child in row["direct_dependencies"]["parent_node_ids"]:
                need(child in traces and traces[child]["index"]<=row["index"],"node_dag_own_asof")
            evaluated.add(name)
        memo={}
        visiting=set()
        def node_ranges(name):
            if name not in memo:
                need(name not in visiting,"acyclic_node_dependency_proof")
                visiting.add(name)
                root=traces[name]["direct_dependencies"]
                bounds=ranges(root)
                for child in root["parent_node_ids"]:
                    union(bounds,node_ranges(child))
                memo[name]=bounds
                visiting.remove(name)
            return memo[name]
        for line in gzip.GzipFile(fileobj=io.BytesIO(read(part,CAPS["output_bytes"]))):
            row=json.loads(line);k=tuple(result_key(row))
            need(k not in seen and k in grid,"all_and_only_eligible_keys")
            seen.add(k)
            hash_keys.update(wire(list(k))+b"\n")
            spec=sources[k[2]];c=calendar[slot[k[0]]]
            need(all(row[x]==spec[x] for x in ("source_version","project_version","parameters","variant_key","unit"))
                 and row["origin"]==result["origin"] and row["effects"] is False and
                 row["actual_available_at"] is row["actual_published_at"] is None,
                 "registered_formula_value_envelope")
            need(row["qualification_model_at"]==c["input_ready_at"] and
                 at(row["signal_at"])==at(c["input_ready_at"])+timedelta(seconds=1) and
                 (row["latest_input_at"] is None or at(row["latest_input_at"])<=at(row["signal_at"])),
                 "exact_output_clock")
            bounds=ranges(row["trace"])
            for child in row["trace"]["parent_node_ids"]:
                need(child in traces and traces[child]["index"]<=slot[k[0]],"complete_own_node_evidence")
                need(f"|{k[2]}|" in child,"source_specific_rank_dag")
                union(bounds,node_ranges(child))
                read_trace+=1
            hi=slot[k[0]]
            need(set(bounds)<=set(spec["fields"]) and
                 all(max(0,hi-spec["full_slots"]+1)<=a<=b<=hi for a,b in bounds.values()),
                 ("window_or_field_binding",k,bounds))
            state=row["state"];states[state]+=1
            if state=="FINITE":
                need(type(row["raw"]) is float and isfinite(row["raw"]) and
                     (row["exact"] is None or float(Fraction(row["exact"]))==row["raw"]),"finite_type")
            else:need(state in {"HELD","SOURCE_NULL"} and row["raw"] is row["exact"] is None,"null_and_held_wire")
            if k in sample:
                want=sample[k]
                need(state==want["state"] and row["exact"]==want["exact"],("independent_answer_difference",k,row["state"],row["exact"],want))
                checked.add(k)
    need(seen==grid and checked==set(sample) and dict(states)==result["states"] and
         hash_keys.hexdigest()==result["key_sha256"] and result["keys"]==len(grid),"closed_full_and_sample_axes")
    result=save(target,dict(status="passed",complete=True,scope=r["scope"],full_keys=len(seen),
              independent_samples=len(checked),differences=0,states=states,distinct_rank_nodes=len(evaluated),
              output_rank_links=read_trace,actual_arithmetic_scope="independent exact literal cases",effects=False))
    return result


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("case",type=Path);p.add_argument("receipt",type=Path)
    a=p.parse_args()
    need(a.case.is_relative_to(HERE) and a.receipt.is_relative_to(HERE),"owned_check_paths")
    case=doc(pin(a.case))
    print(json.dumps(compare(case["request"],case["gold"],Path(case["output"]),a.receipt),ensure_ascii=False))
