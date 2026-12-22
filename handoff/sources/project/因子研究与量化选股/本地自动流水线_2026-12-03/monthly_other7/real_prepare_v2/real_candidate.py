"""Candidate scheduler entrypoints for future approved 201001 calculation and check."""
from argparse import ArgumentParser
from collections import Counter
from hashlib import sha256
from io import BytesIO
import gzip
import json
import math
import os
from pathlib import Path
import re

from parquet_scope import HERE, MIB, doc, publish, read, require, wire
from common import FAMILY, SOURCES, STAGE, VERSION
from calculate import calculate
from check import native_proof
from supply import clock

READY_SHA = "9c765941d071874f51226cfcf9d3dc9d8138fca24db3e90f0c4d5195cffcf1fb"
SOURCE_VERSION = "9f053398c4995651d822e90d81526d0644c6f3e5"
TASK_ID = "mom2_201001_real"
OUTPUT = HERE/"candidate_result"/"value_201001.json"
NODES = {
    "MomRev_Q5_short": "price_index",
    "MomRev_Q5_long": "price_index",
    "MomVol_Q10_short":"price_index",
    "MomVol_Q3_meanvol6_min5":"monthly_volume",
}
B_REF = HERE.parent.parent/"validation/monthly_other7_reference/actual_201001_v2/EXPECTED_READY.json"


def pin_read(path, max_bytes, expected_sha):
    pin,raw=read(path,max_bytes)
    require(pin["sha256"]==expected_sha,"FROZEN_EXACT_INPUT_SHA")
    return pin,raw


def prepared():
    ready_pin,raw=pin_read(HERE/"B_SHARED_INPUT_READY.json",MIB,READY_SHA)
    ready=json.loads(raw)
    require(ready["key_count"]==5190 and ready["source_factor_calls"]==0,"ONLY_ADOPTED_PREPARED_PACKET")
    return ready_pin,ready


def score(ready, identity):
    spec=ready["source_packet"]
    pin,raw=pin_read(spec["path"],64*MIB,spec["sha256"])
    require(pin==spec,"FIRST_MONTH_PACKET_IDENTITY")
    with gzip.GzipFile(fileobj=BytesIO(raw)) as source:
        plain=source.read(128*MIB+1)
    del raw
    require(len(plain)==ready["decoded_bytes"] and sha256(plain).hexdigest()==ready["decoded_sha256"],
            "FROZEN_PACKET_DECODE")
    packet=json.loads(plain)
    del plain
    require(packet["origin"]=="REAL_PREPARED" and packet["schedule"]["month"]=="201001","ONLY_REAL_PREPARED_201001")
    result=calculate(packet)
    result["invocation"]=dict(pid=os.getpid(),input=pin,task_id=TASK_ID,task_identity=identity)
    return publish(OUTPUT,result)


def result_key(row):
    return row["source_id"],row["security_id"],row["period_id"]


def cmp_value(actual,expected):
    return (actual is expected if expected is None else
            type(actual) is float and type(expected) is float and math.isfinite(actual)
            and actual.hex()==expected.hex())


def verify(result, expected, ready, pre):
    require(result["origin"]=="REAL_PREPARED" and result["version"]==VERSION and result["period_id"]=="201001"
            and result["strict_historical_known_at_proven"] is False, "REAL_OUTPUT_SCOPE_EXPECTED")
    require(expected["real_source_packet"]==ready["source_packet"] and expected["status"]=="FROZEN_REAL_MOM2_INDEPENDENT_EXPECTATIONS"
            and expected["full_keys"]==5190 and expected["samples"]==48
            and expected["effects"] is False,"EXACT_INDEPENDENT_REFERENCE_SCOPE")
    require(pre["period"]=="201001" and pre["full_output_keys"]==5190,"FIXED_PRESPEC_SCOPE")
    rows=result["rows"]
    keys=[list(result_key(x)) for x in rows]
    require(len(rows)==len(set(map(tuple,keys)))==5190 and sha256(wire(keys)).hexdigest()==pre["full_output_key_sha256"],
            "ALL_EXPECTED_5190_KEYS")
    selected={result_key(x):x for x in rows}
    cutoff=clock(ready["cutoff"])
    states={s:Counter() for s in SOURCES}
    for row in rows:
        source=row["source_id"]
        require(source in SOURCES and row["source_version"]==SOURCE_VERSION and row["raw_kind"]=="float64"
                and row["unit"]==("BINARY_INDICATOR" if source.endswith("MomRev") else "ORDINAL_DECILE")
                and row["actual_available_at"] is None and row["actual_published_at"] is None
                and clock(row["signal_model_at"])==cutoff and clock(row["latest_input_available_at"])<=cutoff,
                "ALL_KEYS_TYPES_AND_CAUSAL_CLOCK")
        status=row["status"]; val=row["raw"]
        require((status=="FINITE" and cmp_value(val,val) and not row["reasons"]) or
                (status in {"SOURCE_NULL","HELD"} and val is None and bool(row["reasons"])),
                "OUTPUT_NULL_IS_NOT_ZERO")
        deps=row["dependency_trace"];momentum=source.endswith("MomRev")
        require(deps["parent_node_ids"]==sorted(n for n in NODES if n.startswith("MomRev" if momentum else "MomVol"))
                and not deps["leaf_ranges"] and len(deps["count_locators"])==(0 if momentum else 1),
                "FULL_ROW_DEPENDENCY_ROLES")
        states[source][status]+=1
    require(set(result["nodes"])==set(NODES)==set(expected["ranks"]),"EXACT_RANK_NODES")
    for name, node in result["nodes"].items():
        ref=expected["ranks"][name]
        require((node["supplied"],node["expected"],node["ranked"],node["held_reasons"],node["used_clock"])
                ==(2595,ref["candidates"],ref["valid"],ref["held_reasons"],ref["used_clock"]),"RANK_EVIDENCE_DIFF")
        field=NODES[name]
        leaves=node["dependency_trace"]["leaf_ranges"]
        count=sum(z-a+1 for _,groups in leaves.get(field,[]) for a,z in groups)
        require(set(leaves)=={field} and count==ref["leaf_keys_requested"],"ALL_RANK_LEAF_KEYS")
    require({s:dict(cs) for s,cs in states.items()}==expected["status_counts"],"INDEPENDENT_FULL_STATE_COUNTS")
    require(sha256(wire([[*result_key(r),r["status"],r["raw"]] for r in rows])).hexdigest()
            ==expected["ordered_full_state_and_value_sha256"],"ALL_INDEPENDENT_STATE_VALUE_DIGEST")
    fixed=expected["sample"]
    sample_keys=[[x["source"],x["native"],x["period_id"]] for x in fixed]
    require(len(fixed)==len(set(map(tuple,sample_keys)))==48 and sample_keys==pre["expected_sample_keys"],
            "PRESPECIFIED_48_KEYS")
    for want,key in zip(fixed,sample_keys,strict=True):
        actual=selected[tuple(key)]
        require(actual["status"]==want["status"] and cmp_value(actual["raw"],want["raw"])
                and actual["reasons"]==want["reasons"]
                and clock(actual["latest_input_available_at"])==clock(want["latest_input_available_at"])
                and actual["dependency_trace"]["parent_node_ids"]==sorted(want["rank_nodes"])
                and [x["locator"] for x in actual["dependency_trace"]["count_locators"]] ==
                    ([] if want["count_locator"] is None else [want["count_locator"]]),
                "INDEPENDENT_SAMPLE_VALUE_STATE_TIME_OR_TRACE_DIFF")
    return len(rows),len(fixed)


def main():
    arg=ArgumentParser(description=__doc__)
    arg.add_argument("action",choices=("compute","check"))
    arg.add_argument("output",type=Path)
    arg.add_argument("--expected-sha256")
    cfg=arg.parse_args()
    identity=os.environ.get("PIPELINE_TASK_IDENTITY","")
    require(os.environ.get("PIPELINE_TASK_ID")==TASK_ID and re.fullmatch(r"[0-9a-f]{64}",identity) and
            os.environ.get("PIPELINE_RUN_MODE")=="fresh", "ONLY_REGISTERED_LOCAL_SCHEDULER_TASK")
    require(cfg.output==OUTPUT and OUTPUT.resolve()==OUTPUT,"EXACT_RESULT_PATH")
    ready_pin,ready=prepared()
    # Before either stage, the independently frozen expected outputs must be present.
    require(cfg.expected_sha256 is not None,"INDEPENDENT_EXPECTED_PIN_REQUIRED")
    expected_pin,expected_raw=pin_read(B_REF,MIB,cfg.expected_sha256)
    expected=json.loads(expected_raw)
    require(expected.get("real_source_packet")==ready["source_packet"] and
            expected.get("status")=="FROZEN_REAL_MOM2_INDEPENDENT_EXPECTATIONS", "EXACT_INDEPENDENT_EXPECTED_BINDING")
    if cfg.action=="compute":
        print(score(ready,identity),flush=True)
        return
    prespec_pin,prespec=doc(Path(expected["prespecified"]["path"]))
    require(prespec_pin==expected["prespecified"], "INDEPENDENT_PRESPEC_PIN")
    actual_pin,actual=doc(OUTPUT,32*MIB)
    native,receipt,task,task_identity=native_proof(actual["invocation"],ready["source_packet"])
    n,sample=verify(actual,expected,ready,prespec)
    publish(receipt,dict(schema_version=1,task_id=task,task_identity=task_identity,status="passed",complete=True,
        scope=dict(stage=STAGE,family=FAMILY,efficacy_authorized=False,kind="full_state_and_prespecified_sample"),
        observed=dict(versions=dict(execution=VERSION,checker="MOM2_REAL_FIXED201001_REFERENCE_V1"),
                      pins=[ready_pin,expected_pin,prespec_pin,actual_pin,native],
                      counts=dict(structure=dict(mode="full",checked=n,expected=5190,differences=0),
                                  numeric=dict(mode="prespecified_sample",checked=sample,expected=48,differences=0))),
        comparison=dict(mode="exact",passed=True),artifacts=[actual_pin],
        limitations=["201001 conditional native pool only","Actual vendor publication unknown","No efficacy call"]))
    print(f"201001 : {n} structural keys and {sample} independent sample comparisons",flush=True)


if __name__=="__main__":
    main()
