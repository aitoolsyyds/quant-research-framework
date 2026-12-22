"""Frozen identity, schemas and source roles for the shared cross-section lane."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import importlib.util
import json
import sys

HERE=Path(__file__).resolve().parent
PIPELINE=HERE.parent
BOARD=PIPELINE.parent
NUM=BOARD/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL=BOARD/"中控/新中控接手_2026-12-01"
C47=NUM/"C_REAL动态截面34接入_v47"
CARRIER=PIPELINE/"technical_adapter/price_production_real/annual.py"
SUPPLY=NUM/"D_剩余39共享输入适配_v67/supply.py"
B144=NUM/"B_剩余39指标输出角色与全历史接口盘点_v144"
STAGE="calculation_correctness_only"
VERSION="C47_OWN_NODE_CROSS26_SHARED_INPUT_V1"
FIELDS=("open","high","low","close","volume")
PREFIX=250
RANK_PREFIX=9
SCOPE=set("001 002 003 004 008 010 013 014 015 016 018 019 020 022 029 030 033 034 037 038 040 044 045 052 055 060".split())
CODES={"NO_OBSERVATION":0,"VALID":1,"SOURCE_NULL":2,"G2_PURPOSE_QUALITY":3,
       "PRICE_ROLE_DOMAIN":4,"NEXT_SESSION_ASSUMPTION_UNPROVED":5,
       "INPUT_AFTER_OWN_ASOF":6,"UNKNOWN_ASSUMED_CLOCK":7}
CAPS=dict(rss_bytes=2**30,derived_bytes=256*2**20,bucket_buffer_bytes=128*2**20,
          active_arrow_bytes=64*2**20,output_bytes=128*2**20,disk_floor=8*2**30,threads=2,endpoint_block=8)


def need(ok, reason):
    if not ok:raise ValueError(reason)


def at(value):
    t=datetime.fromisoformat(value)
    need(t.utcoffset() is not None,"aware_cutoff_required")
    return t


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def pin(path,raw=None):
    path=Path(path)
    if raw is None:
        count=0
        digest=sha256()
        with path.open("rb") as stream:
            for block in iter(lambda:stream.read(2*2**20),b""):
                digest.update(block)
                count+=len(block)
        return dict(path=str(path),bytes=count,sha256=digest.hexdigest())
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def read(ref,cap=8*2**20):
    p=Path(ref["path"])
    need(p.resolve()==p and p.is_relative_to(BOARD) and
         not any(k.startswith("dependency_windows") for k in p.parts) and
         type(ref["bytes"]) is int and 0<=ref["bytes"]<=cap and p.stat().st_size==ref["bytes"],
         ("bounded_owned_pin",str(p)))
    with p.open("rb") as f: raw=f.read(ref["bytes"]+1)
    need(pin(p,raw)=={k:ref[k] for k in ("path","bytes","sha256")},("source_pin_drift",str(p)))
    return raw


def doc(ref):
    return json.loads(read(ref))


def load(ref,key):
    code=read(ref)
    spec=importlib.util.spec_from_file_location(key,ref["path"])
    mod=importlib.util.module_from_spec(spec)
    sys.modules[key]=mod
    exec(compile(code,ref["path"],"exec"),mod.__dict__)
    return mod


def save(path,value):
    with Path(path).open("xb") as f:f.write(wire(value)+b"\n")
    return pin(path)


def specs():
    roles=doc(pin(B144/"delivery_manifest.json"))["members"]["sources39.json"]
    all_rows=doc(roles)["records"]
    selected={r["source_id"]:r for r in all_rows if r["indicator_type"]=="日频横截面与时序混合"}
    c36=pin(NUM/"C_横截面34共享上下文_v36/exact34_specs.json")
    exact={r["source_id"]:r for r in doc(c36)}
    need(set(selected)=={f"FORMULAIC101:{s}" for s in SCOPE} and len(all_rows)==39,"exact_cross26_scope")
    records=[]
    for sid,r in sorted(selected.items()):
        src=exact[sid]
        b=src["binding"]
        need(r["source_version"]==src["source_version"] and r["project_version"]==b["project_version"]
             and r["emitted_components"]==["raw"],"frozen_source_identity")
        roles_for_formula=[f.removeprefix("stocks.") for f in r["effective_required_fields"] if f!="stocks.closeadj"]
        need(set(roles_for_formula)<=set(FIELDS) and roles_for_formula,"actual_market_roles")
        records.append(dict(source_id=sid,fields=roles_for_formula,source_version=src["source_version"],
             project_version=b["project_version"],parameters=b["parameters"],variant_key=b["variant_key"],
             full_slots=r["window"]["complete_daily_rows_under_floor_all_temporal_windows_candidate"],
             operators=r["operator_nodes"],unit="dimensionless",kernel=b["kernel_reuse_refs"]["operator"]))
    basis=pin(NUM/"C_Formulaic历史价格变化率八项_v6/return_definition_evidence.json")
    need("stocks.close(t)/stocks.close(t-1)-1" in doc(basis)["project_definition"],"frozen_returns_basis")
    return records,dict(roles=roles,c36=c36,returns=basis,
        c47_proof=pin(C47/"DELIVERY_READY.json"),d62=pin(NUM/"D_剩余39真实供给与共享读集_v62/run/source_roles_windows.json"))


def frozen_code():
    c125=doc(pin(NUM/"C_技术265六日两桶校准入口准备_v125/readset.json"))
    return dict(runtime=pin(C47/"runtime.py"),runtime_metadata=pin(C47/"readset_plan.json"),
        overlay=pin(C47/"native033_overlay.py"),supply=pin(SUPPLY),carrier=pin(CARRIER),
        frame=c125["upstream_code"]["frame"],calendar=pin(NUM/"C_技术265六日两桶校准入口准备_v125/calibrate.py"))


def header(r):
    need(r["schema_version"]==1 and r["stage"]==STAGE and r["efficacy_authorized"] is False
         and r["version"]==VERSION and r["mode"] in ("synthetic","prepared_real"),"execution_stage")


def result_key(r):
    return [r["period"],r["native"],r["source_id"],"raw"]
