"""Create a versioned source closure with explicit static path changes and a frozen slice."""
import ast
from pathlib import Path
import shutil
import sys

from common import *


def exactly(text,old,new):
    need(text.count(old)==1,"SOURCE_SITE_DRIFT "+old)
    return text.replace(old,new,1)


def source(path,text):
    ast.parse(text,filename=str(path))
    with path.open("x",encoding="utf-8") as stream:
        stream.write(text)
    return pin(path)


def copy(old,new):
    with old.open("rb") as src,new.open("xb") as dst:
        shutil.copyfileobj(src,dst)
    ref=pin(new)
    need(ref==pin(old)|dict(path=str(new)),"COPY_MISMATCH")
    return ref


def variant_model():
    c39,a62,b56=(MODELS/name for name in ("c39","a62","b56"))
    for root in (c39,a62,b56):
        root.mkdir(parents=True)
    proof=read(V1/"VERSION_MANIFEST.json")
    original=match(proof["original_c39"])
    amended=match(proof["loaded_candidate"])
    ref=source(c39/"component.py",exactly(amended.read_text(),"P=H.parent","P=Path("+repr(str(SHELF))+")"))
    refs=[ref,*(copy(original.parent/name,c39/name) for name in ("routes135.json","runtime_bindings.json"))]
    cm=write(c39/"delivery_manifest.json",dict(version=VERSION,files=refs,source_patch=proof["prior_diff"]))
    a62_original=SHELF/"A_PRICE265跨日期人工供给_v62/scoped.py"
    raw=exactly(a62_original.read_text(),"P = H.parent","P = Path("+repr(str(SHELF))+")")
    raw=exactly(raw,'C39 = P / "C_有限窗口135共享上下文_v39"',"C39 = Path("+repr(str(c39))+")")
    a62_ref=source(a62/"scoped.py",raw)
    a62_manifest=write(a62/"delivery_manifest.json",dict(version=VERSION,c39=cm,
        files=[dict(a62_ref,relative_path="scoped.py")]))
    original_readset=SHELF/"C_技术265六日两桶校准入口准备_v125/readset.json"
    base_plan=read(original_readset)
    b56_original=match(base_plan["upstream_code"]["b56"])
    raw=exactly(b56_original.read_text(),"N=H.parent","N=Path("+repr(str(SHELF))+")")
    raw=exactly(raw,"A62=N/'A_PRICE265跨日期人工供给_v62'","A62=Path("+repr(str(a62))+")")
    sha=(line for line in raw.splitlines() if line.startswith("A62_SHA="))
    line,=sha
    raw=exactly(raw,line,"A62_SHA="+repr(a62_manifest["sha256"]))
    b56_ref=source(b56/"price_native.py",raw)
    base_plan["upstream_code"]["b56"]=b56_ref
    new_plan=write(MODELS/"C125_READSET.json",base_plan)
    old_batch=match(proof["dispatch"])
    raw=exactly(old_batch.read_text(),"PROJECT=HERE.parents[2]","PROJECT=Path("+repr(str(FACTOR))+")")
    raw=exactly(raw,"PLAN=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'","PLAN=Path("+repr(new_plan["path"])+")")
    line,=(text for text in raw.splitlines() if text.startswith("PLAN_SHA="))
    raw=exactly(raw,line,"PLAN_SHA="+repr(new_plan["sha256"]))
    local_batch=source(ENGINE/"batch.py",raw)
    return dict(c39=ref,a62=a62_ref,b56=b56_ref,readset=new_plan,batch=local_batch,
                source_owners=[pin(original),pin(a62_original),pin(b56_original),pin(old_batch),pin(original_readset)],
                c127=proof["upstream_source"])


def variant_adapter(models):
    annual_producer=PIPE/"technical_adapter/price_production_real/annual.py"
    original_annual=PIPE/"technical_adapter/price265_full_native_adapter_v1/annual.py"
    original_entry=original_annual.with_name("entry.py")
    with annual_producer.open(encoding="utf-8") as stream:
        raw=stream.read()
    raw=exactly(raw,"HERE=Path(__file__).resolve().parent","HERE=Path("+repr(str(annual_producer.parent))+")")
    raw=exactly(raw,"BASE=HERE.parent/'price_production/batch.py'","BASE=Path("+repr(models["batch"]["path"])+")")
    raw=exactly(raw,"p.is_relative_to(PROJECT) and",
      "(p.is_relative_to(PROJECT) or p == BASE or "
      "(p.suffix == '.json' and p.is_relative_to(Path("+repr(str(OUTPUTS))+")))) and")
    carrier=source(ENGINE/"carrier.py",raw)
    annual=exactly(original_annual.read_text(),"HERE=Path(__file__).resolve().parent",
                   "HERE=Path("+repr(str(original_annual.parent))+")")
    annual=exactly(annual,"from compact import Book,need,read_committed","from compact import need,read_committed\nfrom wire_book import WireBook as Book")
    annual=exactly(annual,"def run(req,out,*,appointments,targets,stop_after=None,reference=None):\n    base=PRODUCER.frozen_base()",
                   "def run(req,out,*,appointments,targets,stop_after=None,reference=None):\n    import carrier as base")
    lane=source(ENGINE/"annual_lane.py",annual)
    raw=original_entry.read_text()
    node,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=="check_product")
    check_src=ast.get_source_segment(raw,node)
    check_src=exactly(check_src,"    wanted=16 if len(targets)==1 else 56","    wanted=req['original_prespecified_sample_count']")
    checker=source(ENGINE/"checker.py",
                   "from collections import Counter\nimport json\nfrom pathlib import Path\nfrom annual_lane import MATCH, PRODUCER, expected_grid\n"
                   "from compact import need, read_committed\nfrom wire_book import WireBook as Book\n\n"+check_src+"\n")
    return dict(carrier=carrier,lane=lane,checker=checker,
                original=[pin(annual_producer),pin(original_annual),pin(original_entry),
                          pin(original_annual.with_name("compact.py")),pin(PIPE/"tech265_capacity_checkpoint_wire_v2/wire_book.py")])


def build():
    ENGINE.mkdir()
    MODELS.mkdir()
    OUTPUTS.mkdir()
    models=variant_model()
    adapters=variant_adapter(models)
    stage=read(OLD/"PREFLIGHT.json")
    control=read(OLD/"SCOPE_READY.json")
    oracle=read(OLD/"EXPECTED_READY.json")
    need(oracle["tolerance"]==dict(abs=1e-12,rel=1e-12),"FROZEN_TOLERANCE")
    need(set(DATES)<=set(stage["target_days"]) and NATIVE==stage["native"],"FROZEN_SLICE")
    original_failure=pin(WAVE/"independent_receipt/arithmetic/ROLLING_VERIFICATION.json")
    need(read(Path(original_failure["path"]))["mismatch_count"]==3,"ORIGINAL_ISSUES_PRESERVE")
    for data in stage["price_parts"]:
        need(Path(data["path"]).stat().st_size==data["bytes"],"PREPARED_SIZE")
    root_controls=[pin(OLD/name) for name in ("PREFLIGHT.json","SCOPE_READY.json","TARGETS.json","PRESPECIFIED_READY.json",
                                            "EXPECTED_READY.json","PRODUCTION_RELEASE.json")]
    installed=read(PARALLEL/"monthly/wave16/PAIR_CONFIGURATION.json")["installed_version"]
    need(match(installed["scheduler"])==SCHEDULER,"ORIGINAL_SCHEDULER")
    installed_manifest=read(match(installed["manifest"]))
    scheduler_members=[pin(INSTALLED/name) for name in sorted(installed_manifest["files"])
                       if name.startswith("scheduler_v2/")]
    for ref in scheduler_members:
        name=str(Path(ref["path"]).relative_to(INSTALLED))
        need(ref["sha256"]==installed_manifest["files"][name]["sha256"],"SCHEDULER_RELEASE_DRIFT")
    # Upstream bodies remain pinned to the precise previously released controls.
    code=[pin(path) for base in (MODELS,ENGINE) for path in sorted(base.rglob("*")) if path.is_file()]
    release=dict(version=VERSION,models=models,adapters=adapters,code=code,
                 original_controls=root_controls,original_failure=original_failure,
                 original_scheduler=installed["scheduler"],scheduler_members=scheduler_members,
                 original_output_root=pin(OLD/"runs"/str(NATIVE)/"READY.json"),
                 machine_scope=dict(native=NATIVE,scope="tech265.03.2010",days=DATES,keys=316*len(DATES)),
                 candidate_only=True,launched=False,effects=False)
    release_pin=write(RELEASE,release)
    complete,=(entry for entry in control["input_controls"] if Path(entry["path"]).name=="INPUT_COMPLETE.json")
    req=dict(stage="calculation_correctness_only",efficacy_authorized=False,mode="prepared_real",year="2010",bucket=3,
             sources=265,components=316,component_keys=316*len(DATES),task_id=TASK,family="PRICE265",native=NATIVE,
             snapshot="B54_REAL_D74_C89_2010_03_GOAL_V1",code=dict(batch=models["batch"],codec=pin(SHELF/"C_技术265列式有界对照入口_v140/codec.py")),
             component_catalog=models["readset"],calendar=control["calendar"],native_index=control["native_index"],
             input_complete=complete,parts=control["parts"],target_sha256=digest({str(NATIVE):DATES}),endpoint_block=4,
             chunk_days=4,stc_profile="PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE",
             production_profile="PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE",
             reference_only_profile="C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1",
             prepared_encoded_cap=control["prepared_bytes"],arrow_cap=128<<20,codec_cap=32<<20,rss_cap=1<<30,
             output_cap=256<<20,disk_reserve=8<<30,threads=2,original_prespecified_sample_count=0,
             input_manifest_sha256=digest({"release":release_pin,"original_input":stage["production_binding"],
                                           "target":{str(NATIVE):DATES},"version":VERSION}),
             release=release_pin,output=str(OUTPUTS/"native_slice"),original_tolerance=oracle["tolerance"])
    print(write(REQUEST,req))


if __name__=="__main__":
    build()
