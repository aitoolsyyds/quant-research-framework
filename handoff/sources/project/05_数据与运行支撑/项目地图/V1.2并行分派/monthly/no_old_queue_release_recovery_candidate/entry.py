"""Run the frozen MONTH61 adapter at a private path and retain its native checkpoints."""
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent/"wave2"))
from isolated_entry import install_write_boundary
from resume_monthly import checked, doc, module, need, pin


def annual_source(original):
    return checked(original).read_text()


def bound_inputs(run, node):
    """Load only the original exact annual binding, without calling produce or independent."""
    import ast
    binding=node["isolated_binding"]
    from resume_monthly import PIPE
    sys.path.insert(0,str(PIPE/"month61_first_batch_adoption_v1"))
    import annual_entry as first
    import annual
    from controls import bound, read

    scope=node["task"]["id"]
    bucket,year=map(int,scope.split(".")[1:])
    source=annual_source(binding["frozen_entry"])
    code=source[source.index("adoption = node["):source.index("env = dict(")]
    namespace={"ast":ast,"Path":Path,"PIPE":PIPE,"annual":annual,"first":first,
               "bound":bound,"read":read,"scope":scope,"bucket":bucket,"year":year,"node":node}
    exec(compile(code,binding["frozen_entry"]["path"],"exec"),namespace)
    return namespace["loaded"]


def boundary(run, phase, evidence):
    install_write_boundary(run)
    chosen=evidence["prepared_payloads"]+evidence["public_references"]
    chosen+=evidence["B_payloads"] if phase=="check" else []
    allowed={Path(p["path"]) for p in chosen}
    payload_extensions={".parquet",".zip",".gz",".arrow",".feather",".sqlite",".db",".zst"}
    def protect(event,args):
        if event=="open" and not isinstance(args[0],int):
            p=Path(os.fsdecode(args[0])).resolve()
            if p.suffix in payload_extensions:
                need(p in allowed or p.is_relative_to(run),f"Payload outside annual readset: {p}")
    sys.addaudithook(protect)


def main():
    run,phase,scope=sys.argv[1:]
    run=Path(run)
    need(run == HERE/scope and phase in ("compute","check"),"Wrong Wave 7 native scope")
    node=doc(run/f"{scope}.native_plan.json")
    binding=node["isolated_binding"]
    need(binding["adapter"]==pin(Path(__file__)),"Private adapter changed")
    evidence=doc(checked(binding["year_readset"]))
    boundary(run,phase,evidence)
    source=annual_source(binding["frozen_entry"])
    attempt=int(os.environ["PIPELINE_ATTEMPT"])
    mode=os.environ["PIPELINE_RUN_MODE"]
    ready=sorted((run/"runs"/scope/"producer_attempts").glob("*/RESULT_READY.json"))
    settled=int(ready[0].parent.name) if phase=="check" and len(ready)==1 else attempt
    need(mode in {"fresh","checkpoint"} and attempt>=1
         and (phase=="compute" or len(ready)==1),"Wrong private mode or settled compute")
    edits={
        'f"{phase}-001"':'f"{phase}-{LOCAL_ATTEMPT:03d}"',
        'os.environ["PIPELINE_ATTEMPT"] == "1"':'os.environ["PIPELINE_ATTEMPT"] == str(LOCAL_ATTEMPT)',
        'os.environ["PIPELINE_RUN_MODE"] == "fresh"':'os.environ["PIPELINE_RUN_MODE"] == LOCAL_MODE',
        'mode="fresh", index=1':'mode=LOCAL_MODE, index=LOCAL_ATTEMPT',
        'settled_compute=1':'settled_compute=LOCAL_SETTLED',
    }
    for a,b in edits.items():
        need(source.count(a)==1,f"Frozen annual adapter drift: {a}")
        source=source.replace(a,b)
    lifecycle=None
    changes=[]
    if phase=="compute":
        p=checked(binding["lifecycle"])
        lifecycle=module("_frozen_month61_lifecycle",p)
        line="loaded = annual.binding(scope, adoption, policy, inventory, row)"
        need(source.count(line)==1,"Original production lifecycle insertion point changed")
        source=source.replace(line,line+"\npatch_evidence = LIFECYCLE.install(loaded[0], EVENTS)")
        source+='\nloaded[0].save(out / "producer_attempts" / f"{LOCAL_ATTEMPT:03d}" / "LIFECYCLE_BOUNDARY_EVENTS.json", dict(patch=patch_evidence, events=EVENTS, math_changed=False))\n'
    sys.argv=[binding["frozen_entry"]["path"],phase,scope]
    exec(compile(source,binding["frozen_entry"]["path"],"exec"),{
        "__name__":"__main__","__file__":str(run/"entry.py"),"LOCAL_ATTEMPT":attempt,"LOCAL_MODE":mode,
        "LOCAL_SETTLED":settled,"LIFECYCLE":lifecycle,"EVENTS":changes,
    })


if __name__=="__main__":
    main()
