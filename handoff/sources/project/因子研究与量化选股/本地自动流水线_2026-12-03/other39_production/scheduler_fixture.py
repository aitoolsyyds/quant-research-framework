"""Generate a scheduler-v2 run containing one artificial, exact-output task."""
import argparse
from pathlib import Path
import re
import sys

from fixture import build
from support import HERE,STAGE,need,pin,save


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("name")
    args=p.parse_args()
    need(args.name.isidentifier(),"fixture_identifier")
    d=HERE/args.name
    d.mkdir()
    packet=build(args.name)
    req,expected,out=packet["request"],packet["expected"],packet["output"]
    exe=str(Path(sys.executable).absolute())
    common=dict(schema_version=1,stage=STAGE,efficacy_authorized=False)
    tail=[req["path"],req["sha256"]]
    entries=[]
    task_id="other39-daily6.fixture"
    def register(role,file,opts,limits):
        command=[exe,"-B","-u",str(HERE/file)]
        entries.append(dict(role=role,argv_prefix=command,cwd=str(HERE),
            tail_regex=[re.escape(x) for x in opts],checkpoint_safe=False,
            pins=[pin(exe),pin(HERE/file),pin(HERE/"support.py")],
            output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1",
            limits=limits))
        return command+opts
    limits=dict(rss_bytes=2**30,threads=2,output_bytes=64*2**20,timeout_seconds=120)
    calc=register("compute","run.py",tail+[out],limits)
    chk=register("check","check.py",tail+[expected["path"],expected["sha256"],out,"scheduler"],limits)
    resource={k:limits[k] for k in ("rss_bytes","threads","output_bytes")}
    task=dict(id=task_id,family="OTHER39-DAILY6",dependencies=[],command=calc,check_command=chk,
              cwd=str(HERE),inputs=[req,expected],outputs=[out],resume_policy="fresh_only",
              resource_class="daily6",timeout_seconds=120,max_attempts=1)
    save(d/"config.json",dict(common,resource_limits=dict(production_slots=1,comparison_slots=1,
          memory_budget_bytes=2**30,min_free_disk_bytes=8*2**30,
          classes=dict(daily6=dict(resource,lane="production"),comparison=dict(resource,lane="comparison"))),tasks=[task]))
    save(d/"policy.json",dict(common,state_dir=str(d/"state"),output_roots=[str(HERE/"outputs")],entries=entries))


if __name__=="__main__":
    main()
