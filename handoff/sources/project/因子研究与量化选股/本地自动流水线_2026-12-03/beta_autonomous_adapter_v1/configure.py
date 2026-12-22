"""Produce isolated scheduler_v2 plans. The persisted activation is false."""
from pathlib import Path
import re
import sys

from beta import HERE
from common import doc,pin,save


def main():
    scopepin=pin(HERE/"scope.json")
    scope=doc(scopepin)
    tasks={}
    output=HERE/"future_outputs_v1"
    activation=HERE/"activation_preview.json"
    py=str(Path(sys.executable))
    worker=HERE/"worker.py"
    stage=dict(schema_version=1,stage="calculation_correctness_only",efficacy_authorized=False)
    def add(name,dependency=(),**data):
        tasks[name]=dict(data,output=str(output/name),dependencies=list(dependency))
        return name
    legacy=add("beta.legacy-reference",kind="legacy")
    market={m:add("beta.tail."+m,kind="tail",month=m) for m in scope["market_new_months"]}
    m=scope["representative"]["market_month"]
    b=scope["representative"]["target_bucket"]
    first=add("beta.representative-target",[legacy,market[m]],kind="beta",bucket=b,months=[m],
       references=[tasks[x]["output"] for x in (legacy,market[m])],representative=True)
    months=scope["market_old_months"][-132:]+scope["market_new_months"]
    assert len(months)==192 and months[0]=="2010-01"
    all_dep=[legacy,*market.values()]
    for bucket in range(64):
        remaining=[mo for mo in months if (bucket,mo)!=(b,m)]
        add(f"beta.bucket.{bucket:02d}",[*all_dep,first],kind="beta",bucket=bucket,months=remaining,
            representative=False,references=[tasks[x]["output"] for x in all_dep])
    allcode=[pin(HERE/name) for name in ("worker.py","plan.py","beta.py")]+[pin(HERE.parent/"other39_cross26/common.py")]
    core=[o for k,o in scope["public_code"].items() if k!="v16_endpoint"]
    bundle=save(activation,dict(stage=stage["stage"],efficacy_authorized=False,
       real_enabled=False,scope=scopepin,code=allcode+core,tasks=tasks))
    prefix=[py,"-B","-u",str(worker)]
    small=[scopepin,bundle,scope["input_acceptance"],scope["input_bundle"]]
    limits=dict(rss_bytes=1<<30,threads=2,output_bytes=64<<20,timeout_seconds=1800)
    entries=[]
    for role in ("compute","check"):
        entry=dict(role=role,argv_prefix=prefix,pins=[pin(Path(py)),*allcode,*core],
             tail_regex=[role,re.escape(str(activation)),r"beta\.(?:legacy-reference|representative-target|tail\.20(?:2[1-5])-[0-9]{2}|bucket\.[0-9]{2})",
                          re.escape(str(output))+r"/beta\.[0-9a-z\-.]+"],
             checkpoint_safe=False,cwd=str(HERE),limits=limits,
             output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            entry["output_args"]=[3]
        entries.append(entry)
    policy=save(HERE/"scheduler_preview_policy.json",dict(stage,state_dir=str(HERE/"isolated_scheduler_state_v1"),
               output_roots=[str(output)],entries=entries))
    def config(filename,names):
        unit=[]
        for name in names:
            a=tasks[name];path=a["output"]
            unit.append(dict(id=name,family="BETA1",dependencies=a["dependencies"],
                command=[*prefix,"compute",str(activation),name,path],
                check_command=[*prefix,"check",str(activation),name,path],cwd=str(HERE),
                inputs=small,outputs=[path],resume_policy="fresh_only",resource_class="beta",check_resource_class="compare",
                timeout_seconds=1800,max_attempts=1))
        c=dict(stage,scope=dict(family="BETA1",execution_disabled=True,scope_sha256=scopepin["sha256"]),
               resource_limits=dict(production_slots=1,comparison_slots=1,memory_budget_bytes=2<<30,
                 min_free_disk_bytes=8<<30,classes={k:dict(lane=l,rss_bytes=1<<30,threads=2,output_bytes=64<<20)
                    for k,l in (("beta","production"),("compare","comparison"))}),tasks=unit)
        return save(HERE/filename,c)
    a=config("scheduler_preview_full.json",list(tasks))
    b=config("scheduler_preview_representative.json",[legacy,market[m],first])
    print(len(tasks),a["sha256"],b["sha256"],policy["sha256"])

if __name__=="__main__":
    main()
