"""Bind archive recovery and remaining work to the existing single queue."""
import argparse
from contextlib import ExitStack,closing
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import adopt as a
from controls import doc,need,read

HERE=a.HERE
r=a.recovery
CONFIG=HERE/"queue_config.json"
POLICY=HERE/"queue_registry.json"
RUN=HERE/"detached_once"


def command(mode):
    return [str(r.PYTHON),"-B","-u",str(HERE/"adopt.py"),mode,"--output",str(a.OUTPUT)]


def configuration():
    ctx=r.context()
    _,source,policy_pin=a.read_scope()
    cfg,_=doc(ctx["queue"]["config"]["path"],ctx["queue"]["config"])
    policy,_=doc(ctx["queue"]["registry"]["path"],ctx["queue"]["registry"])
    planner,p=doc(HERE/"adoption_plan.json")
    need(planner["original_inventory"]==source and planner["policy"]==policy_pin and
         planner["adapter"]==read(HERE/"adopt.py")[0] and planner["task"]==a.TASK,
         "BOUND_ARCHIVE_PLAN_TO_FROZEN_IMPLEMENTATION")
    rules=cfg["resource_limits"]
    template=ctx["plan"][a.ORIGINAL]["task"]
    task=dict(id=a.TASK,family="FISCAL162",command=command("finalize"),check_command=command("check"),
          outputs=[str(a.OUTPUT)],dependencies=[],resume_policy="fresh_only",cwd=str(HERE),
          inputs=[p,source,policy_pin,planner["native_source"],*{x["path"]:x for x in planner["oracle_ready"].values()}.values()],
          resource_class="fiscal_archive_metadata",check_resource_class=template.get("check_resource_class","comparison"),
          timeout_seconds=template["timeout_seconds"],max_attempts=1)
    rules["classes"]["fiscal_archive_metadata"]=dict(lane="production",rss_bytes=256*2**20,threads=2,output_bytes=a.MAX_OWN)
    cfg["tasks"].append(task)
    python=next(x for x in ctx["plan"][a.ORIGINAL]["compute"]["pins"] if x["path"]==str(r.PYTHON))
    executable=[python,planner["adapter"],planner["immutable_oracle_adapter"],ctx["code"]]
    policy["output_roots"].append(str(HERE))
    limits=rules["classes"]
    for role,cmd,resource in (("compute",task["command"],limits[task["resource_class"]]),
                               ("check",task["check_command"],limits[task["check_resource_class"]])):
        entry=dict(role=role,argv_prefix=cmd[:4],tail_regex=[re.escape(x) for x in cmd[4:]],pins=executable,
                   checkpoint_safe=False,cwd=str(HERE),limits=resource|{"timeout_seconds":task["timeout_seconds"]},
                   output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            entry["output_args"]=[2]
        policy["entries"].append(entry)
    return ctx,cfg,policy


def freeze_controls():
    _,cfg,policy=configuration()
    need(not CONFIG.exists() and not POLICY.exists(),"NEW_OWNED_QUEUE_CONTROLS_ONLY")
    from controls import publish
    publish(CONFIG,cfg)
    publish(POLICY,policy)


def bound_config():
    ctx,cfg,leg=configuration()
    pc,c=doc(CONFIG)
    pl,p=doc(POLICY)
    authored=lambda d:{k:v for k,v in d.items() if k not in {"at","effects"}}
    need(authored(pc)==cfg and authored(pl)==leg,"EXACT_UNMODIFIED_QUEUE_CANDIDATE_CONTROLS")
    root,lim,plan,versions=ctx["core"].load_plan(CONFIG,POLICY,verify_inputs=False)
    old=ctx["plan"]
    need(root==ctx["root"] and set(plan)==set(old)|{a.TASK} and all(plan[k]==n for k,n in old.items()) and
         len(plan)==10 and all(lim[x]==ctx["limits"][x] for x in
         ("production_slots","comparison_slots","memory_budget_bytes","min_free_disk_bytes")),
         "EXACT_PRESERVED_OLD_IDENTITIES_AND_RESOURCES")
    return ctx,lim,{a.TASK:plan[a.TASK],**{k:plan[k] for k in old}},versions,[c,p]


def prepare_history(ctx,row):
    core,root=ctx["core"],ctx["root"]
    source,_,_=a.read_scope()
    a.validate_controls(source)
    launch,done=core.worker_evidence(root,row)
    marker=core.terminal_proof(core.attempt_directory(root,row),launch,done)
    need(marker["native_exit"]==1 and marker["pid"]==r.ADAPTER["pid"] and marker["supervisor_pid"]==r.WORKER["pid"]
         and marker["claim_token"]==r.TOKEN and marker["proofs"]["worker_completed"]==source["actual_native"],
         "ORIGINAL_EXACT_NONZERO_COMPUTE_IDENTITY")
    return marker


def original_failure(ctx,initial):
    core=ctx["core"]
    def begin(db,plan,root,resume,resume_generation=None):
        initial(db,plan,root,resume,resume_generation)
        row=core.state.records(db)[a.ORIGINAL]
        need(row["state"]=="interrupted" and row["phase"]=="compute" and row["calculated"]==0 and
             row["compute_attempts"]==1 and row["check_attempts"]==0,
             "ORIGINAL_FAILED_ROW_CANNOT_BE_CONVERTED_TO_PASS")
        core.state.update(db,a.ORIGINAL,"failed","ORIGINAL_NATIVE_EXIT_1_COMMIT_ARCHIVE_CHECK_SEPARATE",
                previous="interrupted",compute_failures=1)
    return begin


def authorize_request(pins):
    got,_=doc(RUN/"intent.json")
    need(got["queue_controls"]==pins and got["queue_entry"]==read(HERE/"recovery_queue.py")[0],"EXACT_DETACHED_ARCHIVE_QUEUE")


def work(ctx,limits,plan,versions,pins):
    authorize_request(pins)
    core=ctx["core"]
    root=ctx["root"]
    with ExitStack() as lease:
        with core.state.conductor(root):
            fd=lease.enter_context(core.state.owner(root))
            db=lease.enter_context(closing(core.state.connect(root)))
            rows=core.state.records(db)
            source=r.ensure_queue(ctx,(rows,core.state.read_owner(db),core.state.is_paused(db),core.state.pause_generation(db)))
            need(not any(r.matching(core,p) for p in (r.OWNER,r.WORKER,r.ADAPTER)) and
                 r.WORKER["pgid"] not in core.group_rss(),"OLD_GROUP_GONE_UNDER_NEW_LOCK")
            failed=prepare_history(ctx,source)
            current=core.process_identity(os.getpid())
            need(current and current[0]==os.getpid(),"DETACHED_ACTUAL_SCHEDULER")
            owner=dict(pid=os.getpid(),pgid=current[0],start_identity=current[1])
            r.save(RUN/"original_failure_preserved.json",original_failed_terminal=failed,
                   scheduler_wait=None,own_scheduler=owner,archive_task=a.TASK)
            core.state.publish_owner(db,owner)
        orig=core.initial_state
        try:
            core.initial_state=original_failure(ctx,orig)
            native=core.execute(db,root,limits,plan,fd,False,versions)
        finally:
            core.initial_state=orig
        rows=core.state.records(db)
        accepted={k:x["state"] for k,x in rows.items()}
        clean=native==1 and accepted.get(a.ORIGINAL)=="failed" and set(accepted)==set(plan) and all(
              v=="passed" for k,v in accepted.items() if k!=a.ORIGINAL)
        r.save(RUN/"queue_result.json",frozen_core_return_code=native,scope_complete_with_original_failure_retained=clean,
               states=accepted,original_adapter_exit=1,completion_by_archive_task=a.TASK,
               queue_formula_scopes_eligible=3,old_failed_producer_restarts=0)
    return 0 if clean else native or 2


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=("write-plan","plan","dispatch","_watch","_work"))
    opt=p.parse_args()
    if opt.mode=="write-plan":
        freeze_controls()
    ctx,limits,plan,versions,pins=bound_config()
    if opt.mode in ("plan","write-plan"):
        print(json.dumps(dict(status="ARCHIVE_PLUS_EXISTING_THREE_PENDING_QUEUE_CANDIDATE",production=1,comparison=1,
             stage="calculation_correctness_only",state=str(ctx["root"]),old_identities_unchanged=9,
             eligible_new_scopes=[a.TASK,"fiscal162.201204.201205","fiscal162.201206.201207","fiscal162.201208.201209"],
             original_failed_scope=a.ORIGINAL,controls=pins,excerpt_versions=versions,identity=plan[a.TASK]["identity"],
             real_runs=0,effects=False),ensure_ascii=False))
        return 0
    if opt.mode=="dispatch":
        RUN.mkdir()
        r.save(RUN/"intent.json",queue_controls=pins,queue_entry=read(HERE/"recovery_queue.py")[0],fixed_scope=a.TASK)
        argv=[str(r.PYTHON),"-B","-u",str(HERE/"recovery_queue.py"),"_watch"]
        with (RUN/"detached.log").open("xb") as handle:
            child=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=handle,stderr=subprocess.STDOUT,start_new_session=True)
        r.save(RUN/"native_start.json",pid=child.pid,argv=argv)
        print(json.dumps(dict(pid=child.pid,path=str(RUN),effects=False)))
        return 0
    if opt.mode=="_watch":
        authorize_request(pins)
        argv=[str(r.PYTHON),"-B","-u",str(HERE/"recovery_queue.py"),"_work"]
        pid,status,why=r.native_wait(argv,RUN/"scheduler.log",7*3600)
        r.save(RUN/"native_terminal.json",pid=pid,native_exit=status,wait_stop=why,
               source="OWN_SUBPROCESS_WAIT",original_adapter_exit=1)
        return status if type(status) is int and why is None else 2
    return work(ctx,limits,plan,versions,pins)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc),file=sys.stderr)
        raise SystemExit(2)
