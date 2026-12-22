"""Compile the exact 13 + 6 next-stage queue and verify its real inputs at metadata level."""
from copy import deepcopy
import os
from pathlib import Path
import re
import sys

from common import (ADOPTION_PATH,CANDIDATE_STATUS,HOME,ORACLE,PROJ,STATE,STAGE,PIPE,
                    bound,doc,load_core,need,publish,read,sha,sources,wire)
from annual_entry import SCOPE,actual_oracle_pins,bind_annual
from archive import archive_controls
from plan import code_refs,new_task

FORBIDDEN_BODIES={".parquet",".zip",".gz",".npz",".arrow",".pkl",".csv",".zst",".bin",".sqlite3"}


def compile_candidate():
    parent,parent_pin,root_pin,real_proof,real_pin=sources()
    public,public_pin=doc(HOME.parent/"month61_autonomous_v1/PUBLIC_PLAN_READY.json",
                          "1b621e2dcad625c1438023fa0eb6489c5bb36d7a9ba57dc9742b86e475c17655")
    inventory=bound(public["inventory"])
    require_scope(inventory)
    code=code_refs()
    need(code==public["code"],"AUTHORIZED_FROZEN_MONTH61_PROGRAMS")
    archive_set=bound(real_proof["archive_verification"])
    archived_regs=bound(real_proof["registration_candidate"])
    need(archive_set["status"]=="REAL_INDEPENDENT_COMPARISON_PASSED_NOT_REGISTERED" and
         archive_set["real_product_full_keys"]==107787 and archive_set["real_prespecified_comparisons"]==7320
         and archived_regs["live_activation"] is False,"EXACT_FIVE_REAL_ARCHIVE_RESULTS")
    archives={f'month61.{r["bucket"]:02}.{r["year"]}':r for r in inventory["rows"] if r["unbooked_producer"]}
    need(set(archives)=={"month61.12.2010","month61.12.2011","month61.13.2010","month61.13.2011","month61.13.2012"},
         "ONLY_FIVE_PREVIOUSLY_COMPLETED_ARCHIVES")
    evidence={}
    for a in archive_set["archives"]:
        scope=a["scope"]
        replay=bound(a["replay"])
        audit=bound(a["proof_audit"])
        archive_controls(archives[scope],inventory["legacy_paused_release_index"])
        need(replay["original_ticket"]==archives[scope]["unbooked_producer"]["ticket"] and
             replay["scope"]==scope and replay["comparison_exit"]==0 and audit["completed"] is True and
             replay["formal_keys"]==archives[scope]["keys"] and replay["samples"]==1464 and
             replay["differences"]=={"structure":0,"sample":0} and replay["effects"] is False,
             "ARCHIVE_CONTENT_CHECK_AND_ORIGINAL_IDENTITY")
        evidence[scope]=a["replay"]
    need(set(evidence)==set(archives),"COMPLETE_FIVE_ARCHIVE_PROOFS")

    # Reviewable exact bytes for one batch. The activation destination is deliberately absent here.
    settings=dict(status="ADOPTED_MONTH61_AUTONOMOUS_SCHEDULER_V1",stage=STAGE,effects=False,
        state_dir=str(STATE),inventory=public["inventory"],code=code,annual={SCOPE:actual_oracle_pins(real_proof)},
        archives={k:r["unbooked_producer"] for k,r in archives.items()},
        real_proof=real_pin,root_acceptance=root_pin,requires_settled_parent=parent_pin,
        archive_replays=evidence,first_batch_limit=True)
    draft_bytes=wire(settings)
    candidate=dict(path=str(ADOPTION_PATH),bytes=len(draft_bytes),sha256=sha(draft_bytes))
    need(not ADOPTION_PATH.exists(),"NO_REAL_ADOPTION_FILE_WRITTEN_BY_CANDIDATE")
    annual_row,=(r for r in inventory["rows"] if (r["bucket"],r["year"])==(14,2010))
    captured=[]
    attempted=[]
    guard=True

    def metadata_only(event,args):
        if not guard or event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).absolute()
        if not p.is_relative_to(PROJ):
            return
        if "dependency_windows" in str(p) or p.is_relative_to(STATE):
            attempted.append(str(p))
            raise ValueError("METADATA_PREFLIGHT_OUT_OF_SCOPE:"+str(p))
        if p.suffix in FORBIDDEN_BODIES:
            if p==PIPE.parent/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_正式月度61网格与列式原型_v66/eligibility_axes.npz":
                captured.append({"path":str(p),"bytes":p.stat().st_size,"kind":"frozen qualification mask only"})
            else:
                attempted.append(str(p))
                raise ValueError("METADATA_PREFLIGHT_FORBIDDEN_BODY:"+str(p))
    sys.addaudithook(metadata_only)
    try:
        runner,axis,prepared,chooser,(_,c,_,ctx,clocks)=bind_annual(settings,inventory,annual_row)
    finally:
        guard=False
    need(len(captured)==1 and not attempted,"ONLY_ONE_QUALIFICATION_MASK_OPEN")
    exact=axis["exact_scope"]
    reserved=runner.CAP["disk"]
    prepared_meta=bound(prepared)
    need(prepared_meta["bucket"]==14 and reserved==8*2**30
         and prepared_meta["no_fallback_to_source"] is True,"FIRST_BUCKET_PREPARED_METADATA")

    config,registry=bound(parent["config"]),bound(parent["registry"])
    original_config,original_registry=deepcopy(config),deepcopy(registry)
    core,_=load_core(parent)
    state,resources,old,old_versions=core.load_plan(Path(parent["config"]["path"]),
                                                   Path(parent["registry"]["path"]),verify_inputs=False)
    need(state==STATE and len(old)==13 and original_config["scope"]["definitions"]==527 and
         (resources["production_slots"],resources["comparison_slots"],resources["memory_budget_bytes"],
          resources["min_free_disk_bytes"])==(2,1,9*2**30,8*2**30),"UNCHANGED_REVIEWED_QUEUE_AND_RESOURCES")
    proof=dict(selected=actual_oracle_pins(real_proof),source_readset=annual_row["source_readset"],prepared=prepared)
    first,entries=new_task(SCOPE,"annual",candidate,code,resources["classes"],proof)
    first["cwd"]=str(HOME)
    first["outputs"]=[str(HOME/"runs"/SCOPE)]
    own_entry=read(HOME/"annual_entry.py")[0]
    common_entry=read(HOME/"common.py")[0]
    for cmd in (first["command"],first["check_command"]):
        cmd[3]=own_entry["path"]
        cmd[-1]=first["outputs"][0]
    for e in entries:
        cmd=first["command"] if e["role"]=="compute" else first["check_command"]
        e["argv_prefix"]=cmd[:4]
        e["tail_regex"]=[re.escape(x) for x in cmd[4:]]
        e["cwd"]=str(HOME)
        e["pins"].extend([own_entry,common_entry])
    first["inputs"].extend([real_pin,root_pin])
    tasks=[first]
    additions=list(entries)
    roots=[]
    for scope,r in sorted(archives.items()):
        task,pins=new_task(scope,"archive",candidate,code,resources["classes"],r["unbooked_producer"])
        task["inputs"].append(evidence[scope])
        tasks.append(task)
        additions.extend(pins)
        roots.append(str(Path(task["outputs"][0]).parent))
    for task in tasks:
        task["dependencies"]=sorted(old)
    config["tasks"].extend(tasks)
    registry["entries"].extend(additions)
    registry["output_roots"].append(str(HOME/"runs"))
    registry["reuse_roots"]=sorted(set(registry["reuse_roots"])|set(roots))
    need(config["tasks"][:13]==original_config["tasks"] and config["scope"]==original_config["scope"] and
         config["resource_limits"]==original_config["resource_limits"] and
         registry["entries"][:len(original_registry["entries"])]==original_registry["entries"],
         "ADDITIVE_CONTROLS_ONLY")
    draft=publish(HOME/"adoption_bytes.candidate.json",settings)
    need((draft["sha256"],draft["bytes"])==(candidate["sha256"],candidate["bytes"]),"PROPOSED_ADOPTION_BYTES")
    cfg=publish(HOME/"config.json",config)
    reg=publish(HOME/"registry.json",registry)
    state2,limits,new,versions=core.load_plan(Path(cfg["path"]),Path(reg["path"]),verify_inputs=False)
    need(state2==state and limits==resources and len(new)==19 and
         list(new)[:13]==list(old) and all(old[k]==new[k] for k in old) and
         set(new)-set(old)=={SCOPE,*archives} and
         versions["scope_sha256"]==old_versions["scope_sha256"],"UNCHANGED_FULL_PRIOR_NODES_AND_FORMAL_SCOPE")
    diff=publish(HOME/"identity_diff.json",dict(state=str(STATE),old_versions=old_versions,versions=versions,
        unchanged={k:v["identity"] for k,v in old.items()},
        added={k:dict(identity=new[k]["identity"],mode=new[k]["task"]["resume_policy"],
                     dependencies=new[k]["task"]["dependencies"]) for k in new if k not in old},
        queue=list(new),unchanged_count=13,changed_count=0,added_count=6,formal_scope=config["scope"],
        resource_limits=limits,old_paused_Month61_years_not_registered=27))
    preflight=publish(HOME/"metadata_preflight.json",dict(status="PASS_REAL_ORACLE_METADATA_AND_ADDITIVE_PLAN_ONLY",
        expected_ready=chooser["expected_ready"],input_receipt=chooser["input_acceptance"],oracle_execution_scope=chooser["oracle_scope"],
        archived_replays=evidence,prespecified_keys=ctx["summary"]["sample_keys"],
        sample_key_sha256=ctx["summary"]["sample_sha"],full_keys=exact["keys"],full_key_sha256=exact["canonical_keys_sha256"],
        independent_input_control_bytes=c.bytes,quote_or_result_body_opens=0,qualification_bitmap_opens=captured,
        prepared_manifest=prepared,prepared_metadata=prepared_meta,public_clock_refs=clocks,formula_calls=0,
        compute_slots_enabled_now=0,state_accesses=0,no_annual_controller_release_required=True))
    binding=publish(HOME/"binding.json",dict(status=CANDIDATE_STATUS,stage=STAGE,effects=False,
        adopted=False,state=str(STATE),parent=parent_pin,root_acceptance=root_pin,real_proof=real_pin,public_inventory=public_pin,
        config=cfg,registry=reg,identity_diff=diff,metadata_preflight=preflight,candidate_adoption=draft,
        future_adoption=candidate,entry_sources=[read(HOME/n)[0] for n in ("stage.py","common.py","annual_entry.py","build.py")],
        future_activation=dict(first_command="run",prior_requirements="the same 13 successful tasks, no queue/active owner, under scheduler lease",
            restart_if_operator_paused_or_task_interrupted="resume",old_paused_Month61_wave="never register or resume")))
    print(binding)


def require_scope(inventory):
    need(len(inventory["rows"])==1024 and len(inventory["formal_source_ids"])==61 and
         sum(r["keys"] for r in inventory["rows"])==29870297 and
         inventory["route_bucket_years"]["HELD_OLD_PAUSED_WAVE"]==27 and
         inventory["route_bucket_years"]["ACCEPTED_EXISTING_NO_RECOMPUTE"]==224,"UNCHANGED_MONTH61_FORMAL_AXIS")


if __name__=="__main__":
    compile_candidate()
