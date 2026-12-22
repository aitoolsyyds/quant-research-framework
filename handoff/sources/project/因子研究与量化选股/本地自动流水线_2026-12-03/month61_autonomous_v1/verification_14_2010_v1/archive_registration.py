"""Compile five check-only archive tasks against the frozen live registry, without adopting them."""
import sys
from pathlib import Path

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from annual import ADOPTION,STAGE,scope_slot
from controls import CTL,PIPE,STATE,bound,doc,module,need,publish,read,sha,wire
from plan import BINDING,PARENT,code_refs,new_task
from replay_archives import APPROVED_SLOTS


def main():
    old_pub,_=doc(HERE.parent/"PUBLIC_PLAN_READY.json")
    inv=bound(old_pub["inventory"])
    rows={f'month61.{r["bucket"]:02}.{r["year"]}':r for r in inv["rows"] if r["unbooked_producer"]}
    need({scope_slot(scope) for scope in rows}==APPROVED_SLOTS,"EXACT_ARCHIVE_REGISTRATION_SCOPE")
    replays=[]
    for scope,row in sorted(rows.items()):
        b,y=scope_slot(scope)
        replay,pin=doc(HERE/f"archive_{b:02}_{y}"/"REPLAY_VERIFIED.json")
        need(replay["scope"]==scope and replay["comparison_exit"]==0 and
             replay["status"]=="INDEPENDENT_ARCHIVE_COMPARISON_PASSED" and replay["formal_keys"]==row["keys"] and
             replay["differences"]=={"structure":0,"sample":0} and replay["samples"]==1464 and
             replay["full_key_sha256"]==row["full_key_sha256"] and
             replay["original_ticket"]==row["unbooked_producer"]["ticket"] and
             replay["real_factor_calculation"] is replay["effects"] is replay["live_scheduler_registered"] is False,
             "CURRENT_VERIFIED_REPLAY_EXACT_SCOPE")
        replays.append(pin)
    code=code_refs()
    need(code==old_pub["code"],"FROZEN_MONTH61_COMMAND_CODE")
    adoption=dict(status=ADOPTION,stage=STAGE,effects=False,state_dir=str(STATE),
                  inventory=old_pub["inventory"],code=code,annual={},
                  archives={scope:row["unbooked_producer"] for scope,row in rows.items()})
    reviewed_bytes=wire(adoption)
    future=dict(path=str(CTL/"MONTH61自动流水线_桶12_13旧完工复核采用_v1.json"),
                bytes=len(reviewed_bytes),sha256=sha(reviewed_bytes))
    parent,parent_pin=doc(PARENT/"binding.json",BINDING)
    config,policy=map(bound,(parent["config"],parent["registry"]))
    compiler_path=PIPE/"scheduler_v2/contracts.py"
    core=module("_month61_archive_compile",compiler_path,read(compiler_path)[0])
    _,resources,before,_=core.load_plan(Path(parent["config"]["path"]),Path(parent["registry"]["path"]))
    tasks,entries=[],[]
    roots=[]
    for scope,row in sorted(rows.items()):
        task,pins=new_task(scope,"archive",future,code,resources["classes"],row["unbooked_producer"])
        tasks.append(task)
        entries.extend(pins)
        roots.append(str(Path(task["outputs"][0]).parent))
    need(len(tasks)==5 and all(task["resume_policy"]=="reuse_only" and not task["command"] for task in tasks),
         "ARCHIVE_ADDENDUM_MUST_HAVE_ZERO_PRODUCTION_COMMANDS")
    config["tasks"].extend(tasks)
    policy["entries"].extend(entries)
    policy["reuse_roots"]=sorted(set(policy["reuse_roots"])|set(roots))
    target=HERE/"registration_candidate"
    target.mkdir()
    draft=publish(target/"adoption_bytes.candidate.json",adoption)
    need(draft["bytes"]==future["bytes"] and draft["sha256"]==future["sha256"],"EXACT_REVIEWABLE_ADOPTION_BYTES")
    cfg=publish(target/"candidate_config.json",config)
    reg=publish(target/"candidate_registry.json",policy)
    state,limits,after,versions=core.load_plan(Path(cfg["path"]),Path(reg["path"]),verify_inputs=False)
    need(state==STATE and limits==resources and len(before)==13 and len(after)==18 and
         all(after[k]["identity"]==v["identity"] for k,v in before.items()),"ONE_LEDGER_AND_EXISTING_TASK_IDENTITIES")
    fragment=publish(target/"registry_fragment.json",dict(status="ARCHIVE_CHECK_ONLY_MERGE_CANDIDATE",
             stage=STAGE,effects=False,live_activation=False,base=parent_pin,state=str(state),
             required_future_adoption=future,proposed_bytes=draft,config=cfg,registry=reg,
             old_task_ids_and_identities={k:v["identity"] for k,v in before.items()},
             tasks_append=tasks,policy_entries_append=entries,reuse_roots_append=sorted(set(roots)),
             candidate_checked_identities={t["id"]:after[t["id"]]["identity"] for t in tasks},
             independent_archive_replays=replays,versions=versions,
             archival_keys=sum(r["keys"] for r in rows.values()),prespecified_samples=7320,
             old_incomplete_years_enabled=0,new_production_scopes_enabled=0,
             physical_check_runs_in_existing_comparison_lane=True))
    print(fragment)


if __name__=="__main__":
    main()
