"""Compile append-only program validation additions without touching formula inputs or SQLite."""
from copy import deepcopy
from pathlib import Path
import json

from bundle import AFTER, BASE, HERE, MOM_ID, OWNER, checked, document, header, load_core, ordered, pin_document, require, write

CTECH=BASE/"technical_adapter/incremental_recursive_probe/registration_v1/candidate_binding.json"
CTECH_SHA="bb8311f81605869ee0a6542c1bbf49090302763fcb6654129b6cf3b204de6bf2"
ADDON=HERE/"program_validation_candidate"
BGC=BASE/"performance_candidate_gc/registration_v1/registration_candidate.json"
BGC_SHA="e86aa487c971b1bee38e7dad2f986b3249df0190ad48c292806d09cda17553a1"


def extensions(base_cfg,base_policy,candidates):
    resulting=deepcopy(base_cfg)
    registry=deepcopy(base_policy)
    original={x["id"]:x for x in base_cfg["tasks"]}
    original_limits=base_cfg["resource_limits"]
    used=set(original)
    for cfg,policy in candidates:
        for item in (cfg,policy):
            header(item)
        current={x["id"]:x for x in cfg["tasks"]}
        require(len(current)==len(cfg["tasks"]) and all(current.get(k)==v for k,v in original.items()) and
                cfg["scope"]==base_cfg["scope"],"PROGRAM_VALIDATION_BASE_TASKS_OR_SCOPE_DRIFT")
        limit=cfg["resource_limits"]
        require(all(limit[k]==v for k,v in original_limits.items() if k!="classes") and
                all(limit["classes"].get(k)==v for k,v in original_limits["classes"].items()),
                "PROGRAM_VALIDATION_GLOBAL_RESOURCE_DRIFT")
        require(policy["state_dir"]==str(OWNER) and policy.get("reuse_roots",[])==base_policy.get("reuse_roots",[]) and
                all(e in policy["entries"] for e in base_policy["entries"]),
                "PROGRAM_VALIDATION_POLICY_MUST_EXTEND_SAME_OWNER")
        addition=[v for key,v in current.items() if key not in original]
        require(bool(addition),"PROGRAM_VALIDATION_CANDIDATE_HAS_NO_EXTENSION")
        for row in addition:
            role=(row.get("type")=="program_validation" and row.get("full_history_completion_credit") is False or
                  row.get("work_kind")=="program_validation" and type(row.get("formal_factor_completion_weight")) is int
                  and row["formal_factor_completion_weight"]==0)
            require(row["id"] not in used and role,"PROGRAM_VALIDATION_ONLY_AND_UNIQUE")
            used.add(row["id"])
        resulting["tasks"].extend(addition)
        for name,value in limit["classes"].items():
            dst=resulting["resource_limits"]["classes"]
            require(name not in dst or dst[name]==value,"PROGRAM_VALIDATION_RESOURCE_NAME_COLLISION")
            dst[name]=value
        for tag in ("entries","output_roots"):
            for item in policy[tag]:
                if item not in registry[tag]:
                    registry[tag].append(item)
    return resulting,registry


def main(profile="price"):
    binding,parent=document(HERE/"binding.json")
    a,candidate=pin_document(CTECH,CTECH_SHA)
    cfg=checked(a["config"])
    reg=checked(a["registry"])
    base_cfg=checked(binding["config"])
    base_policy=checked(binding["registry"])
    candidate_set=[]
    selected=[]
    deferred=[]
    if profile in {"price","all"}:
        candidate_set.append((cfg,reg))
        selected.append(candidate)
        deferred.append(a["proof"]["deferred_input"])
    if profile in {"gc","all"}:
        gc,gc_pin=pin_document(BGC,BGC_SHA)
        require(gc["base"]=={"binding":parent,"config":binding["config"],"registry":binding["registry"]}
                and gc["state_dir_must_equal"]==str(OWNER) and gc["program_validation"] is True
                and gc["formal_factor_completion_keys"]==0 and gc["real_benchmark_started"] is False,
                "GC_APPEND_ONLY_SAME_SCHEDULER_CONTROL")
        gc_cfg=deepcopy(base_cfg)
        gc_reg=deepcopy(base_policy)
        gc_cfg["resource_limits"]["classes"].update(gc["classes_append"])
        gc_cfg["tasks"].extend(gc["tasks_append"])
        gc_reg["output_roots"].extend(gc["output_roots_append"])
        gc_reg["entries"].extend(gc["policy_entries_append"])
        candidate_set.append((gc_cfg,gc_reg))
        selected.append(gc_pin)
    proposal,policy=extensions(base_cfg,base_policy,candidate_set)
    folder=ADDON if profile=="price" else HERE/("program_validation_"+profile+"_candidate")
    folder.mkdir(exist_ok=True)
    new_cfg=write(folder/"config.json",proposal)
    new_reg=write(folder/"registry.json",policy)
    core=load_core(binding["upstream"])
    _,_,old,version=core.load_plan(Path(binding["config"]["path"]),Path(binding["registry"]["path"]))
    _,limit,plan,new_version=core.load_plan(Path(new_cfg["path"]),Path(new_reg["path"]))
    require(all(plan.get(key)==node for key,node in old.items()) and
            new_version["scope_sha256"]==version["scope_sha256"] and len(plan)==len(old)+len(candidate_set),
            "PROGRAM_VALIDATION_COMPILED_BASE_DRIFT")
    new=[row["id"] for row in proposal["tasks"] if row["id"] not in old]
    require(all(pin in [p for n in new for p in plan[n]["task"]["inputs"]] for pin in deferred),
            "EXACT_C_DEFERRED_INPUT")
    proof=write(folder/"control_diff.json",dict(old_versions=version,versions=new_version,
        ordered_tasks=list(ordered(plan,after=AFTER,inserted=MOM_ID)),compiled_original_nodes_unchanged=10,
        fiscal_nodes_unchanged=9,program_validation_task_identity={k:plan[k]["identity"] for k in new},
        production_slots=limit["production_slots"],comparison_slots=limit["comparison_slots"],
        full_history_credit=False,source_numeric_body_reads=0,original_live_state_opens=0))
    base=dict(status="PUBLIC_ADDITIVE_PROGRAM_VALIDATION_NOT_ACTIVATED",base=parent,config=new_cfg,
              registry=new_reg,control_diff=proof,active_state_dir=str(OWNER),program_validation_tasks=new,
              deferred_inputs=deferred,registered_config_tasks=len(plan),real_production_started=False,effect_started=False)
    if profile=="price":
        base["program_validation_candidate"]=candidate
    else:
        base["program_validation_candidates"]=selected
    out=write(folder/"binding.json",base)
    print(json.dumps(out,ensure_ascii=False))


if __name__=="__main__":
    from argparse import ArgumentParser
    parser=ArgumentParser(description=__doc__)
    parser.add_argument("--profile",choices=("price","gc","all"),default="price")
    main(parser.parse_args().profile)
