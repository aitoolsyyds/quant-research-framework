"""Build the additive/replacement candidate for the single existing scheduler ledger."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys

from upstream import (ADAPTERS,ANCHOR,BASE,CHECKPOINT,FISCAL_PERIODS,FISCAL_TASK,GC_TASK,HERE,MOM_TASK,
                      OLD_MOM_TASK,OUT,PRICE_TASK,STATE,V1,adapters,bundle_tools,code_pin,need)
from scheduling import GIB,order

B_READY=BASE/"performance_candidate_gc/registration_v1/registration_candidate.json"
C_READY=BASE/"technical_adapter/incremental_recursive_probe/registration_v2/registration_candidate.json"
B_SHA="e86aa487c971b1bee38e7dad2f986b3249df0190ad48c292806d09cda17553a1"
C_SHA="9752de36d241b074d1898788af6ddde9df0de71db49b16aaac0434d68e1a1221"
BASE_BIND_SHA="ec51375789e344557bd12cccc967768b39e5a73a8e57f957821a727cdd12e240"
OLD_QUEUE_SHA="ee85ab60695f4a5a6ff24fccc1956a048f2733ebf21138f42e3f5840135f171e"


def versioned_fragments(tools, parent):
    b,bpin=tools.pin_document(B_READY,B_SHA)
    c,cpin=tools.pin_document(C_READY,C_SHA)
    original,op=tools.pin_document(V1/"binding.json",BASE_BIND_SHA)
    need(b["base"]=={"binding":op,"config":parent["config"],"registry":parent["registry"]},
         "GC_FROZEN_PARENT_10_SCOPE")
    earlier=tools.checked(c["base"]["binding"])
    need(earlier["base"]==op and earlier["config"]==c["base"]["config"] and
         earlier["registry"]==c["base"]["registry"] and earlier["program_validation_tasks"]==[GC_TASK],
         "PRICE_V2_FROZEN_GC_PARENT")
    for fragment,key in [(b,GC_TASK),(c,PRICE_TASK)]:
        task,=fragment["tasks_append"]
        need(task["id"]==key and fragment["formal_factor_completion_keys"]==0 and
             fragment["program_validation"] is True and fragment["real_benchmark_started"] is False
             and fragment["state_dir_must_equal"]==str(STATE),"EXACT_PENDING_PROGRAM_VALIDATION")
    return b,c,bpin,cpin


def append_fragment(fragment,rows,reg,classes):
    rows.extend(fragment["tasks_append"])
    keys=fragment["classes_append"]
    need(not set(classes)&set(keys),"ADDITIVE_RESOURCE_CLASS_COLLISION")
    classes.update(keys)
    reg["entries"].extend(fragment["policy_entries_append"])
    for root in fragment["output_roots_append"]:
        need(root not in reg["output_roots"],"ADDITIVE_OUTPUT_ROOT_COLLISION")
        reg["output_roots"].append(root)


def pins_add(tools,role_entries,kind):
    names={"mom":["mom_adapter.py"],"fiscal":["fiscal_adapter.py"]}[kind]
    pinned=[code_pin(CHECKPOINT/name)[0] for name in ["checkpoint.py",*names]]
    pinned.extend(tools.control_bytes(p)[1] for p in (HERE/"checkpoint_entry.py",HERE/"upstream.py"))
    return [x["pins"]+pinned for x in role_entries]


def registration(task,kind,classes,pinlists,policy=None):
    result=deepcopy(task)
    output=str(OUT/task["id"])
    result["outputs"]=[output]
    result["resume_policy"]="checkpoint"
    result["max_attempts"]=2
    entries=[]
    for phase,pins in zip(("compute","check"),pinlists,strict=True):
        key="command" if phase=="compute" else "check_command"
        head=result[key][:3]+[str(HERE/"checkpoint_entry.py")]
        tail=[kind,phase,output]+([policy["path"],policy["sha256"]] if policy else [])
        role=result["resource_class"] if phase=="compute" else result.get("check_resource_class","comparison")
        cap={k:classes[role][k] for k in ("rss_bytes","threads","output_bytes")}
        cap["timeout_seconds"]=result["timeout_seconds"]
        result[key]=head+tail
        uniq=list({x["path"]:x for x in pins}.values())
        entry=dict(role=phase,argv_prefix=head,pins=uniq,tail_regex=[re.escape(x) for x in tail],
            checkpoint_safe=phase=="compute",cwd=result["cwd"],limits=cap,
            output_schema="declared_outputs_v1" if phase=="compute" else "validator_receipt_v1")
        if phase=="compute":
            entry["output_args"]=[2]
        entries.append(entry)
    return result,entries


def pick_entries(task,entries):
    found=[]
    for mode,field in [("compute","command"),("check","check_command")]:
        args=task[field]
        ready=[x for x in entries if x["role"]==mode and x["argv_prefix"]==args[:4]
               and len(x["tail_regex"])==len(args)-4 and
               all(re.fullmatch(pat,v) for pat,v in zip(x["tail_regex"],args[4:],strict=True))]
        need(len(ready)==1,"EXACT_FROZEN_ENTRY_FOR_CHECKPOINT")
        found.append(ready[0])
    return found


def fiscal_preflight(policy,policy_pin):
    _,ad=adapters("fiscal")
    opens=[]
    def audit(event,args):
        if event=="open" and isinstance(args[0],(str,bytes)):
            filename=os.fsdecode(args[0])
            if filename.endswith((".parquet",".jsonl.gz",".pkl",".arrow")):
                opens.append(filename)
                raise ValueError("PREFLIGHT_NUMERIC_OPEN_REJECTED")
    sys.addaudithook(audit)
    env={"task":FISCAL_TASK,"identity":"0"*64}
    batch,old,runtime,plans,frozen,ident=ad.bind(policy,FISCAL_PERIODS,env,policy_pin)
    prep=runtime.pins
    need(len(prep)==len({x["path"] for x in prep})==709 and sum(x["bytes"] for x in prep)==350760923
         and sum(len(b) for b in ident["bucket_keys"].values())==128 and
         all(len(b)==64 for b in ident["bucket_keys"].values()) and not opens,"NEW_PAIR_FISCAL_COMPLETE_PREPARED_METADATA")
    expected=[]
    for m in FISCAL_PERIODS:
        pin=frozen["independent_ready"][m]
        row=batch.bound(pin)["months"][m]
        keys=runtime.provider.bucket.key_digest(runtime.provider.bucket.keys_for(plans[m],plans[m]["targets"]))
        need(row["keys"]==2916 and keys==frozen["calculation_plan"]["months"][m]["key_sha256"],
             "FISCAL_NEW_PAIR_INDEPENDENT_PLAN")
        expected.append({"period":m,"ready":pin,"sample_keys":row["keys"],"sample_key_sha256":row["expected_key_sha256"],
                         "full_keys":plans[m]["expected_keys"],"full_key_sha256":keys})
    return dict(pid=os.getpid(),periods=FISCAL_PERIODS,expected=expected,new_task=FISCAL_TASK,full_bucket_count=128,
                prepared_objects=709,prepared_bytes=350760923,numeric_body_opens=0,
                formula_calls=0,versions={"checkpoint":ident["scope_version"],
                "factory_config_sha256":ident["frozen_factory_sha256"],"policy":policy_pin})


def main():
    tools=bundle_tools()
    parent,v1_pin=tools.pin_document(V1/"binding.json",BASE_BIND_SHA)
    queue,queue_pin=tools.pin_document(BASE/"runtime/bundle_v2/binding.json",OLD_QUEUE_SHA)
    original=queue["profiles"]["queue"]
    old_cfg=tools.checked(original["config"])
    old_reg=tools.checked(original["registry"])
    v1_cfg=tools.checked(parent["config"])
    v1_reg=tools.checked(parent["registry"])
    need(old_cfg["scope"]==v1_cfg["scope"] and [x for x in v1_cfg["tasks"] if x["family"]=="FISCAL162"]==old_cfg["tasks"]
         and len(old_cfg["tasks"])==9 and old_reg["state_dir"]==str(STATE),"EXACT_EXISTING_NINE_FINANCIAL_TASKS")
    cfg=deepcopy(old_cfg)
    reg=deepcopy(old_reg)
    classes=cfg["resource_limits"]["classes"]
    cfg["resource_limits"]["production_slots"]=2
    classes.update({k:v for k,v in v1_cfg["resource_limits"]["classes"].items() if k not in classes})
    old_mom,=[x for x in v1_cfg["tasks"] if x["id"]==OLD_MOM_TASK]
    mom,mom_reg=registration(old_mom|{"id":MOM_TASK},"mom",classes,
                             pins_add(tools,pick_entries(old_mom,v1_reg["entries"]),"mom"))
    need(OLD_MOM_TASK not in [x["id"] for x in old_cfg["tasks"]],"NO_OLD_AND_NEW_MOM_SAME_SCOPE")
    cfg["tasks"].append(mom)
    reg["entries"].extend(mom_reg)
    reg["output_roots"].append(str(OUT))
    b,c,bpin,cpin=versioned_fragments(tools,parent)
    for fragment in (b,c):
        append_fragment(fragment,cfg["tasks"],reg,classes)
    old_policy=tools.checked(original["adoption"])
    adopted_policy=old_policy|{"fiscal_pairs":[FISCAL_PERIODS]}
    policy=tools.write(HERE/"fiscal_cp_policy.json",adopted_policy)
    base=deepcopy(old_cfg["tasks"][-1])
    need(not any(set(FISCAL_PERIODS)&set(t["id"].split(".")[1:]) for t in old_cfg["tasks"]),
         "NEW_PAIR_HAS_NO_LEGACY_QUEUE_TASK")
    financial,finreg=registration(base|{"id":FISCAL_TASK,"dependencies":[GC_TASK,PRICE_TASK],
                                         "inputs":[policy]},"fiscal",classes,
                                   pins_add(tools,pick_entries(base,old_reg["entries"]),"fiscal"),policy)
    metadata=fiscal_preflight(adopted_policy,policy)
    proof=tools.write(HERE/"fiscal_scope_preflight.json",metadata)
    financial["inputs"]+=[proof,*{x["ready"]["path"]:x["ready"] for x in metadata["expected"]}.values()]
    cfg["tasks"].append(financial)
    reg["entries"].extend(finreg)
    OUT.mkdir(exist_ok=True)

    cp=tools.write(HERE/"config.json",cfg)
    rp=tools.write(HERE/"registry.json",reg)
    core=tools.load_core(parent["upstream"])
    s0,l0,previous,v0=core.load_plan(Path(original["config"]["path"]),Path(original["registry"]["path"]))
    s1,l1,current,v1=core.load_plan(Path(cp["path"]),Path(rp["path"]))
    need(s0==s1==STATE and len(current)==13 and all(current.get(k)==v for k,v in previous.items())
         and v0["scope_sha256"]==v1["scope_sha256"] and
         (l1["production_slots"],l1["comparison_slots"],l1["memory_budget_bytes"],l1["min_free_disk_bytes"])==(2,1,9*GIB,8*GIB),
         "EXACT_ADOPTION_IDENTITY_AND_SHARED_LIMITS")
    _,_,v1nodes,_=core.load_plan(Path(parent["config"]["path"]),Path(parent["registry"]["path"]))
    diff=tools.write(HERE/"identity_diff.json",{
        "old_fiscal":{k:v["identity"] for k,v in previous.items()},"old_fiscal_count":9,
        "mom_change":{"v1_unregistered_removed":OLD_MOM_TASK,"v1_candidate_identity":v1nodes[OLD_MOM_TASK]["identity"],
                      "new":MOM_TASK,"new_identity":current[MOM_TASK]["identity"],"occurrences":1},
        "new":{"ids":{k:v["identity"] for k,v in current.items() if k not in previous},
               "fiscal_cp_requires":current[FISCAL_TASK]["task"]["dependencies"]},
        "scope_sha256":v1["scope_sha256"],"state_dir":str(STATE),"fiscal_count_unchanged":9,
        "planned_iteration":list(order(current)),"versions":v1,"effects":False})
    ready=tools.write(HERE/"binding.json",dict(tools.HEADER,status="V2_CANDIDATE_NOT_ACTIVATED",
        active_state_dir=str(STATE),config=cp,registry=rp,identity_diff=diff,fiscal_preflight=proof,
        deferred_inputs=c["deferred_inputs"],upstream=parent["upstream"],profiles=parent["profiles"],
        programs={"gc":bpin,"price":cpin},previous=v1_pin,prior_native_queue=queue_pin,
        configured_family_counts={"FISCAL162":10,"MONTHLY_MOM2":1,"PROGRAM_VALIDATION":1,
                                  "PRICE265_PROGRAM_VALIDATION":1},
        program_validation_tasks=[GC_TASK,PRICE_TASK],formal_definitions=527,real_code_started=False))
    print(json.dumps(ready,ensure_ascii=False))


if __name__=="__main__":
    main()
