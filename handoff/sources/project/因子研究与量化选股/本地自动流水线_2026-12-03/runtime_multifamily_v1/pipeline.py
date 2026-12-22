"""Use the original scheduler ledger for the frozen fiscal9+Mom2 candidate."""
import argparse
import json
from pathlib import Path
import sys

from bundle import AFTER, HERE, MOM_ID, OWNER, checked, document, header, load_core, ordered, require

BINDING_SHA = "ec51375789e344557bd12cccc967768b39e5a73a8e57f957821a727cdd12e240"


def binding(extension=None):
    value, pin = document(HERE/"binding.json")
    require(pin["sha256"] == BINDING_SHA, "FROZEN_MULTIFAMILY_BINDING_DRIFT")
    header(value)
    require(value["active_state_dir"] == str(OWNER) and
            value["dispatch"] == {"after":AFTER,"chronological_fiscal_order_unchanged":True,"inserted_task":MOM_ID},
            "EXACT_MULTIFAMILY_OWNER_OR_ORDER")
    if not extension:
        return value
    path="program_validation_candidate" if extension=="price" else "program_validation_"+extension+"_candidate"
    require(extension in {"price","gc","all"},"EXACT_VALIDATION_PROFILE")
    addon,addon_pin=document(HERE/path/"binding.json")
    require(addon["base"]==pin and addon["active_state_dir"]==str(OWNER)
            and addon["status"]=="PUBLIC_ADDITIVE_PROGRAM_VALIDATION_NOT_ACTIVATED"
            and addon["real_production_started"] is False and addon["effect_started"] is False,
            "EXACT_ADDITIVE_CANDIDATE_PARENT")
    cfg=checked(addon["config"])
    labels={}
    for row in cfg["tasks"]:
        if row["id"] in addon["program_validation_tasks"]:
            labels[row["family"]]=labels.get(row["family"],0)+1
    return value | {"config":addon["config"],"registry":addon["registry"],"control_diff":addon["control_diff"],
        "additive_pin":addon_pin,"program_validation_tasks":addon["program_validation_tasks"],
        "deferred_inputs":addon["deferred_inputs"],"configured_family_counts":value["configured_family_counts"] |
            labels
    }


def call_scheduler(core, config, policy, command, *, after, inserted):
    """Patch one function only for this invocation to order immutable compiled nodes."""
    original=core.load_plan
    old_argv=sys.argv
    original_main=core.__file__

    def load_ordered(*args, **kwargs):
        root, limits, plan, versions=original(*args,**kwargs)
        return root,limits,ordered(plan,after=after,inserted=inserted),versions

    sys.argv=[original_main,"--config",str(config),"--policy",str(policy),command]
    core.load_plan=load_ordered
    try:
        return core.main()
    finally:
        sys.argv=old_argv
        core.load_plan=original


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("plan","run","status","pause","resume","recover","serve"))
    p.add_argument("--adopt-bundle-sha256", help="Explicit one-time operator selection of this exact bundle")
    p.add_argument("--port", type=int,default=8765)
    group=p.add_mutually_exclusive_group()
    group.add_argument("--include-program-validation-candidate",dest="validation_profile",action="store_const",const="price")
    group.add_argument("--program-validation-profile",dest="validation_profile",choices=("price","gc","all"))
    a=p.parse_args()
    active=binding(a.validation_profile)
    config=checked(active["config"])
    registry=checked(active["registry"])
    require(registry["state_dir"]==str(OWNER) and len(config["tasks"])==sum(active["configured_family_counts"].values()),"EXACT_MULTIFAMILY_LEDGER")
    if a.command=="serve":
        from progress import serve
        return serve(active,a.port)
    if a.command in {"run","resume","pause","recover"}:
        pin=active.get("additive_pin")
        require(a.adopt_bundle_sha256==(pin["sha256"] if pin else BINDING_SHA),
                "SELECT_EXACT_MULTIFAMILY_BUNDLE_BEFORE_ACTIVATION")
        require(not a.validation_profile or a.validation_profile=="gc",
                "PRICE265_V1_VALIDATION_SUPERSEDED_WAIT_V2")
        for required in active.get("deferred_inputs",[]):
            checked(required)
        checked(active["inputs"]["existing_fiscal_adoption"])
    core=load_core(active["upstream"])
    try:
        if a.command=="plan" and a.validation_profile:
            _,limits,items,versions=core.load_plan(Path(active["config"]["path"]),Path(active["registry"]["path"]),
                                                   verify_inputs=False)
            scheduled=ordered(items,after=AFTER,inserted=MOM_ID)
            print(json.dumps(dict(stage=config["stage"],dry_run=True,verify_input_bodies=False,
                deferred_inputs=active["deferred_inputs"],versions=versions,resource_limits=limits,
                tasks=[dict(id=k,family=v["task"]["family"],identity=v["identity"]) for k,v in scheduled.items()])))
            return 0
        return call_scheduler(core,active["config"]["path"],active["registry"]["path"],a.command,
                              after=AFTER,inserted=MOM_ID)
    except (core.ContractError,KeyError,TypeError,ValueError,OSError,AttributeError,core.sqlite3.Error,
            core.subprocess.SubprocessError) as error:
        print(json.dumps({"stage":config["stage"],"status":"REJECTED","reason":str(error)}))
        return 2


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except (ValueError,KeyError,TypeError,OSError) as error:
        print(str(error),file=sys.stderr)
        raise SystemExit(2)
