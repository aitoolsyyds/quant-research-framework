"""Assemble one additive v2 queue with frozen financial-task identity."""
from copy import deepcopy
from pathlib import Path
import importlib.util
import json
import sys

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
RUNTIME = BASE / "runtime"
OWNER = RUNTIME / "state"
OLD = RUNTIME / "bundle_v2/binding.json"
OLD_SHA = "ee85ab60695f4a5a6ff24fccc1956a048f2733ebf21138f42e3f5840135f171e"
MOM = BASE / "monthly_other7/real_prepare_v2"
MOM_READY_SHA = "f24cf99433cb49e1b92423f8e4ddf6ff5beb462d60fb77f4e8a8673564194291"
MOM_CONFIG_SHA = "6a565c75e99e04aec8d966ed3fc027e1f2116b4d42125e9b1512a6b7903681c2"
MOM_REGISTRY_SHA = "c61d6112cec1eac32e8267fe4c51b5e9e1a70e5d87dc7a6656ac8b31d08d0440"
EXPECT_SHA = "97614bd1226159d38dace2178eca445f572247e844583e92d7d0c021ced97579"
BOARD = BASE / "validation/monthly_other7_reference/actual_201001_v2/EXPECTED_READY.json"
MOM_ID = "mom2_201001_real"
AFTER = "fiscal162.201110.201111"
GIB = 1 << 30

sys.path.insert(0, str(RUNTIME))
from configure import checked, control_bytes, document, header, require, write, HEADER
sys.path.remove(str(RUNTIME))


def pin_document(path, digest):
    value, pin = document(path)
    require(pin["sha256"] == digest, f"FROZEN_CONTROL_DRIFT {path}")
    return value, pin


def load_core(upstream):
    ready = checked(upstream["scheduler_ready"])
    manifest = checked(ready["manifest"])
    root = BASE / "scheduler_v2"
    require(Path(ready["entry"]["path"]) == root/"pipeline.py", "EXACT_V2_ENTRY")
    for pin in manifest["files"]:
        if pin["path"].endswith(".py"):
            require(control_bytes(pin["path"])[1] == pin, "V2_FROZEN_SOURCE_DRIFT")
    require(control_bytes(ready["entry"]["path"])[1] == ready["entry"], "V2_ENTRY_DRIFT")
    spec = importlib.util.spec_from_file_location("_multifamily_scheduler_v2", ready["entry"]["path"])
    core = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(root))
    try:
        spec.loader.exec_module(core)
    finally:
        sys.path.remove(str(root))
    return core


def ordered(plan, *, after, inserted):
    """Move exactly one independent node; preserve every compiled identity and edge."""
    require(after in plan and inserted in plan and after != inserted, "EXACT_INSERTION_ANCHOR")
    require(not plan[inserted]["task"]["dependencies"]
            and not any(inserted in item["task"]["dependencies"] for item in plan.values()),
            "INSERTED_TASK_MUST_BE_INDEPENDENT")
    result = {}
    for key, node in plan.items():
        if key != inserted:
            result[key] = node
        if key == after:
            result[inserted] = plan[inserted]
    require(len(result) == len(plan), "ORDER_MUST_PRESERVE_ALL_TASKS")
    return result


def collect():
    old, old_pin = pin_document(OLD, OLD_SHA)
    header(old)
    previous = old["profiles"]["queue"]
    adoption = checked(previous["adoption"])
    require(adoption["execution_enabled"] is True and previous["execution_enabled"] is True,
            "EXISTING_FISCAL_ADOPTION")
    old_cfg = checked(previous["config"])
    old_policy = checked(previous["registry"])
    m_ready, m_ready_pin = pin_document(MOM/"MONTHLY_OTHER_V2_READY.json", MOM_READY_SHA)
    m_cfg, m_config_pin = pin_document(MOM/"real_tasks_candidate.json", MOM_CONFIG_SHA)
    m_reg, m_registry_pin = pin_document(MOM/"real_policy_candidate.json", MOM_REGISTRY_SHA)
    expected, expected_pin = pin_document(BOARD, EXPECT_SHA)
    prep = checked(m_ready["input_for_b"])
    expect_pre = checked(expected["prespecified"])
    for data in (old_cfg, old_policy, m_cfg, m_reg):
        header(data)
    require(m_ready["real_compute_started"] is False and m_ready["efficacy_started"] is False
            and expected["effects"] is False and expected["status"]=="FROZEN_REAL_MOM2_INDEPENDENT_EXPECTATIONS"
            and expected["sealed_ready"]==m_ready["input_for_b"]
            and prep["source_packet"]==expected["real_source_packet"] and expected["full_keys"]==5190
            and expect_pre["full_output_keys"]==5190 and len(expected["sample"])==expected["samples"]==48,
            "MOM2_PREPARED_AND_INDEPENDENT_NUMERIC_BINDING")
    require(len(old_cfg["tasks"])==previous["tasks"]==9 and old_policy["state_dir"]==old["state_dir"]==str(OWNER)
            and all(t["family"]=="FISCAL162" for t in old_cfg["tasks"]), "FROZEN_FISCAL9")
    row, = m_cfg["tasks"]
    require(row["id"]==MOM_ID and row["family"]=="MONTHLY_MOM2" and row["resume_policy"]=="fresh_only"
            and row["inputs"]==[m_ready["input_for_b"],expected_pin,expected["prespecified"]]
            and row["outputs"]==[str(MOM/"candidate_result/value_201001.json")]
            and len(m_reg["entries"])==2 and row["command"][3:]==[
                str(MOM/"real_candidate.py"),"compute",row["outputs"][0],"--expected-sha256",EXPECT_SHA]
            and row["check_command"][3:]==[str(MOM/"real_candidate.py"),"check",row["outputs"][0],
                                          "--expected-sha256",EXPECT_SHA], "EXACT_REAL_MOM2_COMMAND")
    limit = old_cfg["resource_limits"]
    require((limit["production_slots"],limit["comparison_slots"],limit["memory_budget_bytes"],
             limit["min_free_disk_bytes"]) == (1,1,9*GIB,8*GIB), "EXISTING_GLOBAL_RESOURCE_LEDGER")
    config = deepcopy(old_cfg)
    config["resource_limits"]["classes"].update(
        mom2_production=m_cfg["resource_limits"]["classes"]["production"],
        mom2_comparison=m_cfg["resource_limits"]["classes"]["comparison"])
    config["tasks"].append(row | {"resource_class":"mom2_production","check_resource_class":"mom2_comparison"})
    policy = deepcopy(old_policy)
    policy["entries"].extend(m_reg["entries"])
    policy["output_roots"].extend(m_reg["output_roots"])
    require(policy["state_dir"]==str(OWNER) and policy["state_dir"]!=m_reg["state_dir"],"ONE_OWNER_NO_SECOND_STATE")
    inputs = {"base_bundle":old_pin,"base_config":previous["config"],"base_registry":previous["registry"],
              "existing_fiscal_adoption":previous["adoption"],"mom_ready":m_ready_pin,"mom_config":m_config_pin,
              "mom_registry":m_registry_pin,"independent_expected":expected_pin,"mom_prepared":m_ready["input_for_b"]}
    return old, config, policy, inputs


def differences(core, source, config_path, policy_path):
    state, limits, base, previous = core.load_plan(Path(source["base_config"]["path"]),
          Path(source["base_registry"]["path"]),verify_inputs=True)
    active, combined, merged, versions = core.load_plan(config_path,policy_path,verify_inputs=True)
    require(state==active==OWNER and set(merged)==set(base)|{MOM_ID}, "EXACT_ADDITIVE_TASK_SET")
    require(all(merged[k]==base[k] for k in base), "FISCAL_IDENTITY_OR_BOUND_NODE_CHANGED")
    require(previous["scope_sha256"]==versions["scope_sha256"] and
            all(limits[k]==combined[k] for k in limits if k!="classes") and
            all(combined["classes"][k]==v for k,v in limits["classes"].items()),
            "FORMAL_SCOPE_OR_GLOBAL_RESOURCE_CHANGED")
    arranged = ordered(merged,after=AFTER,inserted=MOM_ID)
    return {"fiscal_task_identities":{k:v["identity"] for k,v in base.items()},
            "mom_identity":merged[MOM_ID]["identity"],"fiscal_nodes_unchanged":len(base),
            "old_versions":previous,"versions":versions,"ordered_tasks":list(arranged),
            "inserted_after":AFTER,"production_slots":combined["production_slots"],
            "comparison_slots":combined["comparison_slots"],"state_dir":str(active),
            "real_formula_calls":0}


def main():
    old, config, policy, inputs = collect()
    core = load_core(old["upstream"])
    cfg = write(HERE/"config.json",config)
    reg = write(HERE/"registry.json",policy)
    diff = differences(core,inputs,Path(cfg["path"]),Path(reg["path"]))
    proof = write(HERE/"control_diff.json",diff)
    entry = write(HERE/"binding.json",HEADER | {"status":"CANDIDATE_ONLY_NO_RUN",
        "active_state_dir":str(OWNER),"config":cfg,"registry":reg,"control_diff":proof,
        "inputs":inputs,"upstream":old["upstream"],"profiles":old["profiles"],
        "dispatch":{"inserted_task":MOM_ID,"after":AFTER,"chronological_fiscal_order_unchanged":True},
        "configured_family_counts":{"FISCAL162":9,"MONTHLY_MOM2":1},"formal_scope_unchanged":True,
        "real_production_started_by_integration":False})
    print(json.dumps(entry,ensure_ascii=False))


if __name__=="__main__":
    main()
