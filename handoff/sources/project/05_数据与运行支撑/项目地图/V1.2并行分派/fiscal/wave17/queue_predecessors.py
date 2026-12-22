"""Use the exact joint and Cross26 native terminal chain without opening the production lock."""
from datetime import datetime
from functools import cache
from importlib.util import module_from_spec,spec_from_file_location
import json
from pathlib import Path
import sys

HOME=Path(__file__).resolve().parent
PARALLEL=HOME.parents[1]
SEED=HOME/"QUEUE_BINDING.json"
MONTHLY=PARALLEL/"monthly/wave27"
JOB=MONTHLY/"controller_runs/moderator_after_fiscal201810_11"
JOINT_RELEASE=MONTHLY/"moderator_after_fiscal201810_11/JOINT_SAME_LOCK_RELEASE.json"
CROSS=PARALLEL/"cross26/wave10"
CROSS_BOARD=CROSS/"moderator_080_088_launch"
CROSS_TASK="cross26.00.2016.segment.080_088"
PAIR=["other39-daily6.58.2023","month61.33.2016"]
EXPECTED_CROSS={
    "cross_slot":CROSS/"COORDINATOR_SLOT.json",
    "cross_result":CROSS/"NATIVE_RESULT.json",
    "cross_leaving":CROSS/"LEAVING_LOCK.json",
}


def exact(a,ref,path):
    assert a.checked(ref)==path,(ref,path)
    return a.read(path)


def binding(r,ref):
    a=r.A
    seed=exact(a,ref,SEED)
    assert seed["target_scope"]==r.SCOPE and seed["original_fiscal"]==r.PREVIOUS
    assert seed["pair"]==PAIR and seed["same_inode"]==r.lock_ref() and seed["cross_scope"]==CROSS_TASK
    assert not seed["production_lock_opened"]
    fields={"joint_request":JOB/"REQUEST.json","joint_slot":JOB/"JOINT_SLOT.json",
            "joint_acquisition":JOB/"LOCK_ACQUIRED.json","daily_launch":JOB/"daily.launch.json",
            "month_launch":JOB/"month.launch.json","cross_plan":CROSS/"PREPARED_PLAN_080_088.json",
            "cross_contract":CROSS/"CONTINUATION_080_088.json","cross_launcher":CROSS/"stage080.py",
            "cross_original_priority":CROSS/"priority080.py"}
    assert all(a.checked(seed["inputs"][name])==path for name,path in fields.items())
    return seed


@cache
def original_priority(path):
    old=sys.path[:]
    sys.path.insert(0,str(CROSS))
    try:
        spec=spec_from_file_location("_wave17_pinned_existing_priority080",path)
        module=module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path[:]=old


def joint(r,seed):
    a=r.A
    paths={"pair_result":JOB/"RESULT.json","pair_joint_slot":JOB/"JOINT_SLOT.json",
           "pair_parent_wait":JOB/"WAIT.json","pair_same_lock_release":JOINT_RELEASE}
    missing=[str(path) for path in paths.values() if not path.is_file()]
    if missing:
        return {"status":"WAIT_JOINT_NATIVE_TERMINALS_OR_RELEASE","missing":missing}
    refs={key:a.pin(path) for key,path in paths.items()}
    slot=a.read(a.checked(refs["pair_joint_slot"]))
    assert slot["pair"]==PAIR and refs["pair_joint_slot"]==seed["inputs"]["joint_slot"]
    fiscal=[row for row in slot["predecessors"] if row["scope"]==r.PREVIOUS]
    entry,=fiscal
    assert entry==slot["predecessors"][-1]
    refs["fiscal_terminal"]=entry["verified_terminal_and_release"]
    proof=original_priority(a.checked(seed["inputs"]["cross_original_priority"]))
    observed=r.resources()
    released=proof.verify(refs,seed["same_inode"]|{"observed_open_pids":observed["open_descriptor_pids"]})
    result=a.read(a.checked(refs["pair_result"]))
    assert result["shared_fd_closed"] and result["status"]=="PASS_PAIR"
    assert a.read(a.checked(refs["pair_parent_wait"]))["pid"]==seed["joint_controller"]
    return {"status":"PASS_ACTUAL_COMPUTE_B_PARENT_AND_SAME_INODE_RELEASE","refs":refs,
            "released_at":released.isoformat(),"joint_controller":seed["joint_controller"],
            "branches":{role:{"branch_exit":row["native_exit"],"branch_pid":row["pid"],
                         "compute_and_B_exit_receipts":result["business"][role]["exits"],
                         "independent_B_receipt":result["business"][role]["receipt"],
                         "coverage":result["business"][role]["coverage"]} for role,row in result["waits"].items()},
            "production_lock_opened_by_fiscal_preflight":False}


def complete(r,seed,ordered):
    a=r.A
    prev=joint(r,seed)
    if prev["status"].startswith("WAIT"):
        return None
    if any(key not in ordered for key in (*EXPECTED_CROSS,"cross_parent_wait")):
        return None
    if not all(path.is_file() for path in EXPECTED_CROSS.values()):
        return None
    parent_wait=Path(ordered["cross_parent_wait"]["path"])
    assert parent_wait.resolve()==parent_wait and parent_wait==CROSS_BOARD/"WAIT.json"
    if not parent_wait.is_file():
        return None
    slot,result,leaving=(exact(a,ordered[k],p) for k,p in EXPECTED_CROSS.items())
    outer=exact(a,ordered["cross_parent_wait"],parent_wait)
    assert all(slot[k]==v for k,v in prev["refs"].items())
    assert slot["task"]==result["task"]==CROSS_TASK and slot["queue_order"]==[r.PREVIOUS,PAIR]
    assert slot["output_owner"]==result["owner"]==seed["specific_cross_owner"]
    assert slot["prepared_plan"]==seed["inputs"]["cross_plan"] and slot["launcher"]==seed["inputs"]["cross_launcher"]
    assert slot["continuation_contract"]==seed["inputs"]["cross_contract"]
    assert slot["decision"]=="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE" and slot["issuer_chat"]==ordered["issuer_chat"]
    assert result["status"]=="NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and result["formal_writes"]==result["formal_credit"]==0
    assert (result["keys"],result["fixed_state_samples"],result["finite_numeric_samples"])==(16224,12,0)
    acquired=exact(a,result["acquisition"],CROSS/"LOCK_ACQUIRED.json")
    assert acquired["slot"]==ordered["cross_slot"] and leaving["acquisition"]==result["acquisition"]
    assert result["leaving"]==ordered["cross_leaving"]
    assert outer["source"]=="ACTUAL_PARENT_WAIT" and outer["scope"]==CROSS_TASK and outer["native_exit"]==0
    assert outer["pid"]==acquired["pid"]==leaving["pid"]
    launch_ref=a.pin(parent_wait.with_name("LAUNCH.json"))
    outer_launch=a.read(a.checked(launch_ref))
    assert outer_launch["pid"]==outer["pid"] and outer_launch["scope"]==CROSS_TASK
    assert outer_launch["slot"]==ordered["cross_slot"]
    assert acquired["argv"][-3:]==["run","--slot-sha256",ordered["cross_slot"]["sha256"]]
    assert Path(acquired["argv"][3])==CROSS/"stage080.py"
    for stream in ("stdout","stderr"):
        assert a.checked(outer[stream])==parent_wait.with_name(f"native.{stream}")
    assert a.read(a.checked(outer["stdout"]))==result
    lock=seed["same_inode"]
    assert {k:result["lock_after"][k] for k in lock}==lock and not result["lock_after"]["observed_open_pids"]
    assert not result["lock_after"]["acquired"] and all(acquired[k]==leaving[k]==lock[k] for k in ("device","inode"))
    sequence=map(datetime.fromisoformat,(prev["released_at"],slot["start_at"],acquired["at"],leaving["at"],outer["at"],ordered["start_at"]))
    times=list(sequence)
    assert times==sorted(times) and datetime.fromisoformat(acquired["at"])<datetime.fromisoformat(slot["end_at"])
    busy={outer["pid"]}
    assert a.process_identity(outer["pid"])!=tuple(acquired["identity"])
    phases={}
    for phase in ("compute","check"):
        native=CROSS/"native"/CROSS_TASK
        ref,=result["native_terminals"][phase]
        phase_wait=exact(a,ref,native/f"{phase}.exit.json")
        launched=a.read(native/f"{phase}.launch.json")
        assert phase_wait["pid"]==launched["pid"] and phase_wait["identity"]==launched["identity"]
        assert phase_wait["native_exit"]==0 and phase_wait["source"]=="OWN_SUBPROCESS_WAIT" and phase_wait["reason"] is None
        assert Path(launched["argv"][-1]).is_relative_to(Path(result["owner"]))
        assert a.process_identity(phase_wait["pid"])!=tuple(phase_wait["identity"])
        busy.add(phase_wait["pid"])
        phases[phase]=ref
    assert len(busy)==3 and busy.isdisjoint(r.resources()["open_descriptor_pids"])
    for key in ("completion","comparison"):
        assert a.checked(result[key]).is_relative_to(Path(result["owner"]))
    return {"pair":prev,"cross_scope":CROSS_TASK,"cross_slot":ordered["cross_slot"],
            "cross_parent_wait":ordered["cross_parent_wait"],"cross_result":ordered["cross_result"],
            "cross_parent_launch":launch_ref,"cross_parent_wait_stdout_matches_original_result":True,
            "cross_same_inode_leaving":ordered["cross_leaving"],"cross_native_exits":phases,
            "physical_inode":lock,"original_production_lock_opened_by_gate":False}


if __name__=="__main__":
    import run_pair as r
    seed=binding(r,r.A.pin(SEED))
    pair=joint(r,seed)
    missing=[str(path) for path in (*EXPECTED_CROSS.values(),CROSS_BOARD/"WAIT.json") if not path.is_file()]
    active=None
    launch_path=CROSS_BOARD/"LAUNCH.json"
    acquired_path=CROSS/"LOCK_ACQUIRED.json"
    if launch_path.is_file() and acquired_path.is_file():
        launch,acquired=map(r.A.read,(launch_path,acquired_path))
        assert acquired["pid"]==launch["pid"] and acquired["task"]==launch["scope"]==CROSS_TASK
        assert acquired["slot"]==launch["slot"]==r.A.pin(EXPECTED_CROSS["cross_slot"])
        assert acquired["prepared_plan"]==seed["inputs"]["cross_plan"] and acquired["launcher"]==seed["inputs"]["cross_launcher"]
        assert r.A.process_identity(launch["pid"]) in {None,tuple(acquired["identity"])}
        active={"native_launch":r.A.pin(launch_path),"original_acquisition":r.A.pin(acquired_path),
                "parent_pid":launch["pid"],"scope":CROSS_TASK,
                "is_live_at_observation":r.A.process_identity(launch["pid"])==tuple(acquired["identity"])}
    control={"at":r.A.now(),"status":"PREFLIGHT_ONLY_FISCAL_START_REQUIRES_REAL_CROSS_SUCCESSOR_RECEIPTS",
             "pair":pair,"selected_cross_scope":CROSS_TASK,"selected_cross_owner":seed["specific_cross_owner"],
             "cross_files_missing":missing,"observed_cross_activation":active,
             "cross_parent_wait_reference_requires_actual_controller_order":True,
             "read_only_resource_observation":r.resources(),"production_lock_opened":False,"production_started":False}
    r.A.save(HOME/"QUEUE_STATUS.json",control)
    print(json.dumps(r.A.pin(HOME/"QUEUE_STATUS.json"),ensure_ascii=False))
