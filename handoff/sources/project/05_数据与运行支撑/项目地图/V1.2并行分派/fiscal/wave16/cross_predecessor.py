"""Read the actual Cross26 064/072 parent, its children, and release for the next fiscal slot."""
from datetime import datetime
import json
from pathlib import Path
import sys

HOME=Path(__file__).resolve().parent
CROSS=HOME.parents[1]/"cross26/wave9"
TASK="cross26.00.2016.segment.064_072"
NATIVE=CROSS/"native"/TASK
BOARD=CROSS/"moderator_064_072_launch"
ACQUISITION=CROSS/"LOCK_ACQUIRED.json"
ATTEMPT=HOME/"CROSS26_ATTEMPT.json"
TERMINAL=HOME/"CROSS26_TERMINAL.json"
WAIT=BOARD/"WAIT.json"
RESULT=CROSS/"NATIVE_RESULT.json"
LEAVING=CROSS/"LEAVING_LOCK.json"


def read(r,attempt):
    a=r.A
    assert a.checked(attempt)==ATTEMPT
    seed=a.read(ATTEMPT)
    assert seed["scope"]==TASK and seed["target_fiscal_scope"]==r.SCOPE
    assert seed["parent_pid"]==3017 and seed["compute_pid"]==3024
    assert seed["lock"]==r.lock_ref()
    sources=seed["lossless_receipts"]
    for name,path in (("board_launch",BOARD/"LAUNCH.json"),("lock_acquired",ACQUISITION),
                      ("compute_launch",NATIVE/"compute.launch.json")):
        assert a.checked(sources[name])==path
    launched=a.read(a.checked(sources["board_launch"]))
    acquired=a.read(a.checked(sources["lock_acquired"]))
    computing=a.read(a.checked(sources["compute_launch"]))
    assert launched["pid"]==acquired["pid"]==seed["parent_pid"] and launched["task"]==acquired["task"]==TASK
    assert acquired["slot"]==launched["slot"] and a.checked(acquired["slot"])==CROSS/"COORDINATOR_SLOT.json"
    assert a.checked(acquired["launcher"])==CROSS/"board064.py" and a.checked(acquired["prepared_plan"])==CROSS/"PREPARED_PLAN_064_072.json"
    assert acquired["identity"]==seed["board_identity"] and computing["identity"]==seed["compute_identity"]
    assert computing["pid"]==seed["compute_pid"]
    if not all(p.is_file() for p in (WAIT,RESULT,LEAVING,NATIVE/"compute.exit.json",NATIVE/"check.exit.json")):
        return None
    wait, result, leaving=map(a.read,(WAIT,RESULT,LEAVING))
    assert wait["source"]=="ACTUAL_PARENT_WAIT" and wait["pid"]==leaving["pid"]==seed["parent_pid"]
    assert wait["native_exit"]==0 and wait["launch"]==sources["board_launch"] and wait["result"]==a.pin(RESULT)
    for label in ("stdout","stderr"):
        assert a.checked(wait[label])==BOARD/f"native.{label}"
    assert result["status"]=="NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and result["task"]==TASK
    assert result["owner"]==seed["native_scope_owner"] and result["formal_writes"]==result["formal_credit"]==0
    assert result["acquisition"]==leaving["acquisition"]==sources["lock_acquired"] and result["leaving"]==a.pin(LEAVING)
    point=result["lock_after"]
    same=seed["lock"]
    assert {k:point[k] for k in same}==same
    assert all(acquired[k]==leaving[k]==same[k] for k in ("device","inode"))
    assert datetime.fromisoformat(acquired["at"])<datetime.fromisoformat(leaving["at"])<=datetime.fromisoformat(wait["at"])
    assert not point["acquired"] and not point["observed_open_pids"]
    assert a.process_identity(seed["parent_pid"])!=tuple(seed["board_identity"])
    assert (result["keys"],result["fixed_state_samples"],result["finite_numeric_samples"])==(16042,17,0)
    kids={}
    busy={seed["parent_pid"]}
    for name in ("compute","check"):
        ref,=result["native_terminals"][name]
        start=a.read(NATIVE/f"{name}.launch.json")
        assert a.checked(ref)==NATIVE/f"{name}.exit.json"
        end=a.read(a.checked(ref))
        assert end["source"]=="OWN_SUBPROCESS_WAIT" and end["native_exit"]==0 and end["reason"] is None
        assert start["pid"]==end["pid"] and start["identity"]==end["identity"]
        assert Path(start["argv"][-1]).is_relative_to(Path(result["owner"]))
        assert a.process_identity(end["pid"])!=tuple(end["identity"])
        kids[name]={"pid":end["pid"],"launch":a.pin(NATIVE/f"{name}.launch.json"),"wait":ref,"native_exit":0}
        busy.add(end["pid"])
    assert kids["compute"]["pid"]==seed["compute_pid"] and len(busy)==3
    assert busy.isdisjoint(r.resources()["open_descriptor_pids"])
    for name in ("completion","comparison"):
        assert a.checked(result[name]).is_relative_to(Path(result["owner"]))
    return {"status":"PASS_EXACT_CROSS26_NATIVE_ZERO_AND_SAME_INODE_RELEASE","scope":TASK,
            "for_fiscal_scope":r.SCOPE,"original_attempt":attempt,"lock":same,"parent_pid":seed["parent_pid"],
            "original_parent_wait":a.pin(WAIT),"original_parent_exit":0,"original_result":a.pin(RESULT),
            "original_leaving":a.pin(LEAVING),"phase_exits":kids,"prior_users_no_longer_hold_inode":sorted(busy),
            "key_count":result["keys"],"fixed_state_samples":result["fixed_state_samples"],
            "owned_scope_output":result["owner"],"original_comparison":result["comparison"],"lock_opened_by_check":False}


if __name__=="__main__":
    import run_pair as r
    receipt=read(r,r.A.pin(ATTEMPT))
    if receipt is None:
        print("WAIT_FOR_ACTUAL_CROSS26_NATIVE_TERMINALS")
        raise SystemExit(75)
    r.A.save(TERMINAL,receipt)
    print(json.dumps(r.A.pin(TERMINAL),ensure_ascii=False))
