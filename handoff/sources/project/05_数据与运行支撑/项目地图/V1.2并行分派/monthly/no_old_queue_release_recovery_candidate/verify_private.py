"""Read the real blocked gate and exercise the phase sequence under a private lock."""
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M
P = M.P


def reject(method, error, prefix):
    try:
        method()
    except error as issue:
        assert prefix in str(issue)
        return str(issue)
    raise AssertionError("UNEXPECTED_PRIVATE_ACTIVATION")


def private_phases(folder, outcome):
    fixture = folder / f"native-{outcome}.lock"
    fixture.touch()
    seen, checks = [], []
    with fixture.open("rb") as lease:
        fcntl.flock(lease.fileno(),fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(lease.fileno())

        def phase(_node, role, attempt, mode, descriptor):
            assert (attempt,mode) == (1,"fresh")
            code = outcome if role == "compute" else 0
            script = "import os,sys; fd,inode,result=map(int,sys.argv[1:]); assert os.fstat(fd).st_ino==inode; sys.exit(result)"
            actual = subprocess.run([sys.executable,"-I","-B","-c",script,str(descriptor.fileno()),str(st.st_ino),str(code)],
                                    pass_fds=(descriptor.fileno(),),check=False)
            seen.append((role,actual.returncode))
            if actual.returncode:
                raise ValueError("PRIVATE_ACTUAL_NATIVE_COMPUTE_FAILED")

        callback = {"native_phase":phase,"verify":lambda:checks.append(True)}
        if outcome:
            reject(lambda:M.controlled_phases(callback,{},lease),ValueError,"PRIVATE_ACTUAL_NATIVE_COMPUTE_FAILED")
        else:
            M.controlled_phases(callback,{},lease)
    with fixture.open("rb") as recovered:
        fcntl.flock(recovered.fileno(),fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert os.fstat(recovered.fileno()).st_ino == st.st_ino
    assert seen == ([("compute",outcome)] if outcome else [("compute",0),("check",0)])
    assert checks == ([] if outcome else [True])
    return {"phase_process_exits": dict(seen),"B_receipt_verifier_invoked": bool(checks),"private_inode_reacquired":True}


def main():
    actual = P.read(HERE/"ACTUAL_PREFLIGHT.json")
    route = actual["native_original_code_and_route"]
    assert actual["annual_frozen_contract"]["keys"] == 34587
    assert actual["annual_frozen_contract"]["fixed_B_samples"] == 1464
    assert route["old_lane_and_38_2025_check_currently_stopped"]
    issues = [reject(lambda:M.route_clear(actual),M.Pending,"WAIT_ORIGINAL_LANE1")]
    drained = deepcopy(actual)
    fake = drained["native_original_code_and_route"]
    fake["old_router_identity_still_present"] = fake["old_check_identity_still_present"] = False
    issues.append(reject(lambda:M.route_clear(drained),M.Pending,"WAIT_ACTUAL_LEGACY_LANE"))
    fake["observed_legacy_lease_openers"] = {key:[] for key in fake["observed_legacy_lease_openers"]}
    M.route_clear(drained)
    fake["bucket39_attempt_started"] = True
    issues.append(reject(lambda:M.route_clear(drained),ValueError,"WRONG_ROUTE_OR_EXISTING_BUCKET39"))
    with patch.dict(os.environ,{"CODEX_THREAD_ID":"private-no-root-authority"}):
        issues.append(reject(lambda:M.approve("0"*64),ValueError,"ACTUAL_ORIGINAL_COORDINATOR_CHAT_REQUIRED"))
    orig = M.original_driver()
    assert orig["RUN"]==M.RUN and orig["SCOPE"]==P.SCOPE and orig["YEAR"]==2010
    assert orig["native_phase"].__globals__["NATIVE"] == orig["NATIVE"] and callable(orig["verify"])
    with TemporaryDirectory(prefix="scope39-private-",dir=HERE) as name:
        folder=Path(name)
        def audit(event,args):
            if event == "open" and not isinstance(args[0],int):
                path=Path(os.fsdecode(args[0])).resolve()
                assert path.suffix!=".lock" or path.is_relative_to(folder)
        sys.addaudithook(audit)
        positive, failed = private_phases(folder,0), private_phases(folder,17)
    assert not any((M.RUN/name).exists() for name in ("runs","native_state","LEASE.json","FAILED.json"))
    return {"status":"PRIVATE_MONTH39_PHASE_HANDOFF_AND_LIVE_GATES_VERIFIED","scope":P.SCOPE,
            "actual_original_driver_bound":True,"private_AB":positive,"private_A_failure":failed,"refusals":issues,
            "production_started":False,"production_lock_opened":False,"formal_written":False}


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    print(json.dumps(main(),ensure_ascii=False,indent=2))
