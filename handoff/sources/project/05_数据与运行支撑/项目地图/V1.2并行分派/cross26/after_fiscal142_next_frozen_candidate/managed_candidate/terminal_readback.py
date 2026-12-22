"""Read the original 112_120 terminal and release without taking the production lease."""
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed as M

P, C = M.P, M.C
BASE = M.ATTEMPT
need = C.need


def fence(event, args):
    # The original terminal reader may digest outputs from this one completed owner.
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.is_relative_to(P.FUTURE_OWNER / "output") and path.suffix == ".gz":
            need(not args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND),
                 "ONLY_COMPLETED_THIS_SEGMENT_READ_ONLY")
            return
    P.O.audit(event,args)


def readback():
    terminal_path = BASE / "NATIVE_TERMINAL_READBACK.json"
    wait_path = BASE / "WAIT.json"
    if not wait_path.is_file() or not terminal_path.is_file():
        if wait_path.is_file():
            early = C.read(C.pin(wait_path),wait_path)
            need(P.zero(early["native_exit"]), "PRESERVE_KNOWN_NONZERO_REAL_112_120_PARENT")
        return {"status":"WAIT_ACTUAL_CROSS112_120_PARENT_A_B_AND_SAME_INODE_RELEASE","formal_bucket_credit":0},75
    terminal_ref = C.pin(terminal_path)
    done = C.read(terminal_ref,terminal_path)
    wait = C.read(done["native_wait"],wait_path)
    launch = C.read(wait["launch"],BASE/"LAUNCH.json")
    slot = C.read(launch["slot"],M.SLOT)
    result = C.read(done["result"],BASE/"RESULT.json")
    acquired = C.read(result["acquisition"],BASE/"LOCK_ACQUIRED.json")
    release = C.read(done["same_inode_release"],BASE/"SAME_INODE_RELEASE.json")
    _, queue, job, _ = M.archived()
    physical, phases = M.verify_completed(M.original_reader(),queue,job,P.FUTURE_OWNER/"COMPLETED.json",BASE)
    inode = P.O.same_inode()
    fiscal = slot["predecessors"]["refs"]["fiscal142"]
    fiscal_release = slot["predecessors"]["refs"]["same_inode_release"]
    need(all(item["scope"] == M.SCOPE and item["segment"] == M.SEGMENT for item in (slot,done,wait,launch,result,release))
         and done["status"] == "ACTUAL_CROSS26_2017_00_112_120_PARENT_AND_AB_SAME_INODE_CLOSED"
         and result["status"] == M.RESULT and done["native_phases"] == result["native_phases"] == phases
         and (done["keys"],done["fixed_HELD_samples"],done["full_bucket_year"],done["formal_credit"]) == (15028,18,False,0)
         and done["completion"] == physical == result["completion"] == release["completion"]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and P.zero(wait["native_exit"])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"] == acquired["pid"] == launch["identity"][0]
         and launch["argv"] == M.command(launch["slot"]) and result["slot"] == acquired["slot"] == launch["slot"]
         and wait["stdout"] == C.pin(BASE/"native.stdout") and C.read(wait["stdout"],BASE/"native.stdout") == result
         and wait["stderr"] == C.pin(BASE/"native.stderr")
         and result["descriptor_closed"] is True and slot["shared_lock"] == inode
         and acquired["latest_real_predecessor_release"] == fiscal_release == fiscal["same_inode_release"]
         and P.O.closure(C.read(fiscal_release,P.FISCAL_BOARD/"SAME_INODE_RELEASE.json"),inode)
         and C.read(fiscal["formal"],P.FISCAL_FINAL)["status"] == "WAVE33_FISCAL142_READBACK"
         and C.read(fiscal["formal"],P.FISCAL_FINAL)["at"] == fiscal["formal_at"]
         and P.O.closure(release,inode) and release["parent_wait"] == done["native_wait"] and release["result"] == done["result"],
         "EXACT_CROSS112_120_ORIGINAL_NATIVE_AND_LATEST_PREDECESSOR_RELEASE_REQUIRED")
    P.O.timestamps(fiscal["formal_at"],launch["at"],acquired["at"],result["at"],wait["at"],release["acquired_at"],release["closed_at"])
    return {"status":"CROSS112_120_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES","terminal":terminal_ref,
            "actual_original_AB":phases,"same_inode_release":done["same_inode_release"],"wave33_fiscal_release":fiscal_release,"wave33_fiscal_formal":fiscal["formal"],
            "structure_keys":15028,"fixed_HELD_samples":18,"formal_bucket_credit":0,"production_lock_opened":False},0


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1,"EXACT_ISOLATED_READONLY_TERMINAL")
    sys.addaudithook(fence)
    try:
        answer, code = readback()
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        answer, code = {"status":"REFUSED_TERMINAL_READBACK_PRESERVE","reason":str(error),"formal_bucket_credit":0},2
    print(json.dumps(answer,ensure_ascii=False,indent=2))
    raise SystemExit(code)
