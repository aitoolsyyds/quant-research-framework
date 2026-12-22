"""Verify the actual Wave28 pair if the controller reserves it ahead of Cross26."""

from pathlib import Path

from readiness096 import doc,need,pin,prior,FISCAL_SCOPE
from predecessors064 import native_pair_branch,original,pointer

MONTH = prior.PARALLEL/"monthly/wave28"
PAIR = ["other39-daily6.59.2023","month61.36.2016"]
BOUND = MONTH/"PAIR_BOUND_READ_ONLY.json"
REGISTRATION = MONTH/"CURRENT_PREDECESSOR_READBACK.json"
FIELDS = ("pair_result","pair_joint_slot","pair_parent_wait","pair_same_lock_release")


def registered():
    binding,queue = pin(BOUND),pin(REGISTRATION)
    b,q = doc(binding),doc(queue)
    need(b["status"] == "EXACT_PUBLISHED_DAILY_AND_MONTHLY_BINDINGS_READ_ONLY"
         and b["pair"] == PAIR and b["prior_queue"] == queue and q["fiscal"]["scope"] == FISCAL_SCOPE
         and not b["actual_launch_authorized_here"] and not q["real_slot_issued"],
         "PAIR59_MONTH36_REGISTRATION_CHANGED")
    return binding,queue


def verify(slot,live,fiscal_released):
    fields = [
        pointer(slot,"pair_result",MONTH/"controller_runs","RESULT.json"),
        pointer(slot,"pair_joint_slot",MONTH/"controller_runs","JOINT_SLOT.json"),
        pointer(slot,"pair_parent_wait",MONTH,"WAIT.json"),
        pointer(slot,"pair_same_lock_release",MONTH),
    ]
    (rr,result),(sr,order),(wr,wait),(lr,_) = fields
    job = Path(rr["path"]).parent
    need(job.parent == MONTH/"controller_runs" and Path(sr["path"]).parent == job,
         "PAIR59_MONTH36_SLOT_AND_RESULT_OWNERS_DIFFER")
    contract_ref,contract = pointer(order,"contract",MONTH)
    release_ref,release = pointer(order,"release",MONTH)
    bound,queue = map(doc,registered())
    lock = {key:live[key] for key in ("path","device","inode")}
    need(release["owner"] == str(MONTH) and release["files"]["contract"] == contract_ref
         and all(pin(Path(source["path"])) == source for source in release["files"].values())
         and order["pair"] == contract["pair"] == bound["pair"] == PAIR
         and order["issuer_chat"] == prior.COORDINATOR and order["decision"] == contract["decision"]
         and order["shared_lock"] == queue["fiscal"]["lock"] == lock
         and (job/"JOINT_SLOT.sha256").read_text().strip() == sr["sha256"] and order["request"] == pin(job/"REQUEST.json")
         and all(all(contract[role][k] == bound[key][k] for k in ("scope","owner","state","keys","samples"))
                 for role,key in (("daily","daily"),("month","monthly"))),
         "EXACT_REAL_PAIR59_MONTH36_RELEASE_REQUIRED")
    fiscal_rows = [row for row in order["predecessors"] if row["scope"] == FISCAL_SCOPE]
    need(len(fiscal_rows) == 1 and fiscal_rows[0]["verified_terminal_and_release"] == slot["fiscal_terminal"],
         "PAIR_MUST_USE_THIS_FISCAL_TERMINAL")
    request = doc(order["request"])
    acquired = original.exact(result["acquisition"],job/"LOCK_ACQUIRED.json","ACTUAL_PAIR_ACQUISITION_REQUIRED")
    drain = result["drain"]
    ts = original.timestamp
    need(order["controller_pid"] == request["pid"] == acquired["pid"] == wait["pid"]
         and request["identity"] == order["controller_identity"] and request["release"] == release_ref
         and request["contract"] == contract_ref and request["pair"] == PAIR
         and result["status"] == "PASS_PAIR" and result["production"] and result["shared_fd_closed"]
         and not result["problems"] and drain["all_other_openers_gone"] and not drain["other_openers"]
         and acquired["lock"] == lock["path"] and all(acquired[k] == lock[k] for k in ("device","inode"))
         and fiscal_released <= ts(order["start_at"]) <= ts(acquired["at"]) < ts(order["end_at"])
         and ts(acquired["at"]) <= ts(drain["at"]) <= ts(wait["at"])
         and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["controller_result"] == rr,"ACTUAL_PAIR59_MONTH36_WAIT_OR_DRAIN_MISSING")
    pids = set()
    for role in ("daily","month"):
        terminal = result["waits"][role]
        need(ts(acquired["at"]) <= ts(terminal["at"]) <= ts(drain["at"]),"PAIR_BRANCH_TIME_OUTSIDE_ACQUISITION")
        pids.update(native_pair_branch(role,contract[role],terminal,result["business"][role],lock,job))
    return original.close({"parent_wait":wr,"lock_release":lr},
          {"scope":"daily59+month36","pid":request["pid"],"identity":request["identity"]},
          lock,prior.process_identity,live["observed_open_pids"],MONTH,wait,pids)
