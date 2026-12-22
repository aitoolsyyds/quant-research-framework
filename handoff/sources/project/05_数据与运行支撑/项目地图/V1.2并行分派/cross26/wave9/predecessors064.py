"""Validate real fiscal and paired terminal evidence for the current queue."""

from pathlib import Path
import sys

from preflight064 import FISCAL, doc, need, pin, prior

MONTHLY = prior.PARALLEL / "monthly/wave26"
DAY_HOME = prior.PARALLEL / "daily6/wave15"
FISCAL_SCOPE = "fiscal162.201808.201809"
PAIR = ["other39-daily6.57.2023","month61.43.2015"]
ORDER = [FISCAL_SCOPE,PAIR]
FISCAL_KEYS = ("fiscal_terminal",)
PAIR_KEYS = ("pair_result","pair_joint_slot","pair_parent_wait","pair_same_lock_release")

sys.path.insert(0,str(MONTHLY))
try:
    import queue_next as original
    import pair_binding as joint
finally:
    sys.path.remove(str(MONTHLY))


def pointer(slot, name, root, basename=None):
    ref = slot.get(name)
    need(isinstance(ref,dict) and {"path","sha256","bytes"} <= ref.keys(), "ACTUAL_PREDECESSOR_POINTER_MISSING: "+name)
    path = Path(ref["path"])
    need(path.is_absolute() and path.is_relative_to(root) and path.resolve() == path
         and (basename is None or path.name == basename), "ACTUAL_PREDECESSOR_PATH_MISMATCH: "+name)
    need(path.is_file(), "ACTUAL_PREDECESSOR_FILE_MISSING: "+name)
    return ref,doc(ref)


def read_fiscal(slot, lock, openers):
    ref, release = pointer(slot,"fiscal_terminal",prior.PARALLEL)
    path = Path(ref["path"])
    need(path.is_relative_to(FISCAL) or path.is_relative_to(MONTHLY), "FISCAL_TERMINAL_OUTSIDE_REGISTERED_OWNERS")
    need(release.get("scope") == FISCAL_SCOPE and release.get("issuer_chat") == prior.COORDINATOR
         and release.get("disposition") == "NATIVE_COMPLETE_AND_RELEASED", "ACTUAL_FISCAL_TERMINAL_REQUIRED")
    identity_ref = pin(MONTHLY/"FISCAL_LIVE_IDENTITY.json")
    who = doc(identity_ref)
    identity = dict(scope=FISCAL_SCOPE,pid=who["pid"],identity=who["identity"])
    contract = dict(fiscal_root=str(FISCAL),fiscal_live_identity=identity_ref,fiscal_stage=pin(FISCAL/"STAGING.json"))
    _,close,proof = original.fiscal(identity,release,contract,lock,prior.process_identity,openers)
    return ref,close,proof


def native_pair_branch(role, settings, wait, business, lock, job):
    need(wait == doc(pin(job/f"{role}.exit.json")) and wait["launch"] == pin(job/f"{role}.launch.json")
         and wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait.get("interruption") is None and not wait.get("escalated"),
         "ACTUAL_PAIR_BRANCH_PARENT_WAIT_REQUIRED: "+role)
    launch = doc(wait["launch"])
    acquired = doc(pin(job/"LOCK_ACQUIRED.json"))
    need(launch["pid"] == wait["pid"] and launch["parent"] == acquired["pid"]
         and launch["inherited_fd"] == acquired["fd"], "PAIR_BRANCH_PARENT_OR_SHARED_FD_MISMATCH: "+role)
    for stream in ("stdout","stderr"):
        ref = wait[stream]
        need(pin(job/f"{role}.{stream}") == ref, "PAIR_BRANCH_STREAM_MISMATCH: "+role)
    path = Path(settings["state"]) / "attempts" / settings["scope"]
    pids = {wait["pid"]}
    refs = business["exits"]
    need(len(refs) == 2, "PAIR_BRANCH_TWO_NATIVE_EXITS_REQUIRED: "+role)
    for phase, ref in zip(("compute","check"),refs,strict=True):
        target = Path(ref["path"])
        need(target.parent.parent == path and target.name == "exit.json"
             and target.parent.name.startswith(phase+"-"), "PAIR_NATIVE_PHASE_WRONG_OWNER: "+role)
        end = doc(ref)
        need(end["phase"] == phase and type(end["native_exit"]) is int and end["native_exit"] == end["supervisor_exit"] == 0
             and end["reason"] is None and end["reconciled_orphan"] is False, "PAIR_NATIVE_PHASE_FAILED: "+role)
        worker = end["proofs"]["worker_launched"]
        need(pin(target.with_name("worker_launched.json")) == worker, "PAIR_WORKER_LAUNCH_PATH_MISMATCH: "+role)
        started = doc(worker)
        need(started["pid"] == end["supervisor_pid"]
             and started["production_lease"]["fd"] == launch["inherited_fd"]
             and all(started["production_lease"][k] == lock[k] for k in ("device","inode")),
             "PAIR_NATIVE_PHASE_WRONG_INHERITED_INODE: "+role)
        pids.update((end["pid"],end["supervisor_pid"]))
    proof = original.exact(business["receipt"],Path(refs[1]["path"]).with_name("receipt.json"),"ACTUAL_PAIR_B_REQUIRED")
    counts = proof["observed"]["counts"]
    need(proof["task_id"] == settings["scope"] and proof["status"] == "passed" and proof["complete"]
         and counts == business["coverage"]
         and [(counts[k]["checked"],counts[k]["expected"],counts[k]["differences"]) for k in ("structure","numeric")]
            == [(settings["keys"],settings["keys"],0),(settings["samples"],settings["samples"],0)],
         "EXACT_PAIR_B_GRID_AND_SAMPLES_REQUIRED: "+role)
    return pids


def read_pair(slot, lock, openers, fiscal):
    ref,result = pointer(slot,"pair_result",MONTHLY/"controller_runs","RESULT.json")
    order_ref,order = pointer(slot,"pair_joint_slot",MONTHLY/"controller_runs","JOINT_SLOT.json")
    wait_ref,wait = pointer(slot,"pair_parent_wait",MONTHLY,"WAIT.json")
    close_ref,_ = pointer(slot,"pair_same_lock_release",MONTHLY)
    job = Path(ref["path"]).parent
    need(job.parent == MONTHLY/"controller_runs" and Path(order_ref["path"]).parent == job,
         "PAIR_RESULT_AND_SLOT_DIFFERENT_OWNERS")
    contract_ref = order["contract"]
    release_ref = order["release"]
    contract = original.exact(contract_ref,joint.CONTRACT,"BOUND_PAIR_CONTRACT_MISSING")
    release = original.exact(release_ref,joint.RELEASE,"BOUND_PAIR_RELEASE_MISSING")
    need(release["owner"] == str(MONTHLY) and release["schema"] == joint.SCHEMA
         and release["files"]["contract"] == contract_ref
         and all(pin(Path(ref2["path"])) == ref2 for ref2 in release["files"].values()),
         "BOUND_PAIR_RELEASE_OR_PINS_DRIFT")
    month = doc(pin(MONTHLY/"MONTH_CONTROL.json"))["month"]
    day = doc(pin(DAY_HOME/"PAIR_DAILY_BINDING.json"))["daily"]
    need(contract["pair"] == order["pair"] == PAIR and contract["queue"]["lock"] == order["shared_lock"] == lock
         and order["issuer_chat"] == prior.COORDINATOR and order["decision"] == contract["decision"]
         and (job/"JOINT_SLOT.sha256").read_text().strip() == order_ref["sha256"]
         and order["request"] == pin(job/"REQUEST.json")
         and all(all(contract[role][k] == expected[k] for k in ("scope","owner","state","keys","samples"))
                 for role,expected in (("daily",day),("month",month))), "ACTUAL_JOINT_SLOT_AND_SCOPE_REQUIRED")
    sequence = order["predecessors"]
    need([row["scope"] for row in sequence] == [joint.PRIOR,FISCAL_SCOPE]
         and sequence[1]["verified_terminal_and_release"] == fiscal[0], "PAIR_MUST_FOLLOW_EXACT_FISCAL")
    chain = original.validate(order,contract["queue"],prior.process_identity,openers)
    need(chain["fiscal"] == fiscal[2], "PAIR_FISCAL_RECOVERY_OR_SCOPE_DRIFT")
    request = doc(order["request"])
    acquired = original.exact(result["acquisition"],job/"LOCK_ACQUIRED.json","ACTUAL_PAIR_ACQUISITION_MISSING")
    drained = result["drain"]
    start, end, acquired_at, drain_at = map(original.timestamp,
        (order["start_at"],order["end_at"],acquired["at"],drained["at"]))
    need(request["pid"] == order["controller_pid"] == acquired["pid"] == wait["pid"]
         and request["identity"] == order["controller_identity"] and request["contract"] == contract_ref
         and request["release"] == release_ref and request["pair"] == PAIR
         and result["status"] == "PASS_PAIR" and result["production"] and result["shared_fd_closed"]
         and not result["problems"] and drained["all_other_openers_gone"] and not drained["other_openers"]
         and acquired["lock"] == lock["path"] and all(acquired[k] == lock[k] for k in ("device","inode"))
         and fiscal[1] <= start <= acquired_at < end and acquired_at <= drain_at
         and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["controller_result"] == ref and original.timestamp(wait["at"]) >= drain_at,
         "ACTUAL_PAIRED_PARENT_EXIT_OR_SHARED_DRAIN_MISSING")
    participants = set()
    for role in ("daily","month"):
        child_wait = result["waits"][role]
        need(acquired_at <= original.timestamp(child_wait["at"]) <= drain_at,"PAIR_BRANCH_WAIT_OUTSIDE_PARENT")
        participants.update(native_pair_branch(role,contract[role],child_wait,result["business"][role],lock,job))
    entry = {"scope":"daily57+month43","pid":request["pid"],"identity":request["identity"]}
    close = original.close({"parent_wait":wait_ref,"lock_release":close_ref},entry,lock,
                           prior.process_identity,openers,MONTHLY,wait,participants)
    return close


def verify(slot, live):
    lock = {k:live[k] for k in ("path","device","inode")}
    openers = live["observed_open_pids"]
    need(lock["path"] == str(prior.LOCK),"SIGNED_QUEUE_WRONG_SHARED_INODE")
    fiscal = read_fiscal(slot,lock,openers)
    return read_pair(slot,lock,openers,fiscal)
