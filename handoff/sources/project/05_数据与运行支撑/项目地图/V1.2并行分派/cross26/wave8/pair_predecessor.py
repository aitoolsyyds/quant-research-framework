"""Read back the actual preceding joint run and reuse its original queue validator."""

from pathlib import Path
import sys

from board048 import PAIR_CONTROL, PAIR_HOME, PAIR_RELEASE, doc, need, pin, prior

sys.path.insert(0, str(PAIR_HOME))
import joint_queue
from pair_binding import DECISION


def validate(slot, live):
    contract_ref = pin(PAIR_CONTROL)
    contract = doc(contract_ref)
    release_ref = pin(PAIR_RELEASE)
    lock = {key:live[key] for key in ("path","device","inode")}
    need(lock == contract["queue"]["lock"], "PREDECESSOR_ORIGINAL_INODE_CHANGED")
    pair_ref = slot["prior_pair_result"]
    path = Path(pair_ref["path"])
    job = path.parent
    need(path.name == "RESULT.json" and job.parent == PAIR_HOME / "controller_runs"
         and job.resolve() == job, "EXACT_PREDECESSOR_PAIR_OWNER_REQUIRED")
    order_ref = pin(job / "JOINT_SLOT.json")
    order = doc(order_ref)
    need(slot.get("prior_pair_slot") == order_ref and (job / "JOINT_SLOT.sha256").read_text().strip() == order_ref["sha256"]
         and order["pair"] == contract["pair"] and order["issuer_chat"] == prior.COORDINATOR
         and order["release"] == release_ref and order["contract"] == contract_ref
         and order["decision"] == DECISION and order["shared_lock"] == lock
         and order["request"] == pin(job / "REQUEST.json"), "EXACT_JOINT_SLOT_BINDING")
    registered = doc(order["request"])
    need((registered["pid"], registered["identity"]) == (order["controller_pid"], order["controller_identity"])
         and registered["pair"] == contract["pair"] and registered["release"] == release_ref,
         "ORIGINAL_JOINT_CONTROLLER_IDENTITY")
    openers = live["observed_open_pids"]
    joint_queue.validate(order, contract["queue"], prior.process_identity, openers)

    result = doc(pair_ref)
    acquired = doc(result["acquisition"])
    drained = result["drain"]
    close_at = joint_queue.time(drained["at"])
    pair_pid = registered["pid"]
    need(result["status"] == "PASS_PAIR" and result["production"] and result["shared_fd_closed"]
         and result["problems"] == {} and drained["all_other_openers_gone"] and not drained["other_openers"]
         and result["acquisition"] == pin(job / "LOCK_ACQUIRED.json") and acquired["pid"] == pair_pid
         and acquired["lock"] == lock["path"] and all(acquired[k] == lock[k] for k in ("device","inode"))
         and joint_queue.time(order["start_at"]) <= joint_queue.time(acquired["at"]) <= close_at
         and prior.process_identity(pair_pid) != tuple(registered["identity"]) and pair_pid not in openers,
         "ORIGINAL_PREDECESSOR_PAIR_NOT_PASSED_AND_DRAINED")
    for role in ("daily","month"):
        settings = contract[role]
        business = result["business"][role]
        wait = result["waits"][role]
        need(wait == doc(pin(job / f"{role}.exit.json"))
             and wait["launch"] == pin(job / f"{role}.launch.json")
             and wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == 0
             and joint_queue.time(acquired["at"]) <= joint_queue.time(wait["at"]) <= close_at,
             "ORIGINAL_PAIRED_PARENT_WAIT: "+role)
        root = Path(settings["state"]) / "attempts" / settings["scope"]
        phases = {phase: joint_queue.live_phase(ref,root,phase,lock)
                  for phase,ref in zip(("compute","check"),business["exits"],strict=True)}
        need(not ({wait["pid"]} | {p[k] for p in phases.values() for k in ("pid","supervisor_pid")})
             & set(openers), "ORIGINAL_PAIRED_NATIVE_STILL_OWNS_DESCRIPTOR: "+role)
        report = joint_queue.completion(business["receipt"],
            Path(business["exits"][1]["path"]).with_name("receipt.json"), "EXACT_PAIRED_B_RECEIPT")
        counts = report["observed"]["counts"]
        need(report["task_id"] == settings["scope"] and report["status"] == "passed" and report["complete"]
             and counts == business["coverage"]
             and counts["structure"]["checked"] == counts["structure"]["expected"] == settings["keys"]
             and counts["numeric"]["checked"] == counts["numeric"]["expected"] == settings["samples"]
             and counts["structure"]["differences"] == counts["numeric"]["differences"] == 0,
             "EXACT_PAIRED_STRUCTURE_AND_FIXED_B: "+role)
    return close_at
