"""Require the registered fiscal and follow-on joint native terminals."""

from pathlib import Path

from stage080 import FISCAL, FISCAL_SCOPE, MONTHLY, PAIR, OLD_LAUNCH, doc, pin, need, prior, previous

from predecessors064 import native_pair_branch, original, pointer


def fiscal_close(ref, receipt, entry,lock,openers):
    need(Path(ref["path"]).is_relative_to(FISCAL) or Path(ref["path"]).is_relative_to(MONTHLY),
         "FISCAL_RELEASE_OUTSIDE_REGISTERED_AREA")
    need(receipt.get("scope") == entry["scope"] == FISCAL_SCOPE and receipt.get("issuer_chat") == prior.COORDINATOR
         and receipt.get("disposition") == "NATIVE_COMPLETE_AND_RELEASED","FISCAL_ACTUAL_COMPLETION_REQUIRED")
    run = FISCAL/"run-001"
    stage = doc(pin(FISCAL/"STAGING.json"))
    admission = original.exact(receipt.get("admission"),run/"admission.json","FISCAL_ACTUAL_ADMISSION_REQUIRED")
    proof = original.exact(receipt.get("completion_evidence"),FISCAL/"VERIFICATION.json","FISCAL_ACTUAL_B_REQUIRED")
    need(proof["scope"] == stage["scope"] == FISCAL_SCOPE
         and proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
         and proof["verification_published_under_shared_flock"] is True and proof["shared_lock"] == stage["shared_lock"] == lock
         and proof["staged"] == admission["staged"] == pin(FISCAL/"STAGING.json")
         and (proof["keys"],proof["prespecified_samples"],proof["prespecified_differences"])
            == (stage["expected_keys"],stage["expected_samples"],0)
         and original.timestamp(admission["at"]) >= original.timestamp(doc(pin(OLD_LAUNCH/"WAIT.json"))["at"]),
         "FISCAL_TERMINAL_SCOPE_OR_ORDER_MISMATCH")
    times = []
    pids = []
    for phase in ("compute","check"):
        ref2 = original.one(receipt,phase)
        ended = original.exact(ref2,run/f"{phase}.exit.json","FISCAL_ORIGINAL_PHASE_MISSING: "+phase)
        info = proof["native"][phase]
        start = original.exact(info["launch"],run/f"{phase}.launch.json","FISCAL_ORIGINAL_PHASE_LAUNCH_MISSING")
        child = original.exact(info["identity"],run/f"{phase}.identity.json","FISCAL_CHILD_DESCRIPTOR_PROOF_MISSING")
        need(info["wait"] == ref2 and ended["source"] == "OWN_SUBPROCESS_WAIT" and type(ended["exit_code"]) is int
             and ended["exit_code"] == 0 and ended["launched"] == info["launch"]
             and ended["pid"] == start["pid"] == child["pid"] and child["ppid"] == entry["pid"]
             and (child["inherited_lock_device"],child["inherited_lock_inode"]) == (lock["device"],lock["inode"])
             and child["staged_sha256"] == admission["staged"]["sha256"], "FISCAL_NATIVE_PHASE_NOT_CLEAN: "+phase)
        times.extend((original.timestamp(start["at"]),original.timestamp(ended["at"])))
        pids.append(ended["pid"])
    wait_ref = receipt.get("parent_wait")
    need(wait_ref and Path(wait_ref["path"]).is_relative_to(FISCAL),"FISCAL_REAL_OUTER_WAIT_MISSING")
    box = Path(wait_ref["path"]).parent
    wait = original.parent_wait(receipt,entry,box,original.timestamp(proof["at"]))
    launch = doc(pin(box/"LAUNCH.json"))
    need(launch["pid"] == wait["pid"] and launch["scope"] == FISCAL_SCOPE
         and launch["order"] == admission["predecessors"]["controller_order_receipt"]
         and [original.timestamp(admission["at"]),*times,original.timestamp(proof["at"])]
            == sorted([original.timestamp(admission["at"]),*times,original.timestamp(proof["at"])]),
         "FISCAL_PARENT_OR_NATIVE_ORDER_CHANGED")
    return original.close(receipt,entry,lock,prior.process_identity,openers,FISCAL,wait,pids)


def verify(slot,live):
    lock = {k:live[k] for k in ("path","device","inode")}
    openers = live["observed_open_pids"]
    fiscal_ref,fiscal = pointer(slot,"fiscal_terminal",prior.PARALLEL)
    result_ref,result = pointer(slot,"pair_result",MONTHLY/"controller_runs","RESULT.json")
    order_ref,order = pointer(slot,"pair_joint_slot",MONTHLY/"controller_runs","JOINT_SLOT.json")
    wait_ref,wait = pointer(slot,"pair_parent_wait",MONTHLY,"WAIT.json")
    release_ref,_ = pointer(slot,"pair_same_lock_release",MONTHLY)
    job = Path(result_ref["path"]).parent
    need(Path(order_ref["path"]).parent == job and job.parent == MONTHLY/"controller_runs",
         "PAIR_SLOT_RESULT_DIFFERENT_OWNERS")
    controls = doc(pin(MONTHLY/"BOUND_PAIR_HANDOFF.json"))
    contract_ref,contract = pointer(order,"contract",MONTHLY)
    bound_release,manifest = pointer(order,"release",MONTHLY)
    need(manifest["owner"] == str(MONTHLY) and manifest["files"]["contract"] == contract_ref
         and all(pin(Path(ref["path"])) == ref for ref in manifest["files"].values()),"PAIR_RELEASE_CLOSURE_CHANGED")
    need(order["pair"] == contract["pair"] == controls["pair"] == PAIR
         and order["shared_lock"] == controls["same_shared_original_inode"] == lock
         and order["issuer_chat"] == prior.COORDINATOR and order["decision"] == contract["decision"]
         and (job/"JOINT_SLOT.sha256").read_text().strip() == order_ref["sha256"]
         and order["request"] == pin(job/"REQUEST.json")
         and all(all(contract[role][k] == controls[role][k] for k in ("scope","owner","state","keys","samples"))
                 for role in ("daily","month")),"EXACT_PUBLISHED_PAIR_ACTUAL_ORDER_REQUIRED")
    entries = order["predecessors"]
    fiscal_entries = [row for row in entries if row["scope"] == FISCAL_SCOPE]
    need(len(fiscal_entries) == 1 and entries[-1] == fiscal_entries[0]
         and fiscal_entries[0]["verified_terminal_and_release"] == fiscal_ref,"ACTUAL_PAIR_MUST_FOLLOW_EXACT_FISCAL")
    released = fiscal_close(fiscal_ref,fiscal,fiscal_entries[0],lock,openers)
    request = doc(order["request"])
    acquired = original.exact(result["acquisition"],job/"LOCK_ACQUIRED.json","PAIR_ACTUAL_ACQUISITION_REQUIRED")
    drained = result["drain"]
    ts = original.timestamp
    need(order["release"] == request["release"] == bound_release and request["contract"] == contract_ref
         and order["controller_pid"] == request["pid"] == wait["pid"] == acquired["pid"]
         and request["identity"] == order["controller_identity"] and request["pair"] == PAIR
         and result["status"] == "PASS_PAIR" and result["production"] and result["shared_fd_closed"]
         and drained["all_other_openers_gone"] and not drained["other_openers"] and not result["problems"]
         and acquired["lock"] == lock["path"] and all(acquired[k] == lock[k] for k in ("device","inode"))
         and released <= ts(order["start_at"]) <= ts(acquired["at"]) < ts(order["end_at"])
         and ts(acquired["at"]) <= ts(drained["at"]) <= ts(wait["at"])
         and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["controller_result"] == result_ref,"ACTUAL_PAIR_PARENT_WAIT_OR_DRAIN_REQUIRED")
    pids = set()
    for role in ("daily","month"):
        child = result["waits"][role]
        need(ts(acquired["at"]) <= ts(child["at"]) <= ts(drained["at"]),"PAIR_CHILD_WAIT_OUTSIDE_ACQUISITION")
        pids.update(native_pair_branch(role,contract[role],child,result["business"][role],lock,job))
    entry = dict(scope="daily58+month33",pid=request["pid"],identity=request["identity"])
    return original.close(dict(parent_wait=wait_ref,lock_release=release_ref),entry,lock,prior.process_identity,
                          openers,MONTHLY,wait,pids)
