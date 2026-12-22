"""Refusal and original continuation tests. No factor worker or shared lock access."""

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys

import board064 as b


def rejected(call,message):
    try:
        call()
    except (ValueError,OSError) as error:
        assert str(error) == message, error
        return str(error)
    raise AssertionError(f"not refused: {message}")


def continuation_boundary(directory):
    directory.mkdir()
    owner = directory/"fixture_owner"
    b.base.claim_owner(owner,directory/"native"/b.TASK)
    plan = b.base.rebind(b.doc(b.pin(b.PLAN)),owner)
    plan_ref = b.publish(owner/"PLAN.json",plan)
    b.publish(owner/"PLAN_REF.json",plan_ref)
    rows = b.prefix()
    q = b.base.queue_for(rows,b.job(plan_ref,owner),plan["request"],plan["gold"])
    proven = b.validate_prefix(q,rows)
    files = [ref for _,proof in proven for ref in proof["pairs"]]
    queue_ref = b.publish(directory/"QUEUE.json",q)
    selected = dict(scope=b.SCOPE,scope_queue=queue_ref,allowed_segments=[j["id"] for j in q["jobs"]])
    run = b.base.native_continuation(directory,owner)

    class HaltBeforeNative(Exception):
        pass

    class Record:
        def phase(self,task,phase):
            self.call = (task,phase,self.EXACT_ARGV)
            raise HaltBeforeNative

    record = Record()
    skipped = rejected(lambda:run(selected | {"allowed_segments":["064_072"]},record),
                       "ROOT_CONTIGUOUS_FACTOR_SELECTION")
    try:
        run(selected,record)
    except HaltBeforeNative:
        task,phase,argv = record.call
        assert (task,phase) == (b.TASK,"compute") and argv == b.prior.segment_invocation(plan,plan_ref)
    else:
        raise AssertionError("original scheduler did not reach the exact next phase")
    assert all(b.pin(Path(ref["path"])) == ref for ref in files)
    assert not (directory/"native").exists() and not (owner/"output").exists()
    return dict(original_scheduler=b.pin(Path(b.base.ORIGINAL.__file__)),selection=selected["allowed_segments"],
                actual_stopped_at={"task":task,"phase":phase,"argv":argv},
                retained_segments=4,unchanged_retained_payload_hashes=len(files),
                wrong_selection=skipped,recomputed_retained_segments=0)


def prove(directory):
    assert directory.parent == b.HERE and not directory.exists()
    directory.mkdir()
    script = Path(__file__).resolve()

    def guard(event,args):
        if event == "open" and isinstance(args[0],(str,bytes)):
            path = Path(os.path.abspath(os.fsdecode(args[0])))
            if path.is_relative_to(directory) and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
                return
        if event == "subprocess.Popen" and args[1][2:4] == [str(script),"--guarded-entry"]:
            return
        b.preflight.prevent_effects(event,args)

    sys.addaudithook(guard)
    live = b.prior.lock_state()
    lock = {k:live[k] for k in ("path","device","inode")}
    md = b.predecessors
    intervals = datetime.fromisoformat(b.prior.now())
    template = dict(issuer_chat=b.prior.COORDINATOR,decision="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
                    task=b.TASK,output_owner=str(b.OWNER),prepared_plan=b.pin(b.PLAN),launcher=b.pin(b.ENTRY),
                    queue_order=b.ORDER,start_at=(intervals-timedelta(seconds=1)).isoformat(),
                    end_at=(intervals+timedelta(seconds=60)).isoformat())
    header = b.adapt(b.base.slot_header,__file__=str(b.ENTRY),OWNER=b.OWNER,TASK=b.TASK,QUEUE_ORDER=b.ORDER)
    checks = {
        "wrong_role":rejected(lambda:header(template | {"issuer_chat":"FIXTURE_WRONG_ROLE"},intervals,b.pin(b.PLAN)),
                              "WRONG_COORDINATOR_ROLE_OR_DECISION"),
        "wrong_order":rejected(lambda:header(template | {"queue_order":b.ORDER[::-1]},intervals,b.pin(b.PLAN)),
                               "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE"),
        "wrong_scope":rejected(lambda:header(template | {"task":b.base.TASK},intervals,b.pin(b.PLAN)),
                               "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE"),
        "missing_fiscal_receipt":rejected(lambda:md.verify({},live),"ACTUAL_PREDECESSOR_POINTER_MISSING: fiscal_terminal"),
        "fiscal_registration_is_not_completion":rejected(
            lambda:md.read_fiscal({"fiscal_terminal":b.pin(md.MONTHLY/"FISCAL_LIVE_IDENTITY.json")},lock,[]),
            "ACTUAL_FISCAL_TERMINAL_REQUIRED"),
    }
    who_ref = b.pin(md.MONTHLY/"FISCAL_LIVE_IDENTITY.json")
    who = b.doc(who_ref)
    f_entry = dict(scope=md.FISCAL_SCOPE,pid=who["pid"],identity=who["identity"])
    f_context = dict(fiscal_root=str(md.FISCAL),fiscal_live_identity=who_ref,fiscal_stage=b.pin(md.FISCAL/"STAGING.json"))
    f_release = {"admission":b.pin(md.FISCAL/"run-001/admission.json")}
    checks["missing_fiscal_original_verification"] = rejected(
        lambda:md.original.fiscal(f_entry,f_release,f_context,lock,b.prior.process_identity,live["observed_open_pids"]),
        "FISCAL_VERIFICATION_TERMINAL_MISSING")
    checks["missing_fiscal_parent_wait"] = rejected(
        lambda:md.original.parent_wait({},f_entry,md.FISCAL/"moderator_native_launch",intervals),
        "ACTUAL_PARENT_WAIT_MISSING "+md.FISCAL_SCOPE)
    checks["missing_fiscal_release"] = rejected(
        lambda:md.original.close({},f_entry,lock,b.prior.process_identity,[],md.FISCAL,{},[]),
        "MISSING_SAME_INODE_RELEASE "+md.FISCAL_SCOPE)

    old_home = md.MONTHLY.with_name("wave25")
    old_job = old_home/"controller_runs/mp36_dp56_20261208_recovered_v3"
    actual = b.doc(b.pin(old_job/"RESULT.json"))
    old_contract = b.doc(b.pin(old_home/"PAIR_CONTROL_V3.json"))
    checks["old_result_wrong_live_pair"] = rejected(
        lambda:md.read_pair({"pair_result":b.pin(old_job/"RESULT.json")},lock,[],None),
        "ACTUAL_PREDECESSOR_PATH_MISMATCH: pair_result")
    read_pair_old_root = b.adapt(md.read_pair,MONTHLY=old_home)
    partial = dict(pair_result=b.pin(old_job/"RESULT.json"),pair_joint_slot=b.pin(old_job/"JOINT_SLOT.json"),
                   pair_parent_wait=b.pin(old_home/"moderator_recovered_start/WAIT.json"))
    for i,name in enumerate(md.PAIR_KEYS):
        supplied = {k:partial[k] for k in md.PAIR_KEYS[:i]}
        checks["missing_"+name] = rejected(lambda:read_pair_old_root(supplied,lock,[],None),
                                           "ACTUAL_PREDECESSOR_POINTER_MISSING: "+name)
    for role in ("daily","month"):
        wait = actual["waits"][role]
        business = actual["business"][role]
        assert md.native_pair_branch(role,old_contract[role],wait,business,lock,old_job)
        checks["missing_"+role+"_native_exit"] = rejected(
            lambda:md.native_pair_branch(role,old_contract[role],wait,
                                         business | {"exits":business["exits"][:1]},lock,old_job),
            "PAIR_BRANCH_TWO_NATIVE_EXITS_REQUIRED: "+role)
        checks["wrong_"+role+"_inherited_inode"] = rejected(
            lambda:md.native_pair_branch(role,old_contract[role],wait,business,
                                         lock | {"inode":lock["inode"]+1},old_job),
            "PAIR_NATIVE_PHASE_WRONG_INHERITED_INODE: "+role)
    for action,expected in (("run","COORDINATOR_SLOT_MISSING"),("preflight",None),("review","ACTUAL_NATIVE_TERMINAL_PENDING")):
        process = subprocess.run([sys.executable,"-B",str(script),"--guarded-entry",action],
                                 text=True,capture_output=True)
        assert not process.stderr,(action,process.stderr)
        report = json.loads(process.stdout)
        if expected:
            assert process.returncode == 75 and report["error"] == expected
        else:
            assert process.returncode == 0 and report["target_keys"] == 16042
        checks["actual_entry_"+action] = dict(exit=process.returncode,response=report)
    actual_boundary = continuation_boundary(directory/"continuation_boundary")
    assert not b.SLOT.exists() and not b.OWNER.exists() and not b.NATIVE.exists()
    return b.publish(directory/"TEST_RECEIPT.json",dict(status="PASS_ACTUAL_ENTRY_ISOLATED_REFUSALS",
        at=b.prior.now(),contract=b.sealed_contract(),cases=checks,original_continuation=actual_boundary,
        preflight_pair_shape_fixture=b.pin(old_job/"RESULT.json"),shared_lock_open_attempts=0,
        actual_native_factor_children=0,formal_writes=0,live_lock_observation=live))


if __name__ == "__main__":
    if sys.argv[1] == "--guarded-entry":
        sys.addaudithook(b.preflight.prevent_effects)
        sys.argv = [str(b.ENTRY),sys.argv[2]]
        raise SystemExit(b.main())
    print(json.dumps(prove(Path(sys.argv[1]).resolve()),ensure_ascii=False))
