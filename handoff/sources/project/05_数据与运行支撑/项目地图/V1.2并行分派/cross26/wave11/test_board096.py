"""Read-only native checks and isolated continuation and recovery evidence."""

from copy import deepcopy
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys

import board096 as b
import pair096 as pair


def rejected(call,reason):
    try:
        call()
    except (ValueError,OSError) as error:
        assert str(error) == reason,error
        return str(error)
    raise AssertionError(f"expected refusal: {reason}")


def scheduler_and_recovery(root):
    owner = root/"fixture_owner"
    native = root/"native"/b.TASK
    b.base.claim_owner(owner,native)
    plan = b.base.rebind(b.doc(b.pin(b.PLAN)),owner)
    p = b.publish(owner/"PLAN.json",plan)
    b.publish(owner/"PLAN_REF.json",p)
    rows = b.prefix()
    queue = b.base.queue_for(rows,b.job(p,owner),plan["request"],plan["gold"])
    proofs = b.validate_prefix(queue,rows)
    files = [ref for _,p2 in proofs for ref in p2["pairs"]]
    qref = b.publish(root/"QUEUE.json",queue)
    order = [j["id"] for j in queue["jobs"]]
    selection = dict(scope=b.SCOPE,scope_queue=qref,allowed_segments=order)
    run = b.base.native_continuation(root,owner)

    class StopBeforeNative(Exception):
        pass

    class Phase:
        def phase(self,task,kind):
            self.boundary = dict(task=task,phase=kind,argv=self.EXACT_ARGV)
            raise StopBeforeNative

    boundary = Phase()
    wrong = rejected(lambda:run(selection | {"allowed_segments":["112_120"]},boundary),
                     "ROOT_CONTIGUOUS_FACTOR_SELECTION")
    try:
        run(selection,boundary)
    except StopBeforeNative:
        x = boundary.boundary
        assert (x["task"],x["phase"]) == (b.TASK,"compute")
        assert x["argv"] == b.prior.segment_invocation(plan,p)
    else:
        raise AssertionError("original scheduler did not reach the requested next segment")
    assert len(files) == 24 and all(b.pin(Path(ref["path"])) == ref for ref in files)
    interrupted = rejected(lambda:b.base.claim_owner(owner,native),"OWNER_ALREADY_CLAIMED_OR_PARTIAL_REVIEW_REQUIRED")
    assert not (owner/"output").exists() and not (owner/"COMPLETED.json").exists() and not native.exists()
    frozen = deepcopy(b.doc(b.pin(b.ready.metadata.QUEUE)))
    frozen["jobs"][:6] = [j for j,_ in rows]
    fullref = b.publish(root/"WHOLE_YEAR_CANDIDATE.json",frozen)
    gap = Path(frozen["jobs"][6]["directory"])/"COMPLETED.json"
    dest = root/"full_year_incomplete"
    try:
        b.base.ORIGINAL.full_collect_plan(fullref,dest)
    except FileNotFoundError as exc:
        assert Path(exc.filename) == gap
    else:
        raise AssertionError("whole-year collector accepted six of sixteen segments")
    assert not dest.exists()
    return dict(ordered_jobs=order,exact_original_dispatch=boundary.boundary,no_recomputed_groups=6,
        unchanged_files=24,wrong_order_refusal=wrong,interrupted_owner_refusal=interrupted,
        full_year_refusal_at=str(gap),full_year_collection_created=False)


def replay_080_B(root,allow):
    root.mkdir()
    result = b.doc(b.pin(b.old.RESULT))
    item = b.doc(result["completion"])["validated_group"]
    plan = b.doc(item["validation_plan"])
    original = deepcopy(plan)
    inv = plan["validation_invocation"]
    wrapper,target = root/"PLAN_REF.json",root/"output"
    args = [str(wrapper),str(target)]
    inv["plan_ref_file"],inv["target"] = args
    for label in ("expected_validation_argv","expected_runtime_argv"):
        inv[label][-2:] = args
    assert plan | {"validation_invocation":original["validation_invocation"]} == original
    ref = b.publish(root/"PLAN.json",plan)
    b.publish(wrapper,ref)
    argv = b.prior.program_contract(plan,ref)
    allow[:] = argv
    actual = subprocess.run(argv,capture_output=True,text=True,check=False,timeout=35)
    allow.clear()
    (root/"native.stdout").write_text(actual.stdout,encoding="utf-8")
    (root/"native.stderr").write_text(actual.stderr,encoding="utf-8")
    assert actual.returncode == 0 and not actual.stderr,(actual.returncode,actual.stderr)
    ref = b.pin(target/"PAIR_VALIDATION.json")
    proof = b.doc(ref)
    check = b.doc(proof["partial_check"])
    assert proof["offsets"] == [80,88] and proof["pairs"] == result["files"]
    assert proof["launch"] == original["launch"] and proof["exit"] == original["exit"]
    assert (check["full_keys"],check["independent_samples"],check["differences"],check["complete"]) == (16224,12,0,False)
    return dict(argv=argv,actual_exit=actual.returncode,existing_segment="080_088",receipt=ref,counts=check,
                actual_096_producer_called=False)


def run(root):
    assert root.parent == b.HERE and not root.exists()
    root.mkdir()
    script = Path(__file__).resolve()
    allowed_B = []

    def guard(event,args):
        if event == "open" and isinstance(args[0],(str,bytes)):
            path = Path(os.path.abspath(os.fsdecode(args[0])))
            if path.is_relative_to(root) and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
                return
        if event == "subprocess.Popen" and (args[1][2:4]==[str(script),"--guarded-entry"] or args[1]==allowed_B):
            return
        b.ready.metadata.prevent_effects(event,args)

    sys.addaudithook(guard)
    c = b.doc(b.sealed_contract())
    live = b.prior.lock_state()
    assert c["observed_pair"] == pair.PAIR and c["actual_slot_orders"] == [b.ORDER,b.ORDER+[pair.PAIR]]
    assert c["fiscal_entry"]["identity"] == b.doc(pair.registered()[1])["fiscal"]["identity"]
    def verify_pair(slot):
        return pair.verify(slot,live,datetime.fromisoformat(b.prior.now()))
    no_pair = rejected(lambda:verify_pair({}),"ACTUAL_PREDECESSOR_POINTER_MISSING: pair_result")
    prior_result = b.prior.PARALLEL/"monthly/wave27/controller_runs/moderator_after_fiscal201810_11/RESULT.json"
    wrong_pair = rejected(lambda:verify_pair({"pair_result":b.pin(prior_result)}),
                          "ACTUAL_PREDECESSOR_PATH_MISMATCH: pair_result")
    no_fiscal = rejected(lambda:b.fiscal_predecessor({},c,live),"ACTUAL_PREDECESSOR_POINTER_MISSING: fiscal_terminal")
    staged_only = rejected(lambda:b.fiscal_predecessor({"fiscal_terminal":b.pin(b.ready.FISCAL/"STAGING.json")},c,live),
                           "FISCAL_ACTUAL_WAIT_WRONG_REGISTERED_OWNER")
    cases = {}
    for action,reason in (
            ("run","COORDINATOR_SLOT_MISSING"),("preflight",None),("review","ACTUAL_NATIVE_TERMINAL_PENDING")):
        child = subprocess.run([sys.executable,"-B",str(script),"--guarded-entry",action],capture_output=True,text=True)
        info = json.loads(child.stdout)
        assert not child.stderr
        if reason is None:
            assert child.returncode == 0 and len(info["candidates"]) == 4 and info["retained_keys"] == 95706
        else:
            assert child.returncode == 75 and info["error"] == reason
        cases[action] = dict(exit=child.returncode,response=info.get("error") or info["status"])
    scope = scheduler_and_recovery(root)
    older = replay_080_B(root/"retained_080_088_B",allowed_B)
    assert not b.SLOT.exists() and not b.OWNER.exists() and not b.NATIVE.exists()
    return b.publish(root/"ISOLATED_RESULT.json",dict(status="CONTINUATION_RECOVERY_AND_ORIGINAL_B_READBACK_PASSED",
        at=b.prior.now(),contract=b.sealed_contract(),subprocess_cases=cases,missing_fiscal_refusal=no_fiscal,
        staged_fiscal_refusal=staged_only,missing_pair_refusal=no_pair,wrong_pair_refusal=wrong_pair,
        continuation_and_recovery=scope,replayed_older_B=older,
        shared_production_lock_opens=0,real_new_calculation_processes=0,formal_writes=0))


if __name__ == "__main__":
    if sys.argv[1] == "--guarded-entry":
        sys.addaudithook(b.ready.metadata.prevent_effects)
        sys.argv=[str(b.ENTRY),sys.argv[2]]
        raise SystemExit(b.main())
    print(json.dumps(run(Path(sys.argv[1]).resolve()),ensure_ascii=False))
