"""Exercise original continuation without a worker and replay B against retained output."""

from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys

import stage080 as b
import priority080 as priority


def refused(call,message):
    try:
        call()
    except (ValueError,OSError) as error:
        assert str(error) == message,error
        return str(error)
    raise AssertionError("expected rejection")


def only_next(root):
    root.mkdir()
    owner = root/"fixture_owner"
    b.base.claim_owner(owner,root/"native"/b.TASK)
    plan = b.base.rebind(b.doc(b.pin(b.PLAN)),owner)
    plan_ref = b.publish(owner/"PLAN.json",plan)
    b.publish(owner/"PLAN_REF.json",plan_ref)
    rows = b.prefix()
    q = b.base.queue_for(rows,b.job(plan_ref,owner),plan["request"],plan["gold"])
    before = [ref for _,proof in b.validate_prefix(q,rows) for ref in proof["pairs"]]
    ref = b.publish(root/"QUEUE.json",q)
    selection = dict(scope=b.SCOPE,scope_queue=ref,allowed_segments=[j["id"] for j in q["jobs"]])
    run = b.base.native_continuation(root,owner)

    class InterruptedBeforeNative(Exception):
        pass

    class Record:
        def phase(self,task,phase):
            self.call = dict(task=task,phase=phase,argv=self.EXACT_ARGV)
            raise InterruptedBeforeNative

    marker = Record()
    wrong = refused(lambda:run(selection | {"allowed_segments":["080_088"]},marker),
                    "ROOT_CONTIGUOUS_FACTOR_SELECTION")
    try:
        run(selection,marker)
    except InterruptedBeforeNative:
        assert (marker.call["task"],marker.call["phase"]) == (b.TASK,"compute")
        assert marker.call["argv"] == b.prior.segment_invocation(plan,plan_ref)
    else:
        raise AssertionError("original scheduler did not reach new scope")
    assert all(b.pin(Path(ref["path"])) == ref for ref in before) and len(before) == 20
    assert not (owner/"output").exists() and not (root/"native").exists()
    return dict(selection=selection["allowed_segments"],observed=marker.call,
                wrong_selection=wrong,unchanged_payloads=len(before),old_factor_calls=0,new_factor_calls=0)


def whole_year_still_blocked(root):
    frozen = deepcopy(b.doc(b.pin(b.metadata.QUEUE)))
    frozen["jobs"][:5] = [job for job,_ in b.prefix()]
    candidate = Path(frozen["jobs"][5]["directory"])/"COMPLETED.json"
    assert not candidate.exists()
    queue = b.publish(root/"WHOLE_YEAR_INPUT.json",frozen)
    destination = root/"forbidden_until_complete"
    try:
        b.base.ORIGINAL.full_collect_plan(queue,destination)
    except FileNotFoundError as error:
        assert Path(error.filename) == candidate
    else:
        raise AssertionError("original whole-year collector did not stop at missing 080/088")
    assert not destination.exists()
    return dict(status="ORIGINAL_WHOLE_YEAR_REFUSED_INCOMPLETE_OFFSETS",missing_actual=candidate.as_posix(),
                collection_created=False,formal_credit=0)


def replay_older_B(root, allowed_child):
    root.mkdir()
    result = b.doc(b.pin(b.previous.RESULT))
    item = b.doc(result["completion"])["validated_group"]
    plan = b.doc(item["validation_plan"])
    before = deepcopy(plan)
    invocation = plan["validation_invocation"]
    wrapper,target = root/"PLAN_REF.json",root/"output"
    paths = [str(wrapper),str(target)]
    invocation["plan_ref_file"],invocation["target"] = paths
    for key in ("expected_validation_argv","expected_runtime_argv"):
        invocation[key][-2:] = paths
    assert plan | {"validation_invocation":before["validation_invocation"]} == before
    ref = b.publish(root/"PLAN.json",plan)
    b.publish(wrapper,ref)
    argv = b.prior.program_contract(plan,ref)
    allowed_child[:] = argv
    trial = subprocess.run(argv,capture_output=True,text=True,check=False,timeout=30)
    allowed_child.clear()
    (root/"native.stdout").write_text(trial.stdout,encoding="utf-8")
    (root/"native.stderr").write_text(trial.stderr,encoding="utf-8")
    assert trial.returncode == 0 and not trial.stderr, (trial.returncode,trial.stderr)
    audit = b.doc(b.pin(target/"PAIR_VALIDATION.json"))
    states = b.doc(audit["partial_check"])
    assert audit["offsets"] == [64,72] and audit["pairs"] == result["files"]
    assert audit["launch"] == before["launch"] and audit["exit"] == before["exit"]
    assert (states["full_keys"],states["independent_samples"],states["differences"]) == (16042,17,0)
    assert states["states"] == {"HELD":16042} and not states["complete"]
    return dict(status="ORIGINAL_B_REPLAY_PASSED_EXISTING_064_072_ONLY",actual_exit=trial.returncode,argv=argv,
                report=b.pin(target/"PAIR_VALIDATION.json"),partial=states,new_080_088_result=False,
                original_computation_launch_and_wait_preserved=True)


def run(directory):
    assert directory.parent == b.HERE and not directory.exists()
    directory.mkdir()
    script = Path(__file__).resolve()
    allowed_child = []

    def guard(event,args):
        if event == "open" and isinstance(args[0],(str,bytes)):
            path = Path(os.path.abspath(os.fsdecode(args[0])))
            if path.is_relative_to(directory) and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
                return
        if event == "subprocess.Popen" and (
            args[1][2:4] == [str(script),"--guarded-entry"] or args[1] == allowed_child
        ):
            return
        b.metadata.prevent_effects(event,args)

    sys.addaudithook(guard)
    live = b.prior.lock_state()
    refusals = dict(
        missing_fiscal=refused(lambda:priority.verify({},live),"ACTUAL_PREDECESSOR_POINTER_MISSING: fiscal_terminal"),
        missing_pair=refused(lambda:priority.verify({"fiscal_terminal":b.pin(b.FISCAL/"STAGING.json")},live),
                             "ACTUAL_PREDECESSOR_POINTER_MISSING: pair_result"))
    for mode,wanted in (("run","COORDINATOR_SLOT_MISSING"),("review","ACTUAL_NATIVE_TERMINAL_PENDING"),("preflight",None)):
        r = subprocess.run([sys.executable,"-B",str(script),"--guarded-entry",mode],capture_output=True,text=True)
        obj = json.loads(r.stdout)
        assert not r.stderr
        if wanted:
            assert r.returncode == 75 and obj["error"] == wanted
        else:
            assert r.returncode == 0 and (obj["next_keys"],obj["next_fixed_states"]) == (16224,12)
        refusals[mode] = {"exit":r.returncode,"result":obj if wanted else obj["status"]}
    evidence = dict(status="ORIGINAL_SCHEDULER_BOUNDARY_AND_B_REPLAY_PASSED_ISOLATED",
                    original_b=replay_older_B(directory/"retained_064_072_B",allowed_child),
                    dispatch=only_next(directory/"next_boundary"),
                    whole_year=whole_year_still_blocked(directory),refusals=refusals,
                    contract=b.sealed_contract(),production_lock_actual_open_attempts=0,
                    new_factor_calls=0,formal_writes=0,real_slot_present=False)
    assert not b.SLOT.exists() and not b.OWNER.exists() and not b.NATIVE.exists()
    return b.publish(directory/"ISOLATED_TEST_RESULT.json",evidence)


if __name__ == "__main__":
    if sys.argv[1] == "--guarded-entry":
        sys.addaudithook(b.metadata.prevent_effects)
        sys.argv = [str(b.ENTRY),sys.argv[2]]
        raise SystemExit(b.main())
    print(json.dumps(run(Path(sys.argv[1]).resolve()),ensure_ascii=False))
