"""Run the one frozen 064/072 segment after real fiscal and pair release."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import shutil
import sys
from types import FunctionType

import preflight064 as preflight
import predecessors064 as predecessors

base,prior = preflight.previous,preflight.prior
pin,doc,need,publish = base.pin,base.doc,base.need,base.publish
HERE,OWNER,TASK = preflight.HERE,preflight.OWNER,preflight.TASK
ENTRY = Path(__file__).resolve()
NATIVE = HERE / "native" / TASK
SLOT = HERE / "COORDINATOR_SLOT.json"
PLAN = HERE / "PREPARED_PLAN_064_072.json"
CONTRACT = HERE / "CONTINUATION_064_072_V2.json"
RESULT = HERE / "NATIVE_RESULT.json"
SOURCE = HERE / "PREFLIGHT_064_072.json"
OFFSETS = [64,72]
KEYS,SAMPLES = preflight.EXPECTED
SCOPE = base.SCOPE
ORDER = predecessors.ORDER


def adapt(function, **bindings):
    return FunctionType(function.__code__,function.__globals__ | bindings,
                        function.__name__,function.__defaults__,function.__closure__)


def retained_from(report):
    return [(row["job"],row["completion"]) for row in report["retained_jobs_no_recompute"]]


def prefix():
    return retained_from(doc(pin(SOURCE))["first"])


def validate_prefix(queue, rows):
    expectations = doc(pin(SOURCE))["first"]["retained_jobs_no_recompute"]
    need(rows == prefix() and len(rows) == 4,"REQUIRE_EXACT_FOUR_DURABLE_SEGMENTS")
    result = []
    for (job,completion),expected in zip(rows,expectations,strict=True):
        need(pin(Path(job["directory"])/"COMPLETED.json") == completion,"RETAINED_COMPLETION_DRIFT")
        item = doc(completion)["validated_group"]
        proof = base.ORIGINAL.validated_job(queue,job,item)
        check = doc(proof["partial_check"])
        need(item["proof"] == expected["B"] and proof["pairs"] == expected["payload"]
             and all(pin(Path(ref["path"])) == ref for ref in proof["pairs"])
             and check["states"] == {"HELD":job["expected_keys"]} and check["differences"] == 0
             and check["independent_samples"] == job["sample_count"],"RETAINED_PAYLOAD_OR_B_DRIFT")
        result.append((item,proof))
    need([i for job,_ in rows for i in job["offsets"]] == list(range(0,64,8))
         and sum(job["expected_keys"] for job,_ in rows) == 63440
         and sum(job["sample_count"] for job,_ in rows) == 89,"RETAINED_SCOPE_GAP_OR_OVERLAP")
    return result


def job(plan_ref, owner=OWNER):
    return dict(id="064_072",directory=str(owner),plan=plan_ref,offsets=OFFSETS,expected_keys=KEYS,sample_count=SAMPLES)


def checked_result(queue, rows):
    proof = adapt(base.checked_result,OWNER=OWNER,OFFSETS=OFFSETS,KEYS=KEYS,SAMPLES=SAMPLES,
                  validate_prefix=validate_prefix)(queue,rows)
    proof.update(isolated_combined_keys=63440+KEYS,isolated_combined_state_samples=89+SAMPLES)
    return proof


def source_plan(live):
    saved = doc(pin(SOURCE))["first"]
    for key in ("frozen_queue","frozen_plan","adopted_source","source_pins","target_dates","target_offsets",
                "retained_jobs_no_recompute","fixed_reference","actual_048_056_terminal","independent_048_056_acceptance"):
        need(live[key] == saved[key],"SEALED_PREFLIGHT_DRIFT: "+key)
    plan = base.rebind(doc(saved["frozen_plan"]),OWNER)
    invocation = plan["execution_invocation"]
    from receipts import expected_runtime
    expected_runtime(invocation["expected_segment_argv"],invocation)
    return plan


def prepare(write=False):
    base.fresh_owner(OWNER,NATIVE)
    live = preflight.preflight()
    plan = source_plan(live)
    caps = live["resource_caps"]
    need(shutil.disk_usage(OWNER.parent).free >= caps["disk_floor"]+caps["output_bytes"],"FROZEN_DISK_FLOOR")
    if write:
        need(not CONTRACT.exists() and not SLOT.exists(),"CONTINUATION_ALREADY_STAGED")
        plan_ref = pin(PLAN) if PLAN.exists() else publish(PLAN,plan)
        need(doc(plan_ref) == plan,"SEALED_PRODUCTION_PLAN_DRIFT")
        joint_control = pin(predecessors.joint.CONTRACT)
        joint_release = pin(predecessors.joint.RELEASE)
        joint_version = doc(joint_release)
        need(joint_version["schema"] == "MONTH61_43_2015_JOINT_PARENT_V2"
             and joint_version["files"]["contract"] == joint_control
             and doc(joint_control)["pair"] == predecessors.PAIR,"EXACT_CURRENT_JOINT_RELEASE_REQUIRED")
        contract = dict(status="CONTRACT_STAGED_NO_AUTHORITY",task=TASK,output_owner=str(OWNER),
            launcher=pin(ENTRY),prepared_plan=plan_ref,preflight=pin(SOURCE),
            queue_order=ORDER,predecessor_validator=pin(Path(predecessors.__file__)),
            original_fiscal_and_pair_validator=pin(Path(predecessors.original.__file__)),
            registered_fiscal_launch=pin(predecessors.MONTHLY/"FISCAL_LIVE_IDENTITY.json"),
            registered_fiscal_stage=pin(preflight.FISCAL/"STAGING.json"),
            registered_joint_month=pin(predecessors.MONTHLY/"MONTH_CONTROL.json"),
            registered_joint_day=pin(predecessors.DAY_HOME/"PAIR_DAILY_BINDING.json"),
            registered_joint_contract=joint_control,registered_joint_release=joint_release,
            registered_joint_binding=pin(Path(predecessors.joint.__file__)),
            registered_joint_launcher=pin(predecessors.MONTHLY/"coordinator.py"),
            base_native_controller=pin(Path(base.__file__)),base_readonly_preflight=pin(Path(preflight.__file__)),
            original_segment_scheduler=pin(Path(base.ORIGINAL.__file__)),
            retained=[dict(job=j,completion=c) for j,c in prefix()],
            real_slot_path=str(SLOT),issuer_chat=prior.COORDINATOR,
            slot_decision="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
            unfilled_real_fields={name:None for name in ("start_at","end_at",*predecessors.FISCAL_KEYS,*predecessors.PAIR_KEYS)},
            formal_credit=0)
        publish(CONTRACT,contract)
    else:
        plan_ref = pin(PLAN)
        need(doc(plan_ref) == plan,"SEALED_PRODUCTION_PLAN_DRIFT")
        sealed_contract()
    return dict(status="READ_ONLY_CONTINUATION_READY_FOR_QUEUE_REVIEW",task=TASK,prepared_plan=plan_ref,
                owner=str(OWNER),queue_order=ORDER,live_lock=live["queue_observation"]["shared_lock"],
                slot_present=SLOT.exists(),target_keys=KEYS,fixed_state_samples=SAMPLES,
                retained_keys=63440,retained_state_samples=89,shared_lock_opened=False)


def sealed_contract():
    ref = pin(CONTRACT)
    c = doc(ref)
    need(c["launcher"] == pin(ENTRY) and c["prepared_plan"] == pin(PLAN)
         and c["task"] == TASK and c["queue_order"] == ORDER and c["output_owner"] == str(OWNER),
         "SEALED_CONTINUATION_SCOPE_DRIFT")
    for name in ("preflight","predecessor_validator","original_fiscal_and_pair_validator","base_native_controller",
                 "base_readonly_preflight","original_segment_scheduler","registered_fiscal_launch",
                 "registered_fiscal_stage","registered_joint_month","registered_joint_day",
                 "registered_joint_contract","registered_joint_release","registered_joint_binding","registered_joint_launcher"):
        source = c[name]
        need(pin(Path(source["path"])) == source,"CONTINUATION_RELEASE_MEMBER_DRIFT: "+name)
    return ref


def authorize(expected_sha):
    need(expected_sha and SLOT.is_file(),"COORDINATOR_SLOT_MISSING")
    ref = pin(SLOT)
    need(SLOT.resolve() == SLOT and ref["sha256"] == expected_sha,"COORDINATOR_SLOT_HASH_MISMATCH")
    slot = doc(ref)
    header = adapt(base.slot_header,__file__=str(ENTRY),OWNER=OWNER,TASK=TASK,QUEUE_ORDER=ORDER)
    start = header(slot,datetime.fromisoformat(prior.now()),pin(PLAN))
    need(slot.get("continuation_contract") == sealed_contract(),"EXACT_CONTINUATION_CONTRACT_REQUIRED")
    live = prior.lock_state()
    need(predecessors.verify(slot,live) <= start,"PAIR_RELEASE_MUST_PRECEDE_CROSS26_SLOT")
    return live


def runner(expected_sha):
    original = adapt(base.run,HERE=HERE,OWNER=OWNER,TASK=TASK,NATIVE=NATIVE,PLAN=PLAN,SLOT=SLOT,
        RESULT=RESULT,__file__=str(ENTRY),authorize=authorize,prepare=prepare,prefix=prefix,job=job,
        validate_prefix=validate_prefix,checked_result=checked_result,
        selected_supervisor=adapt(base.selected_supervisor,HERE=HERE,OWNER=OWNER,TASK=TASK))
    return original(expected_sha)


def review():
    original = adapt(base.review,HERE=HERE,OWNER=OWNER,PLAN=PLAN,RESULT=RESULT,
                     checked_result=checked_result,prefix=prefix)
    data = original()
    return data | dict(remaining_segments=11,remaining_keys=176358,remaining_state_samples=206)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("stage","preflight","run","review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = runner(args.slot_sha256)
        elif args.action == "review":
            result = review()
        else:
            result = prepare(args.action == "stage")
    except (ValueError,OSError,KeyError,RuntimeError,AssertionError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED",error=str(error)),ensure_ascii=False))
        return 1 if OWNER.exists() and (HERE/"ATTEMPT_FAILURE.json").exists() else 75
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
