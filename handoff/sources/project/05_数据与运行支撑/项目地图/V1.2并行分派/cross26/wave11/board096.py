"""Stage or run exactly 096/104 with the prior six owner receipts preserved."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import shutil
import sys

import readiness096 as ready

base,prior,old = ready.base,ready.prior,ready.previous
pin,doc,need,publish,adapt = ready.pin,ready.doc,ready.need,old.publish,old.adapt
HERE = ready.HERE
ENTRY = Path(__file__).resolve()
SCOPE = old.SCOPE
TASK = SCOPE + ".segment.096_104"
KEYS,SAMPLES = ready.COUNTS[0]
OFFSETS = [96,104]
OWNER = ready.owner("096_104")
NATIVE = HERE/"native"/TASK
PLAN,SLOT,CONTRACT,RESULT = (HERE/name for name in ("PREPARED_PLAN_096_104.json","COORDINATOR_SLOT.json",
    "CONTINUATION_096_104_V2.json","NATIVE_RESULT.json"))
ORDER = [ready.FISCAL_SCOPE]


def prefix():
    return ready.prefix_rows()


def validate_prefix(queue,rows):
    need(rows == prefix() and len(rows) == 6,"REQUIRE_SIX_EXACT_DURABLE_SEGMENTS")
    proofs = old.validate_prefix(queue,rows[:-1])
    j,c = rows[-1]
    need(pin(Path(j["directory"])/"COMPLETED.json") == c,"RETAINED_080_088_COMPLETION_DRIFT")
    item = doc(c)["validated_group"]
    proof = base.ORIGINAL.validated_job(queue,j,item)
    actual = doc(proof["partial_check"])
    need(proof["offsets"] == [80,88] and proof["keys"] == 16224 and proof["pairs"] == doc(pin(old.RESULT))["files"]
         and actual["states"] == {"HELD":16224} and actual["independent_samples"] == 12 and actual["differences"] == 0
         and all(pin(Path(r["path"])) == r for r in proof["pairs"]),"RETAINED_080_088_B_OR_OUTPUT_DRIFT")
    proofs.append((item,proof))
    return proofs


def job(plan_ref,owner=OWNER):
    return dict(id="096_104",directory=str(owner),plan=plan_ref,offsets=OFFSETS,expected_keys=KEYS,sample_count=SAMPLES)


def checked_result(queue,rows):
    r = adapt(base.checked_result,OWNER=OWNER,OFFSETS=OFFSETS,KEYS=KEYS,SAMPLES=SAMPLES,
              validate_prefix=validate_prefix)(queue,rows)
    return r | dict(isolated_combined_keys=111930,isolated_combined_state_samples=138)


def prepare(write=False):
    base.fresh_owner(OWNER,NATIVE)
    candidate = ready.preflight()
    earliest = candidate["candidates"][0]
    plan = base.rebind(doc(earliest["original_plan"]),OWNER)
    budget = doc(plan["request"])["caps"]
    import pair096 as pair
    pair_registration = list(pair.registered())
    need(shutil.disk_usage(OWNER.parent).free >= budget["disk_floor"]+budget["output_bytes"],"ORIGINAL_DISK_FLOOR")
    if write:
        need(not CONTRACT.exists() and not SLOT.exists(),"STAGING_ALREADY_EXISTS")
        fiscal = doc(candidate["fiscal_registration"])
        parent = candidate["fiscal_parent"]
        identity = prior.process_identity(parent)
        need(identity and candidate["fiscal_currently_on_inode"],"NEED_REAL_FISCAL_PARENT_LIVE_IDENTITY")
        rel = prior.FACTOR.parent / fiscal["launch"]["path"]
        release = pin(rel)
        need(release["sha256"] == fiscal["launch"]["sha256"] and release["bytes"] == fiscal["launch"]["bytes"]
             and doc(release)["pid"] == parent,"FISCAL_PARENT_LAUNCH_DRIFT")
        published_fiscal = doc(pair_registration[1])["fiscal"]
        need((parent,list(identity),release) == (published_fiscal["pid"],published_fiscal["identity"],published_fiscal["launch"]),
             "FISCAL_IDENTITY_DIFFERS_FROM_PUBLISHED_PAIR_QUEUE")
        plan_ref = pin(PLAN) if PLAN.exists() else publish(PLAN,plan)
        need(doc(plan_ref) == plan,"PREPARED_PLAN_CHANGED")
        from priority080 import fiscal_close
        c = dict(status="ONE_FROZEN_SEGMENT_STAGED_UNISSUED",task=TASK,owner=str(OWNER),
            prepared_plan=plan_ref,launcher=pin(ENTRY),readiness=pin(Path(ready.__file__)),native_parent=pin(Path(base.__file__)),
            fiscal_reader=pin(Path(fiscal_close.__code__.co_filename)),source_queue=candidate["queue"],
            fiscal_registration=candidate["fiscal_registration"],fiscal_stage=candidate["fiscal_staging"],
            observed_fiscal_launch=release,fiscal_entry=dict(scope=ready.FISCAL_SCOPE,pid=parent,identity=list(identity)),
            known_fiscal_order=ORDER,observed_pair=pair.PAIR,pair_registrations=pair_registration,
            pair_gate=pin(Path(pair.__file__)),
            actual_slot_orders=[ORDER,ORDER+[pair.PAIR]],
            queue_status="CURRENT_FISCAL_REAL_PAIR_PREPARED_CONTROLLER_ORDER_PENDING",
            retained_completions=[x["completion"] for x in candidate["retained"]],
            slot_path=str(SLOT),actual_slot_values={name:None for name in
                ("fiscal_terminal","pair_disposition",*pair.FIELDS,"start_at","end_at")},
            later_three_scopes_preflight_only=list(ready.NEXT[1:]),formal_credit=0)
        publish(CONTRACT,c)
    else:
        plan_ref = pin(PLAN)
        need(doc(plan_ref) == plan,"PREPARED_PLAN_CHANGED")
        sealed_contract()
    return candidate | dict(prepared_plan=plan_ref,single_run_owner=str(OWNER),slot_present=SLOT.exists(),
        published_pair=pair.PAIR,pair_read_only_refs=pair_registration,
        queue_status="CURRENT_FISCAL_REAL_PAIR_PREPARED_CONTROLLER_ORDER_PENDING")


def sealed_contract():
    ref = pin(CONTRACT)
    c = doc(ref)
    import pair096 as pair
    need(c["task"] == TASK and c["owner"] == str(OWNER) and c["launcher"] == pin(ENTRY)
         and c["prepared_plan"] == pin(PLAN) and c["known_fiscal_order"] == ORDER
         and c["pair_gate"] == pin(Path(pair.__file__)) and c["pair_registrations"] == list(pair.registered())
         and c["retained_completions"] == [r for _,r in prefix()],"CONTINUATION_SCOPE_OR_PREFIX_DRIFT")
    keys = ("readiness","native_parent","fiscal_reader","source_queue","fiscal_registration","fiscal_stage","observed_fiscal_launch")
    need(all(pin(Path(c[k]["path"])) == c[k] for k in keys),"CONTINUATION_SOURCE_DRIFT")
    return ref


def fiscal_predecessor(slot,c,live):
    from priority080 import fiscal_close, pointer
    r,d = pointer(slot,"fiscal_terminal",prior.PARALLEL)
    need(d.get("parent_wait") and Path(d["parent_wait"]["path"]).parent == Path(c["observed_fiscal_launch"]["path"]).parent,
         "FISCAL_ACTUAL_WAIT_WRONG_REGISTERED_OWNER")
    verify = adapt(fiscal_close,FISCAL=ready.FISCAL,FISCAL_SCOPE=ready.FISCAL_SCOPE,
                   OLD_LAUNCH=ready.OLD_PARENT,MONTHLY=HERE)
    lock = {k:live[k] for k in ("path","device","inode")}
    return verify(r,d,c["fiscal_entry"],lock,live["observed_open_pids"])


def authorize(expected_sha):
    need(expected_sha and SLOT.is_file(),"COORDINATOR_SLOT_MISSING")
    ref = pin(SLOT)
    need(SLOT.resolve() == SLOT and ref["sha256"] == expected_sha,"COORDINATOR_SLOT_HASH_MISMATCH")
    slot = doc(ref)
    import pair096 as pair
    actual_order = slot.get("queue_order")
    need((actual_order == ORDER and slot.get("pair_disposition") == "PAIR_AFTER_CURRENT_SEGMENT")
         or (actual_order == ORDER+[pair.PAIR] and slot.get("pair_disposition") == "PAIR_RELEASED_BEFORE_CURRENT_SEGMENT"),
         "CONTROLLER_MUST_CONFIRM_PAIR_POSITION")
    start = adapt(base.slot_header,__file__=str(ENTRY),OWNER=OWNER,TASK=TASK,QUEUE_ORDER=actual_order)(
        slot,datetime.fromisoformat(prior.now()),pin(PLAN))
    contract = sealed_contract()
    need(slot.get("continuation_contract") == contract,"EXACT_CURRENT_CONTINUATION_CONTRACT_REQUIRED")
    live = prior.lock_state()
    released = fiscal_predecessor(slot,doc(contract),live)
    if actual_order != ORDER:
        released = pair.verify(slot,live,released)
    need(released <= start,"PRIOR_RELEASE_MUST_PRECEDE_SLOT")
    return live


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("stage","preflight","run","review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            r = adapt(base.run,HERE=HERE,OWNER=OWNER,TASK=TASK,NATIVE=NATIVE,PLAN=PLAN,SLOT=SLOT,RESULT=RESULT,
                __file__=str(ENTRY),authorize=authorize,prepare=prepare,prefix=prefix,job=job,
                validate_prefix=validate_prefix,checked_result=checked_result,
                selected_supervisor=adapt(base.selected_supervisor,HERE=HERE,OWNER=OWNER,TASK=TASK))(args.slot_sha256)
        elif args.action == "review":
            r = adapt(base.review,HERE=HERE,OWNER=OWNER,PLAN=PLAN,RESULT=RESULT,
                      checked_result=checked_result,prefix=prefix)() | {
                "remaining_segments":9,"remaining_keys":143910,"remaining_state_samples":174}
        else:
            r = prepare(args.action == "stage")
    except (ValueError,OSError,KeyError,RuntimeError,AssertionError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED",error=str(error)),ensure_ascii=False))
        return 1 if OWNER.exists() and (HERE/"ATTEMPT_FAILURE.json").exists() else 75
    print(json.dumps(r,ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
