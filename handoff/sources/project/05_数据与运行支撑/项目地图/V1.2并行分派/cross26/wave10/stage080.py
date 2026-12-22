"""Read back five accepted segments and stage one original Cross26 continuation."""

import argparse
from datetime import datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"wave9"))
import board064 as previous

base,prior,metadata = previous.base,previous.prior,previous.preflight
pin,doc,need,publish,adapt = base.pin,base.doc,base.need,base.publish,previous.adapt
SCOPE = previous.SCOPE
TASK = SCOPE + ".segment.080_088"
OFFSETS = [80,88]
KEYS,SAMPLES = 16224,12
OWNER = prior.FACTOR/"V1.2全量验收/cross26_wave10_2016_00_offsets080_088_run_001"
NATIVE = HERE/"native"/TASK
ENTRY = Path(__file__).resolve()
SLOT,PLAN,CONTRACT,RESULT = (HERE/name for name in ("COORDINATOR_SLOT.json","PREPARED_PLAN_080_088.json",
    "CONTINUATION_080_088.json","NATIVE_RESULT.json"))
OLD_LAUNCH = previous.HERE/"moderator_064_072_launch"
FISCAL = prior.PARALLEL/"fiscal/wave16"
MONTHLY = prior.PARALLEL/"monthly/wave27"
DAILY = prior.PARALLEL/"daily6/wave16"
FISCAL_SCOPE = "fiscal162.201810.201811"
PAIR = ["other39-daily6.58.2023","month61.33.2016"]
ORDER = [FISCAL_SCOPE,PAIR]


def prefix():
    result = doc(pin(previous.RESULT))
    queue = doc(result["queue"])
    return previous.prefix() + [(queue["jobs"][-1],result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix() and len(rows) == 5,"REQUIRE_FIVE_EXACT_DURABLE_SEGMENTS")
    accepted = previous.validate_prefix(queue,rows[:-1])
    job,complete = rows[-1]
    need(job["id"] == "064_072" and job["offsets"] == [64,72]
         and pin(Path(job["directory"])/"COMPLETED.json") == complete,"FIFTH_DURABLE_SEGMENT_DRIFT")
    item = doc(complete)["validated_group"]
    proof = base.ORIGINAL.validated_job(queue,job,item)
    check = doc(proof["partial_check"])
    result = doc(pin(previous.RESULT))
    need(check["states"] == {"HELD":16042} and check["independent_samples"] == 17 and check["differences"] == 0
         and proof["pairs"] == result["files"] and result["comparison"] == proof["partial_check"]
         and all(pin(Path(ref["path"])) == ref for ref in proof["pairs"]),"FIFTH_RETAINED_B_OR_PAYLOAD_CHANGED")
    accepted.append((item,proof))
    need([offset for _,p in accepted for offset in p["offsets"]] == list(range(0,80,8))
         and sum(p["keys"] for _,p in accepted) == 79482
         and sum(j["sample_count"] for j,_ in rows) == 106,"FIVE_RETAINED_SEGMENTS_OVERLAP_OR_COUNT_CHANGED")
    return accepted


def exact_064_terminal(live):
    result_ref = pin(previous.RESULT)
    result = doc(result_ref)
    outer = pin(OLD_LAUNCH/"WAIT.json")
    wait = doc(outer)
    launch = pin(OLD_LAUNCH/"LAUNCH.json")
    acquired = doc(result["acquisition"])
    leaving = doc(result["leaving"])
    review_ref = pin(previous.HERE/"MODERATOR_TERMINAL_REVIEW.stdout")
    review = doc(review_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0 and wait["result"] == result_ref
         and wait["launch"] == launch and doc(launch)["slot"] == acquired["slot"]
         and result["task"] == previous.TASK and result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and wait["pid"] == acquired["pid"] == leaving["pid"]
         and leaving["acquisition"] == result["acquisition"]
         and not result["lock_after"]["observed_open_pids"] and result["lock_after"]["path"] == live["path"]
         and all(acquired[k] == leaving[k] == live[k] == result["lock_after"][k] for k in ("device","inode"))
         and prior.process_identity(acquired["pid"]) != tuple(acquired["identity"])
         and acquired["pid"] not in live["observed_open_pids"],"064_072_ACTUAL_PARENT_OR_RELEASE_CHANGED")
    for stream in ("stdout","stderr"):
        need(pin(OLD_LAUNCH/f"native.{stream}") == wait[stream],"064_072_PARENT_STREAM_DRIFT")
    prior.verify_completion(dict(completion_evidence=result_ref,native_terminals=result["native_terminals"]))
    need(review["original_result"] == result_ref and review["status"] == "ISOLATED_NATIVE_SEGMENT_ADOPTION_CANDIDATE"
         and review["isolated_combined_keys"] == 79482 and review["isolated_combined_state_samples"] == 106,
         "064_072_COORDINATOR_READBACK_CHANGED")
    return dict(result=result_ref,actual_parent_wait=outer,native_exit=result["native_terminals"],
                moderator_terminal_review=review_ref,leaving=result["leaving"],parent_pid=wait["pid"])


def dates_and_keys(plan,request,gold):
    dates = plan["selected_endpoint_dates"]
    refs = request["input"]
    sources = [row["source_id"] for row in request["sources"]]
    need(len(set(sources)) == 26,"EXACT_26_FROZEN_SOURCES")
    with metadata.open_mask(refs["output_mask"]) as output:
        axis = output["native"]
        target = axis % 64 == 0
        qualified = {day:axis[target & (states == 1)].tolist() for day,states in
                     zip(output["observations"].tolist(),output["state"],strict=True)}
    original = [day for day,axis in qualified.items() if axis]
    need(original[plan["offsets"][0]:plan["offsets"][-1]+8] == dates,"EXACT_FROZEN_DATES")
    expected = {(day,int(n),factor,"raw") for day in dates for n in qualified[day] for factor in sources}
    fixed = {tuple(x["key"]):(x["state"],x["raw"],x["exact"]) for x in gold["values"] if x["key"][0] in dates}
    need(set(fixed) == set(map(tuple,plan["prespecified_sample_keys"])) and set(fixed) <= expected
         and all(row == ("HELD",None,None) for row in fixed.values()),"EXACT_FROZEN_HELD_SAMPLES")
    return expected,fixed


def independent_064(rows,request,gold):
    plan = doc(rows[-1][0]["plan"])
    expected,fixed = dates_and_keys(plan,request,gold)
    result = doc(pin(previous.RESULT))
    found,samples,digest = set(),{},sha256()
    for ref in result["files"]:
        path = Path(ref["path"])
        if not path.name.startswith("part"):
            continue
        with gzip.open(path,"rt",encoding="utf-8") as source:
            for line in source:
                row = json.loads(line)
                key = (row["period"],row["native"],row["source_id"],row["component"])
                need(key in expected and key not in found and (row["state"],row["raw"],row["exact"]) == ("HELD",None,None),
                     "064_072_INDEPENDENT_KEY_OR_STATE_DIFFERENCE")
                found.add(key)
                if key in fixed:
                    samples[key] = (row["state"],row["raw"],row["exact"])
                digest.update(json.dumps(key,ensure_ascii=False,separators=(",",":")).encode()+b"\n")
    ready = doc(pin(previous.OWNER/"output/SEGMENT_READY.json"))
    need(found == expected and samples == fixed and (len(found),len(samples)) == (16042,17)
         and ready["key_sha256"] == digest.hexdigest(),"064_072_INDEPENDENT_GRID_OR_SAMPLE_DIFFERENCE")
    return dict(keys=len(found),fixed_state_samples=len(samples),differences=0,key_sha256=digest.hexdigest())


def reference_condition(plan,request):
    refs = request["input"]
    proofs = {r["period"]:r for r in doc(refs["node_proofs"])["nodes"]}
    calendar = {r["period_id"]:r for r in doc(refs["calendar"])["calendar"]}
    blocked = {}
    with metadata.open_mask(refs["reference_mask"]) as masks:
        dates = masks["dates"].tolist()
        for day in plan["selected_endpoint_dates"]:
            states = masks["state"][dates.index(day)]
            proof = proofs[day]
            blocked[day] = int(np.count_nonzero(states == 2))
            need(len(states) == 21052 and blocked[day] > 0 and proof["complete"]
                 and proof["asof_at"] == calendar[day]["close_at"]
                 and datetime.fromisoformat(proof["known_at"]) <= datetime.fromisoformat(proof["asof_at"]),
                 "NEXT_REFERENCE_ASOF_OR_UNKNOWN_STATUS_CHANGED")
    return dict(unknown_by_date=blocked,unknown_range=[min(blocked.values()),max(blocked.values())],
                strict_complete_dates=0,actual_market_or_project_clock_established=False)


def preflight():
    base.fresh_owner(OWNER,NATIVE)
    live = prior.lock_state()
    closure = exact_064_terminal(live)
    qref = pin(metadata.QUEUE)
    frozen = doc(qref)
    rows = prefix()
    for (actual,_),job_spec in zip(rows,frozen["jobs"][:len(rows)],strict=True):
        need(all(actual[k] == job_spec[k] for k in ("id","offsets","expected_keys","sample_count")),
             "ACTUAL_RETAINED_SELECTION_DRIFT")
    next_job = frozen["jobs"][len(rows)]
    need((next_job["id"],next_job["offsets"],next_job["expected_keys"],next_job["sample_count"])
         == ("080_088",OFFSETS,KEYS,SAMPLES),"FROZEN_NEXT_JOB_CHANGED")
    original_plan = doc(next_job["plan"])
    adopted_ref = pin(metadata.ROOT_QUEUE/"sources/2016/INPUT_SOURCE_BINDING.json")
    adopted = doc(adopted_ref)
    need(adopted == prior.binding.adoption("2016")
         and original_plan["source_pins"] == doc(pin(previous.PLAN))["source_pins"]
         and len(original_plan["source_pins"]) == 204 and original_plan["request"] == adopted["request"]
         and original_plan["gold"] == adopted["gold"] and original_plan["shared_manifest"] == adopted["capsule"],
         "NEXT_2016_READSET_NOT_ADOPTED")
    request,gold,capsule = prior.context(original_plan)
    need(capsule["actual_available_at"] is capsule["actual_published_at"] is None,"ACTUAL_SOURCE_CLOCK_CHANGED")
    ready_keys,ready_samples = dates_and_keys(original_plan,request,gold)
    need((len(ready_keys),len(ready_samples)) == (KEYS,SAMPLES),"NEXT_FROZEN_SCOPE_COUNT_CHANGED")
    prior.segment_invocation(original_plan,next_job["plan"])
    need(not Path(original_plan["execution_invocation"]["target"]).exists() and OWNER.resolve() == OWNER,
         "NEXT_ARCHIVE_OR_PROPOSED_OWNER_ALREADY_USED")
    plan = base.rebind(original_plan,OWNER)
    from receipts import expected_runtime
    invocation = plan["execution_invocation"]
    expected_runtime(invocation["expected_segment_argv"],invocation)
    q = base.queue_for(rows,job(None),plan["request"],plan["gold"])
    proofs = validate_prefix(q,rows)
    files = [ref for _,p in proofs for ref in p["pairs"]]
    need(len(files) == len({f["path"] for f in files}) == 20,"FIVE_DURABLE_SEGMENTS_PAYLOAD_LEDGER_GAP")
    registration = pin(FISCAL/"CROSS26_ATTEMPT.json")
    upcoming = doc(registration)
    need(upcoming["scope"] == previous.TASK and upcoming["parent_pid"] == closure["parent_pid"]
         and upcoming["target_fiscal_scope"] == FISCAL_SCOPE,"NEXT_FISCAL_RESERVATION_CHANGED")
    bound_pair = pin(MONTHLY/"BOUND_PAIR_HANDOFF.json")
    bound = doc(bound_pair)
    need(bound["pair"] == PAIR and Path(bound["fiscal_staging"]["path"]) == FISCAL/"STAGING.json"
         and pin(FISCAL/"STAGING.json") == bound["fiscal_staging"],"PUBLISHED_PAIR_FISCAL_ORDER_CHANGED")
    pair_inputs = [pin(DAILY/"PAIR_DAILY_BINDING.json"),pin(MONTHLY/"MONTH_CONTROL.json")]
    need([doc(ref)[k]["scope"] for ref,k in zip(pair_inputs,("daily","month"),strict=True)] == PAIR,
         "PAIR_PREPARATION_SCOPE_CHANGED")
    state = prior.reconcile(prior.S.snapshot(prior.OFFICIAL))[0][prior.AXIS]
    need(SCOPE not in state["accepted_scopes"],"BUCKET_YEAR_ALREADY_FORMALLY_ACCEPTED")
    caps = request["caps"]
    need(shutil.disk_usage(OWNER.parent).free >= caps["disk_floor"]+caps["output_bytes"],"ORIGINAL_DISK_BUDGET")
    report = dict(status="FIVE_DURABLE_SEGMENTS_AND_NEXT_FROZEN_SCOPE_READ_BACK",at=prior.now(),task=TASK,
        source_queue=qref,source_plan=next_job["plan"],adopted_source=adopted_ref,source_pins=204,
        prior_064_terminal=closure,independent_064=independent_064(rows,request,gold),
        retained=[dict(job=j,completion=c) for j,c in rows],retained_members=files,
        retained_keys=79482,retained_samples=106,next_keys=KEYS,next_fixed_states=SAMPLES,finite_numeric_samples=0,
        target_dates=plan["selected_endpoint_dates"],reference=reference_condition(plan,request),
        prior_output_bytes=prior.full_scope_output_budget(request,files),proposed_owner=str(OWNER),
        pending_segments_now=11,pending_segments_if_next_passes=10,pending_keys_if_next_passes=160134,
        pending_fixed_states_if_next_passes=194,latest_formal_axis=dict(
            bucket_years=state["accepted_bucket_years"],keys=state["accepted_keys"],new_credit=0),
        registered_fiscal=registration,prepared_pair_inputs=pair_inputs,published_pair_handoff=bound_pair,
        reserved_order=ORDER,slot_present=SLOT.exists(),
        lock_observation=live,shared_lock_opened=False,formal_writes=0,calculation_started=False)
    return plan,report


def prepare(write=False):
    plan,report = preflight()
    if write:
        need(not PLAN.exists() and not CONTRACT.exists() and not SLOT.exists(),"NONEMPTY_CONTINUATION_STAGING")
        p = publish(PLAN,plan)
        import priority080 as priority
        contract = dict(status="FROZEN_CONTINUATION_ONLY_NO_AUTHORITY",task=TASK,owner=str(OWNER),
            prepared_plan=p,launcher=pin(ENTRY),gate=pin(Path(priority.__file__)),fiscal_registration=report["registered_fiscal"],
            pair_input_registrations=report["prepared_pair_inputs"],published_pair_handoff=report["published_pair_handoff"],
            source_queue=report["source_queue"],
            retained=report["retained"],prior_064_terminal=report["prior_064_terminal"],
            queue_order=ORDER,actual_queue_order=None,
            unfilled_real_slot_fields={name:None for name in
                ("start_at","end_at","fiscal_terminal","pair_result","pair_joint_slot","pair_parent_wait","pair_same_lock_release")},
            real_slot_path=str(SLOT),formal_credit=0)
        publish(CONTRACT,contract)
    else:
        p = pin(PLAN)
        need(doc(p) == plan,"SEALED_080_088_PLAN_DRIFT")
        sealed_contract()
    return report | {"prepared_plan":p}


def sealed_contract():
    ref = pin(CONTRACT)
    c = doc(ref)
    import priority080 as priority
    need(c["task"] == TASK and c["owner"] == str(OWNER) and c["launcher"] == pin(ENTRY)
         and c["prepared_plan"] == pin(PLAN) and c["gate"] == pin(Path(priority.__file__)) and c["queue_order"] == ORDER
         and c["retained"] == [dict(job=j,completion=p) for j,p in prefix()]
         and all(pin(Path(x["path"])) == x for x in [c["fiscal_registration"],c["published_pair_handoff"],*c["pair_input_registrations"]]),
         "SEALED_CONTINUATION_CONTRACT_DRIFT")
    return ref


def job(plan_ref,owner=OWNER):
    return dict(id="080_088",directory=str(owner),plan=plan_ref,offsets=OFFSETS,expected_keys=KEYS,sample_count=SAMPLES)


def checked_result(queue,rows):
    result = adapt(base.checked_result,OWNER=OWNER,OFFSETS=OFFSETS,KEYS=KEYS,SAMPLES=SAMPLES,
                   validate_prefix=validate_prefix)(queue,rows)
    return result | dict(isolated_combined_keys=95706,isolated_combined_state_samples=118)


def authorize(digest):
    need(digest and SLOT.is_file(),"COORDINATOR_SLOT_MISSING")
    ref = pin(SLOT)
    need(SLOT.resolve() == SLOT and ref["sha256"] == digest,"COORDINATOR_SLOT_HASH_MISMATCH")
    slot = doc(ref)
    need(slot.get("queue_order") == ORDER,"EXACT_RESERVED_QUEUE_REQUIRED")
    header = adapt(base.slot_header,__file__=str(ENTRY),OWNER=OWNER,TASK=TASK,QUEUE_ORDER=ORDER)
    start = header(slot,datetime.fromisoformat(prior.now()),pin(PLAN))
    need(slot.get("continuation_contract") == sealed_contract(),"EXACT_CONTINUATION_CONTRACT_REQUIRED")
    from priority080 import verify
    live = prior.lock_state()
    need(verify(slot,live) <= start,"PRIOR_RELEASE_MUST_PRECEDE_CROSS26_SLOT")
    return live


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("stage","preflight","run","review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = adapt(base.run,HERE=HERE,OWNER=OWNER,TASK=TASK,NATIVE=NATIVE,PLAN=PLAN,SLOT=SLOT,
                RESULT=RESULT,__file__=str(ENTRY),authorize=authorize,prepare=prepare,prefix=prefix,job=job,
                validate_prefix=validate_prefix,checked_result=checked_result,
                selected_supervisor=adapt(base.selected_supervisor,HERE=HERE,OWNER=OWNER,TASK=TASK))(args.slot_sha256)
        elif args.action == "review":
            review = adapt(base.review,HERE=HERE,OWNER=OWNER,PLAN=PLAN,RESULT=RESULT,
                           checked_result=checked_result,prefix=prefix)()
            result = review | dict(remaining_segments=10,remaining_keys=160134,remaining_state_samples=194)
        else:
            result = prepare(args.action == "stage")
    except (ValueError,OSError,KeyError,RuntimeError,AssertionError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED",error=str(error)),ensure_ascii=False))
        return 1 if OWNER.exists() and (HERE/"ATTEMPT_FAILURE.json").exists() else 75
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
