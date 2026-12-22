"""Read back both A supplements against the frozen selection and immutable B proof."""
from datetime import datetime
from pathlib import Path
import json
import sys
from zoneinfo import ZoneInfo

from supplement_v2 import (HERE, ORDER, PHASES, ROOT, Scope, checked, create_plan, digest, doc,
                           exit_readback, frozen_wave5, need, pin, save)
from compatibility import publisher


ATTEMPTS = {"month61.38.2025":(3,4,5),"month61.31.2014":(14,15,16)}
PYTHON = ".venv-qlib/bin/python -B"


def command(file, args):
    rel = HERE.relative_to(ROOT)
    return f'{PYTHON} "{rel}/{file}" {args}'


def native_phases(s, work, attempt, selection_pin):
    wrapper=doc(work/"TERMINAL.json")
    need(wrapper["attempt"]==attempt and wrapper["status"]=="PASS" and wrapper["scope"]==s.id,
         "Stored terminal control differs")
    verified = {}
    for phase in PHASES:
        folder=work/phase/"state/attempts"/s.id/f"check-{attempt:03d}"
        e=doc(folder/"exit.json")
        n=wrapper["phases"][phase]
        node=doc(checked(n["node"]))
        binding=node["supplement_binding"]
        receipt=doc(checked(n["receipt"]))
        actual=exit_readback(folder/"exit.json",node,"check_command")
        need(n["receipt"]==pin(folder/"receipt.json") and actual==n["exit"]
             and (e["phase"],e["mode"],e["attempt"],e["reconciled_orphan"])==("check","fresh",attempt,False)
             and node["identity"]==digest(binding)==receipt["private_runtime_identity"]
             and receipt["scope"]==s.id and receipt["supplement_phase"]==phase
             and receipt["formal_B_receipt"] is False and receipt["plan"]==binding["plan"]==selection_pin
             and actual["peak_group_rss_sampled"]<=node["check_resource"]["rss_bytes"],
             "Native phase identity, receipt or resource envelope differs")
        checked(binding["entry"])
        checked(binding["base_B_node"])
        checked(receipt["supplement_evidence"])
        verified[phase]=n
    return verified


def scope_readback(s):
    before_launch, stopped_at_guard, attempt=ATTEMPTS[s.id]
    home=HERE/s.id
    work=home/f"run_{attempt:03d}"
    result=work/"VERIFIED.json"
    selection=home/"PLAN.json"
    plan=doc(selection)
    need(create_plan(s,home)==plan,"Original sample or prepared readset changed")
    p=doc(result)
    result_pin = pin(result)
    need(doc(work/"TERMINAL.json")["verified"]==result_pin,"Terminal lost supplemental evidence")
    phases=native_phases(s,work,attempt,pin(selection))
    comparison=doc(checked(p["result"]))
    readset=doc(checked(p["readset"]))
    expected=doc(checked(p["expectation"]))
    oracle=doc(checked(expected["oracle"]))
    oracle_readback=doc(checked(expected["readback"]))
    original_ready=doc(checked(plan["prior_retained_ready"]))
    b_rollup=doc(checked(plan["prior_B_check_verification"]))
    b_receipt=doc(checked(plan["prior_B_check_receipt"]))
    need(b_rollup["B_raw_receipt"]==plan["prior_B_check_receipt"] and b_receipt["status"]=="passed"
         and b_receipt["scope"]["sample_key_sha256"]==plan["hashes"]["original_B"]
         and b_receipt["observed"]["counts"]["numeric"]["checked"]==plan["scope_counts"]["original_B"]==1464,
         "Original B check binding changed")
    for ref in b_receipt["observed"]["pins"]+b_receipt["artifacts"]:
        checked(ref)
    report=comparison["years"][str(s.year)]
    need(report==p["summary"] and report["full_keys"]==original_ready["key_count"]
         and len(original_ready["commits"])==plan["parts"]
         and report["sample_keys"]==oracle["keys"]==oracle_readback["keys"]==p["keys"]==732
         and report["differences"]=={"structure":0,"sample":0} and sum(report["sample_states"].values())==732
         and report["sample_states"]==oracle["states_by_year"][str(s.year)]
         and readset["exact_scope"]["sample_sha"]==plan["hashes"]["A_minus_B"]
         and readset["fixed_tolerance"]==plan["fixed_tolerance"]
         and readset["exact_scope"]["full_sha"]==b_receipt["scope"]["full_key_sha256"]
         and comparison["pid"]==phases["compare"]["exit"]["adapter_pid"],
         "Supplemental structure, fixed keys, or independent arithmetic evidence differs")
    need(all(comparison[k]==0 for k in ("raw_market_opens","A73_quote_payload_opens",
                                        "not_released_results_opened","labels_or_effects")),
         "Unapproved data source or effects observed")
    for ref in comparison["real_output_and_oracle_read_events"]:
        checked(ref)

    qa=work/f"bucket_{s.bucket:02d}/verified_input_v1/input_receipt.json"
    inputs=doc(qa)
    approved={p["path"]:p for p in plan["exact_prepared_parts"]}
    actual={p["path"]:{k:p[k] for k in ("path","bytes","sha256")} for p in inputs["read_events"] if p["lane"]=="payload"}
    need(approved==actual and inputs["bytes"]["payload"]==sum(p["bytes"] for p in approved.values())
         and inputs["rich_frame_hashes_verified"]==plan["exact_frame_count"]
         and inputs["status"]=="PASS_INPUT_ONLY" and inputs["selected_natives"]==len(plan["per_native"])
         and inputs["A73_source_opens"]==inputs["actual_market_opens"]==inputs["production_result_opens"]==0,
         "Prepared A inputs differ from the exact permitted cache scope")
    checked(inputs["sample"])
    for name,ref in inputs["public_reference_checkpoints"].items():
        expected_ref=plan["public_reference_pins"][name]
        need(ref["sha256"]==expected_ref["sha256"] and ref["bytes"]==expected_ref["bytes"],
             "Public checkpoint changed")
        checked(ref)

    wrapper_exit=HERE/f"{s.id}.run-{attempt}.exit"
    failed_exit=home/f"run_{stopped_at_guard:03d}"/"input/state/attempts"/s.id/f"check-{stopped_at_guard:03d}"/"exit.json"
    errors = {
        "initial_preflight":pin(HERE/f"{s.id}.preflight.log"),
        "prepared_only_preflight":pin(HERE/f"{s.id}.preflight2.log"),
        "initial_wrapper_without_native_launch":pin(HERE/f"{s.id}.run-{before_launch}.log"),
        "native_input_exit":pin(failed_exit),
        "native_input_log":pin(failed_exit.with_name("worker.log")),
        "resolution":"Canonical sample/JSON serialization corrected. The exact three same-hash frozen public-reference copies were bound to the input allowlist.",
    }
    need(wrapper_exit.read_text().strip()=="0" and doc(failed_exit)["native_exit"]==1, "Terminal wrapper exit changed")
    return {
        "scope":s.id,"status":"PASS","prepared_command":command("supplement_v2.py",f"prepare {s.id}"),
        "run_command":command("supplement_v2.py",f"run {s.id} {attempt + 1}"),
        "executed_command":command("supplement_v2.py",f"run {s.id} {attempt}"),
        "wrapper_exit":0,"wrapper_exit_receipt":pin(wrapper_exit),"wrapper_log":pin(HERE/f"{s.id}.run-{attempt}.log"),
        "native_phases":phases,"native_terminal":pin(work/"TERMINAL.json"),"A_scope":pin(selection),
        "A_scope_counts":plan["scope_counts"],"sample_sha256":plan["hashes"],
        "retained_production_shards":plan["parts"],"retained_production":plan["prior_retained_ready"],
        "B_unchanged_receipt":plan["prior_B_check_receipt"],"B_unchanged_result":plan["prior_B_check_verification"],
        "prepared_input":pin(qa),"prepared_bytes":inputs["bytes"]["payload"],
        "prepared_full_frame_hashes_verified":inputs["rich_frame_hashes_verified"],
        "A_numeric_receipt":p["expectation"],"A_verify_receipt":result_pin,
        "A_result":p["result"],"A_readset":p["readset"],"A_summary":report,"earlier_attempts":errors,
    }


def observe_b():
    """Read current official B adoption without a fixed baseline or a write."""
    v=publisher()
    baseline=frozen_wave5()
    candidate=doc(checked(baseline["posting_compatibility"]["records"]))
    snapshot=v.shared.snapshot(v.shared.CTL)
    events=[json.loads(raw) for raw in snapshot["raw"][v.L.EVENTS].splitlines()]
    axis=json.loads(snapshot["raw"][v.L.PROGRESS])[v.shared.AXIS]
    statuses={}
    for record in candidate:
        s=record["scope"]
        matches=[e for e in events if s in (e.get("slots") or []) or e.get("task_id")==s]
        if not matches:
            statuses[s]="B_PENDING"
        elif len(matches)==1 and matches[0]["event"]==v.EVENT and matches[0]["evidence"]==record:
            statuses[s]="B_ADOPTED_IDENTICAL"
        else:
            statuses[s]="UNEXPECTED_B_EVENT_REQUIRES_MAIN_REVIEW"
    return {"axis_observed":{"bucket_years":axis["accepted_bucket_years"],"keys":axis["accepted_keys"]},
            "scope_statuses":statuses,"ledger_sha256":v.L.sha(snapshot["raw"][v.L.EVENTS])}


def main():
    mode,=sys.argv[1:]
    need(mode in {"write","verify"},"Use write or verify")
    rows=[scope_readback(Scope(key)) for key in ORDER]
    observed=observe_b()
    stable={
        "clickup_task_keys":["02:F03-03"],"scope":"MONTH61 frozen A minus B independent comparison",
        "verification_rows":rows,"verify_command":command("verify.py","verify"),
        "sources":{"B_wave5":pin(HERE.parent/"wave5/RESULT.json"),"scope_runner":pin(HERE/"supplement_v2.py"),
                   "initial_scope_runner":pin(HERE/"supplement.py")},
        "coverage":{
            "retained_production_structural_keys":sum(r["A_summary"]["full_keys"] for r in rows),
            "A_only_new_comparisons":sum(r["A_summary"]["sample_keys"] for r in rows),
            "B_prior_comparisons":sum(r["A_scope_counts"]["original_B"] for r in rows),
            "A_union_B_combined_unique_samples":sum(r["A_scope_counts"]["union"] for r in rows),
            "all_keys_independent_arithmetic":False,
        },
        "boundary":{"raw_market_opens":0,"production_recomputed":False,"shared_heavy_lock_used":False,
                    "old_scheduler_resumed":False,"B_evidence_modified":False,"formal_write":False,"clickup_write":False},
        "remaining":["中控独验 A 补充回执及完整样本并集。正式计数沿用原 B 接纳合同。"],
    }
    out=HERE/"RESULT.json"
    if mode=="write":
        status="ISSUES" if "UNEXPECTED_B_EVENT_REQUIRES_MAIN_REVIEW" in observed["scope_statuses"].values() else "PASS"
        save(out,stable | {"B_posting_observed":observed,"status":status,
                           "at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()})
    else:
        stored=doc(out)
        need({k:stored[k] for k in stable}==stable,"Result readback differs from check evidence")
    print(json.dumps({"receipt":pin(out),"official_B_at_readback":observed},ensure_ascii=False))


if __name__=="__main__":
    main()
