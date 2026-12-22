"""Independently read back the Wave 8 A supplement and parked next annual scope."""
from datetime import datetime
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

from supplement import (HERE, HOME, MONTHLY, S, SCOPE, W7_RECEIPT, checked, doc,
                        independent_adapter, need, official_record, pin, save)
import next_recovery
from check_batch import ROOT, digest, exit_readback

ATTEMPT=2
PHASES=("input","expected","readback","compare")


def cmd(path,args):
    return f'.venv-qlib/bin/python -B "{HERE.relative_to(ROOT)}/{path}" {args}'


def phases(work,plan_path):
    terminal=doc(work/"TERMINAL.json")
    node_scripts={}
    need(terminal["status"]=="PASS" and terminal["scope"]==SCOPE and terminal["attempt"]==ATTEMPT,
         "Supplementary terminal differs")
    for phase in PHASES:
        data=terminal["phases"][phase]
        node=doc(checked(data["node"]))
        bindings=node["supplement_binding"]
        folder=work/phase/"state/attempts"/SCOPE/f"check-{ATTEMPT:03d}"
        actual=exit_readback(folder/"exit.json",node,"check_command")
        e=doc(folder/"exit.json")
        ref=pin(folder/"receipt.json")
        report=doc(folder/"receipt.json")
        need(data["exit"]==actual and data["receipt"]==ref and e["attempt"]==ATTEMPT
             and e["phase"]=="check" and e["mode"]=="fresh" and e["reconciled_orphan"] is False
             and report["status"]=="PASS" and report["scope"]==SCOPE and report["supplement_phase"]==phase
             and report["formal_B_receipt"] is False and bindings["plan"]==report["plan"]==pin(plan_path)
             and node["identity"]==digest(bindings)==report["private_runtime_identity"]
             and actual["peak_group_rss_sampled"]<=node["check_resource"]["rss_bytes"],
             "Actual A stage binding, exit or limit differs")
        checked(bindings["base_B_node"])
        checked(bindings["entry"])
        checked(report["supplement_evidence"])
        node_scripts[phase]=data
    return node_scripts


def a_readback():
    p=HOME/"PLAN.json"
    a=independent_adapter()
    frozen=doc(p)
    need(frozen==a["create_plan"](S,HOME),"Supplement sample coordinates no longer reproduce")
    wp=HOME/f"run_{ATTEMPT:03d}"
    phase=phases(wp,p)
    a_verified=wp/"VERIFIED.json"
    av=doc(a_verified)
    av_result=doc(checked(av["result"]))
    ar=doc(checked(av["readset"]))
    expect=doc(checked(av["expectation"]))
    expected_rows=doc(checked(expect["oracle"]))
    readback=doc(checked(expect["readback"]))
    ready=doc(checked(frozen["prior_retained_ready"]))
    b=doc(checked(frozen["prior_B_check_receipt"]))
    for ref in ready["commits"]:
        old=doc(checked(ref))
        for item in old["coordinate_pins"]+list(old["files"].values()):
            checked(item)
    for ref in b["observed"]["pins"]+b["artifacts"]:
        checked(ref)
    need(ready["key_count"]==av["summary"]["full_keys"]==22_021 and len(ready["commits"])==12
         and av["keys"]==expected_rows["keys"]==readback["keys"]==671
         and av["summary"]==av_result["years"]["2024"]
         and av["summary"]["sample_states"]==expected_rows["states_by_year"]["2024"]
         and av["summary"]["differences"]=={"structure":0,"sample":0}
         and av_result["pid"]==phase["compare"]["exit"]["adapter_pid"]
         and ar["exact_scope"]["sample_sha"]==frozen["hashes"]["A_minus_B"]
         and ar["exact_scope"]["full_sha"]==b["scope"]["full_key_sha256"]
         and b["scope"]["sample_key_sha256"]==frozen["hashes"]["original_B"]
         and ar["fixed_tolerance"]=={"abs":1e-12,"rel":1e-10}
         and sum(av["summary"]["sample_states"].values())==671,
         "Retained structure, original sample hashes or independent arithmetic changed")
    need(not any(av_result[k] for k in ("raw_market_opens","A73_quote_payload_opens",
                                        "not_released_results_opened","labels_or_effects")), "Unexpected read or effects")
    for ref in av_result["real_output_and_oracle_read_events"]:
        checked(ref)
    qa=wp/"bucket_34/verified_input_v1/input_receipt.json"
    x=doc(qa)
    chosen={p["path"]:p for p in frozen["exact_prepared_parts"]}
    actual={p["path"]:{k:p[k] for k in ("path","bytes","sha256")} for p in x["read_events"] if p["lane"]=="payload"}
    need(actual==chosen and x["rich_frame_hashes_verified"]==frozen["exact_frame_count"]
         and x["status"]=="PASS_INPUT_ONLY" and x["bytes"]["payload"]==sum(p["bytes"] for p in chosen.values())
         and x["A73_source_opens"]==x["actual_market_opens"]==x["production_result_opens"]==0,"A input limit differed")
    lock=HERE/"A_LOCK_OBSERVATION.json"
    lock_obs=doc(lock)
    need(lock_obs["compare_pids"]==[phase["compare"]["exit"]["supervisor_pid"],phase["compare"]["exit"]["adapter_pid"]]
         and lock_obs["compare_pids_among_shared_lock_open_holders"] is False,"A shared-lock observation drift")
    need((HERE/"a_prepare.exit").read_text().strip()==(HERE/"a_run.exit").read_text().strip()=="0"
         and doc(wp/"TERMINAL.json")["verified"]==pin(a_verified), "Actual A wrapper evidence missing")
    return {"scope":SCOPE,"status":"PASS","retained_shards":12,"A_only":671,
            "B_fixed_samples":1464,"distinct_union":2135,"sample_counts":frozen["scope_counts"],
            "sample_sha256":frozen["hashes"],"A_summary":av["summary"],"A_verification":pin(a_verified),
            "native_phases":phase,"native_terminal":pin(wp/"TERMINAL.json"),"actual_qa":pin(qa),
            "A_exact_plan":pin(p),"original_B_receipt":frozen["prior_B_check_receipt"],"original_Wave_7":W7_RECEIPT,
            "A_comparison":av["result"],"A_readset":av["readset"],"A_expected":av["expectation"],
            "A_prepare_log":pin(HERE/"a_prepare.log"),"A_run_log":pin(HERE/"a_run.log"),
            "A_run_exit":pin(HERE/"a_run.exit"),"watch_only_lock":pin(lock),
            "executed":cmd("supplement.py","run 2"),"repeat_in_fresh_owned_run":cmd("supplement.py","run 3")}


def next_readback():
    n=next_recovery.adapter()
    scope=n["SCOPE"]
    private=n["RUN"]
    row,live,owner=n["identify"]()
    path=n["READSET"]
    readset=doc(path)
    node=doc(n["NODE"])
    sel=doc(private/"SELECTION.json")
    need(not n["OUT"].exists() and not n["ATTEMPTS"].exists()
         and sel["existing_complete_or_partial_blocks"]==0 and owner["historical_complete_markers_found"]==[],
         "Next scope acquired new historical or native ownership")
    br=readset["frozen_B_states"]
    need(row["keys"]==br["full_keys"]==sum(r["keys"] for r in readset["expected_parts"].values())
         and row["source_expectation_keys"]==br["sample_keys"]==1464
         and row["full_key_sha256"]==br["full_key_sha256"]
         and row["source_expectation_keys_sha256"]==br["sample_keys_sha256"]
         and digest(node["isolated_binding"])==node["identity"]
         and node["isolated_binding"]["year_readset"]==pin(path)
         and node["isolated_binding"]["adapter"]==pin(HERE/"next_entry.py")
         and sel["shared_lock_observed"]["acquisition_attempted"] is False
         and (HERE/"next_prepare.exit").read_text().strip()=="0",
         "Next scope frozen counts, native contract or prepare receipt changed")
    for ref in readset["prepared_payloads"]+readset["public_references"]+readset["B_payloads"]:
        checked(ref)
    return {
        "scope":scope,"status":"READY_FOR_NEXT_AUTHORIZED_HEAVY_SLOT","native_compute_started":False,
        "formal_axis":{"bucket_years":live["axis"]["accepted_bucket_years"],"keys":live["axis"]["accepted_keys"]},
        "expected_structure_keys":br["full_keys"],"B_fixed_samples":br["sample_keys"],
        "expected_output_parts":len(readset["expected_parts"]),"prepared_payload_parts":len(readset["prepared_payloads"]),
        "prepared_frames":len(readset["prepared_frames"]),"frozen_full_key_sha256":br["full_key_sha256"],
        "frozen_B_key_sha256":br["sample_keys_sha256"],"exact_readset":pin(path),"native_node":pin(n["NODE"]),
        "selection":pin(private/"SELECTION.json"),"source_runner":pin(HERE/"next_recovery.py"),
        "prepared_exit":pin(HERE/"next_prepare.exit"),"prepared_log":pin(HERE/"next_prepare.log"),
        "executed":cmd("next_recovery.py","preflight"),"next_production_command":cmd("next_recovery.py","run 0"),
        "recovery_boundary":"Only the exact pending scope. The isolated native state reuses completed checkpoint parts after a settled failure. The existing bucket lease and global flock must be obtained by the production command.",
    }


def result():
    wave_a=a_readback()
    nxt=next_readback()
    official,observed=official_record()
    need(official["receipt"]==wave_a["original_B_receipt"],"Wave 8 altered official B binding")
    return {
        "status":"PASS","scope":"MONTH61 Wave 8","clickup_task_keys":["02:F03-03"],
        "A_supplement":wave_a,"next_candidate":nxt,"formal_B_observation":observed,
        "sources":{"supplement_runner":pin(HERE/"supplement.py"),"handoff_verifier":pin(Path(__file__))},
        "boundary":{"full_structure_compared":22_021,"A_union_B_distinct_sample_arithmetic":2135,
                    "all_keys_independent_arithmetic":False,"old_scheduler_resumed":False,
                    "raw_market_payload_opens":0,"shared_heavy_lock_use":False,"production_recomputed":False,
                    "formal_ledger_written":False,"clickup_written":False},
        "remaining":["中控独验 34/2024 补充 A 样本回执。",
                     "29/2018 待中控分配下一重算时段，再按隔离入口启动，核生产与 B 原生退出。"],
    }


if __name__=="__main__":
    action,=sys.argv[1:]
    out=HERE/"RESULT.json"
    final=result()
    if action=="write":
        save(out,final | {"at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()})
    else:
        need(action=="verify","Use write or verify")
        old=doc(out)
        for k in ("status","scope","clickup_task_keys","A_supplement","sources","boundary","remaining"):
            need(old[k]==final[k],f"Wave 8 readback changed: {k}")
        for k in set(final["next_candidate"])-{"formal_axis"}:
            need(old["next_candidate"][k]==final["next_candidate"][k],f"Prepared next scope changed: {k}")
    print(json.dumps(pin(out),ensure_ascii=False))
